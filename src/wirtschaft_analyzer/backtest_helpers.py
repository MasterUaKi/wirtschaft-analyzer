# File: src/wirtschaft_analyzer/backtest_helpers.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Helper utilities for BitemporalBacktestEngine with v0.6.2 risk/cost forwarding,
#     strategy config loading, SQLite WAL busy-timeout guard, and graph list_nodes() index hook.
# DE: Hilfsfunktionen fuer BitemporalBacktestEngine mit v0.6.2-Risiko-/Kosten-Durchreichung,
#     Konfig-Lader, SQLite-WAL-Busy-Timeout-Schutz und Graph-list_nodes()-Index-Hook.

from __future__ import annotations

import signal
import sqlite3
import threading
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from pycognition.temporal.graph import TemporalEventGraph

try:
    from pycognition.temporal import EntityNode, EntityObservation
except ImportError:
    try:
        from pycognition.temporal.graph import EntityNode, EntityObservation  # type: ignore[attr-defined]
    except ImportError:
        try:
            from pycognition.temporal.entities import EntityNode, EntityObservation  # type: ignore[no-redef]
        except ImportError:
            from pycognition.models import EntityNode, EntityObservation  # type: ignore[no-redef]

from wirtschaft_analyzer.capital_tracker import (
    capital_kwargs_from_strategy_config,
    simulate_cash_pool_portfolio,
)
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.v062_patch_kit import install_temporal_graph_news_index

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "GracefulPauseGuard",
    "enable_sqlite_wal_mode",
    "parse_step_dt",
    "bind_pipeline_tickers",
    "enable_graph_news_index",
    "ingest_graph_observation",
    "semver_next",
    "build_capital_policy_kwargs",
    "extract_v062_risk_metrics",
    "summarize_journal_slice",
]


class GracefulPauseGuard:
    """
    EN: Captures the first Ctrl+C (SIGINT) so active workers save checkpoints cleanly instead of aborting.
    DE: Faengt das erste Ctrl+C (SIGINT) ab, damit aktive Worker Checkpoints sauber speichern koennen.
    """

    def __init__(self, external_event: Optional[Any] = None) -> None:
        self._local_event = threading.Event()
        self._external_event = external_event
        self._prev_handler: Any = None
        self._interrupt_count = 0

    @property
    def pause_requested(self) -> bool:
        ext_set = False
        if self._external_event is not None:
            try:
                ext_set = bool(self._external_event.is_set())
            except Exception:
                ext_set = False
        return self._local_event.is_set() or ext_set

    def _on_sigint(self, signum: int, frame: Any) -> None:
        self._interrupt_count += 1
        self._local_event.set()
        if self._external_event is not None:
            try:
                self._external_event.set()
            except Exception:
                pass
        if self._interrupt_count >= 2:
            raise KeyboardInterrupt("Forced abort on second Ctrl+C")

    def __enter__(self) -> "GracefulPauseGuard":
        try:
            self._prev_handler = signal.getsignal(signal.SIGINT)
            signal.signal(signal.SIGINT, self._on_sigint)
        except Exception:
            self._prev_handler = None
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._prev_handler is not None:
            try:
                signal.signal(signal.SIGINT, self._prev_handler)
            except Exception:
                pass


def enable_sqlite_wal_mode(data_dir: Path, *, busy_timeout_ms: int = 5000) -> None:
    """
    EN: Enables WAL mode, NORMAL sync, and busy timeout across all SQLite *.db files in data_dir.
    DE: Aktiviert WAL-Modus, NORMAL-Sync und Busy-Timeout fuer alle SQLite-*.db-Dateien in data_dir.
    """
    timeout_val = max(0, int(busy_timeout_ms))
    for db_file in data_dir.glob("*.db"):
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = sqlite3.connect(str(db_file))
            conn.execute(f"PRAGMA busy_timeout={timeout_val};")
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def parse_step_dt(step_key: str) -> datetime:
    """
    EN: Parses a YYYY-MM-DD step key (anchored at 17:00 UTC) or ISO timestamp into UTC datetime.
    DE: Parst einen YYYY-MM-DD-Schrittschluessel (17:00 UTC) oder ISO-Zeitstempel in UTC-datetime.
    """
    cleaned = str(step_key).strip()
    if len(cleaned) == 10:
        d_val = datetime.fromisoformat(cleaned).date()
        return datetime.combine(d_val, time(17, 0, 0), tzinfo=timezone.utc)
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def bind_pipeline_tickers(pipe: MarketForecastPipeline, tickers: Sequence[str]) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for tkr in tickers:
        t_up = tkr.upper()
        cid = f"asset:{t_up}"
        pipe._ticker_to_canonical[t_up] = cid
        pipe._canonical_to_ticker[cid] = t_up
        mapping[t_up] = cid
    return mapping


def enable_graph_news_index(graph_cls: Optional[type] = None) -> bool:
    """
    EN: Installs the v0.6.2 mutation-invalidated list_nodes() cache and TickerNewsIndex hook
        onto TemporalEventGraph while preserving the original list_nodes() fallback.
    DE: Installiert den v0.6.2-list_nodes()-Cache mit Mutations-Invalidierung und TickerNewsIndex-Hook
        auf TemporalEventGraph und behaelt den urspruenglichen list_nodes()-Fallback bei.
    """
    target_cls = graph_cls if graph_cls is not None else TemporalEventGraph
    return install_temporal_graph_news_index(target_cls)


def ingest_graph_observation(
    graph: TemporalEventGraph,
    *,
    canonical_id: str,
    source_id: str,
    raw_uri: str,
    title: str,
    attributes: Dict[str, Any],
    valid_time: datetime,
    transaction_time: datetime,
) -> None:
    existing = graph.get_node(canonical_id)
    merged_attrs = dict(existing.attributes) if existing else {}
    merged_attrs.update(attributes)
    first_seen = existing.first_seen if existing else valid_time

    node_fields = getattr(EntityNode, "model_fields", {})
    node_kwargs: Dict[str, Any] = {
        "canonical_id": canonical_id,
        "entity_type": "market_entity",
        "primary_title": title,
        "aliases": existing.aliases if existing else [],
        "attributes": merged_attrs,
        "first_seen": first_seen,
        "last_seen": valid_time,
    }
    if "canonical_name" in node_fields:
        node_kwargs["canonical_name"] = title

    node = EntityNode(**node_kwargs)
    method_order = (
        ("update_node", "add_node", "upsert_node", "save_node")
        if existing is not None
        else ("add_node", "upsert_node", "save_node", "update_node")
    )
    for method_name in method_order:
        persist_fn = getattr(graph, method_name, None)
        if callable(persist_fn):
            persist_fn(node)
            break

    obs = EntityObservation(
        canonical_id=canonical_id,
        source_id=source_id,
        raw_uri=raw_uri,
        title=title,
        attributes=attributes,
        valid_time=valid_time,
        transaction_time=transaction_time,
    )
    for obs_method in ("ingest_observation", "add_observation", "upsert_observation", "record_observation"):
        obs_fn = getattr(graph, obs_method, None)
        if callable(obs_fn):
            obs_fn(obs)
            break


def semver_next(pipe: MarketForecastPipeline) -> str:
    active = pipe.skill_registry.get_active("sys1_market_signal_skill")
    if active is None:
        return "1.1.0"
    parts = str(getattr(active, "version", "1.0.0")).split(".")
    try:
        major = int(parts[0])
        minor = int(parts[1]) + 1
        return f"{major}.{minor}.0"
    except (IndexError, ValueError):
        return "1.1.0"


def build_capital_policy_kwargs(config_path: Path | str) -> Dict[str, Any]:
    """
    EN: Loads supported v0.6.2 capital_plan parameters from a strategy JSON file for backtests.
    DE: Laedt unterstuetzte v0.6.2-capital_plan-Parameter aus einer Strategie-JSON fuer Backtests.
    """
    return capital_kwargs_from_strategy_config(config_path)


def extract_v062_risk_metrics(summary: Dict[str, Any]) -> Dict[str, Any]:
    """
    EN: Returns a compact dictionary of v0.6.2 risk, guard, and execution-friction metrics.
    DE: Liefert ein kompaktes Dictionary mit v0.6.2-Risiko-, Schutz- und Kostenmetriken.
    """
    return {
        "version": str(summary.get("version") or VERSION),
        "stop_loss_pct": float(summary.get("stop_loss_pct") or 0.0),
        "max_hold_days": int(summary.get("max_hold_days") or 0),
        "min_buy_order_eur": float(summary.get("min_buy_order_eur") or 0.0),
        "fee_per_order_eur": float(summary.get("fee_per_order_eur") or 0.0),
        "spread_bps_per_side": float(summary.get("spread_bps_per_side") or 0.0),
        "block_same_day_reentry": bool(summary.get("block_same_day_reentry", True)),
        "block_buy_on_fallback": bool(summary.get("block_buy_on_fallback", True)),
        "stop_loss_exits": int(summary.get("stop_loss_exits") or 0),
        "max_hold_exits": int(summary.get("max_hold_exits") or 0),
        "bearish_flip_exits": int(summary.get("bearish_flip_exits") or 0),
        "skipped_fallback_buys": int(summary.get("skipped_fallback_buys") or 0),
        "skipped_min_order_buys": int(summary.get("skipped_min_order_buys") or 0),
        "skipped_same_day_reentries": int(summary.get("skipped_same_day_reentries") or 0),
        "total_fees_eur": float(summary.get("total_fees_eur") or 0.0),
        "total_spread_cost_eur": float(summary.get("total_spread_cost_eur") or 0.0),
    }


def summarize_journal_slice(
    rows: Sequence[Dict[str, Any]],
    *,
    daily_contribution_eur: float,
    max_position_weight: float,
    step_days: Optional[int] = None,
    start_date: Optional[date] = None,
    as_of_date: Optional[date] = None,
    reinvest_free_cash: bool = True,
    allow_short: bool = False,
    hold_until_sell: bool = True,
    exit_on_bearish_signal: bool = True,
    max_single_position_share: float = 0.35,
    stop_loss_pct: float = 4.0,
    max_hold_days: int = 10,
    use_trading_days: bool = False,
    fee_per_order_eur: float = 0.0,
    spread_bps_per_side: float = 0.0,
    min_buy_order_eur: float = 0.0,
    block_same_day_reentry: bool = True,
    block_buy_on_fallback: bool = True,
) -> Dict[str, Any]:
    """
    EN: Evaluates a journal slice through the v0.6.2 cash-pool simulator, forwarding
        stop-loss (4%), max-hold (10d), fallback BUY guard, min_buy_order_eur, and costs.
    DE: Bewertet einen Journal-Ausschnitt mit dem v0.6.2-Cash-Pool-Simulator inklusive
        Stop-Loss (4%), Max-Hold (10T), Fallback-Kaufsperre, min_buy_order_eur und Kosten.
    """
    resolved_step_days = max(1, int(step_days)) if step_days is not None else None
    return simulate_cash_pool_portfolio(
        rows,
        start_date=start_date,
        as_of_date=as_of_date,
        step_days=resolved_step_days,
        daily_contribution_eur=daily_contribution_eur,
        max_position_weight=max_position_weight,
        reinvest_free_cash=reinvest_free_cash,
        allow_short=allow_short,
        hold_until_sell=hold_until_sell,
        exit_on_bearish_signal=exit_on_bearish_signal,
        max_single_position_share=max_single_position_share,
        stop_loss_pct=stop_loss_pct,
        max_hold_days=max_hold_days,
        use_trading_days=use_trading_days,
        fee_per_order_eur=fee_per_order_eur,
        spread_bps_per_side=spread_bps_per_side,
        min_buy_order_eur=min_buy_order_eur,
        block_same_day_reentry=block_same_day_reentry,
        block_buy_on_fallback=block_buy_on_fallback,
    )
