# File: src/wirtschaft_analyzer/backtest_helpers.py
# Version: 0.6.1 | Release Date: 2026-12-16
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Helper utilities for BitemporalBacktestEngine (SQLite WAL, SIGINT pause guard, graph ingestion, cash-pool metrics).
# DE: Hilfsfunktionen fuer BitemporalBacktestEngine (SQLite-WAL, SIGINT-Pausenschutz, Graph-Erfassung, Cash-Pool-Metriken).

from __future__ import annotations

import signal
import sqlite3
import threading
from datetime import datetime, time, timezone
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

from wirtschaft_analyzer.capital_tracker import simulate_cash_pool_portfolio
from wirtschaft_analyzer.pipeline import MarketForecastPipeline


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


def enable_sqlite_wal_mode(data_dir: Path) -> None:
    for db_file in data_dir.glob("*.db"):
        try:
            conn = sqlite3.connect(str(db_file))
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.close()
        except Exception:
            continue


def parse_step_dt(step_key: str) -> datetime:
    cleaned = str(step_key).strip()
    if len(cleaned) == 10:
        d_val = datetime.fromisoformat(cleaned).date()
        return datetime.combine(d_val, time(17, 0, 0), tzinfo=timezone.utc)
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


def summarize_journal_slice(
    rows: List[Dict[str, Any]],
    *,
    daily_contribution_eur: float,
    max_position_weight: float,
    step_days: int,
    reinvest_free_cash: bool = True,
    allow_short: bool = False,
    hold_until_sell: bool = True,
    exit_on_bearish_signal: bool = True,
    max_single_position_share: float = 0.35,
) -> Dict[str, Any]:
    return simulate_cash_pool_portfolio(
        rows,
        step_days=max(1, int(step_days)),
        daily_contribution_eur=daily_contribution_eur,
        max_position_weight=max_position_weight,
        reinvest_free_cash=reinvest_free_cash,
        allow_short=allow_short,
        hold_until_sell=hold_until_sell,
        exit_on_bearish_signal=exit_on_bearish_signal,
        max_single_position_share=max_single_position_share,
    )
