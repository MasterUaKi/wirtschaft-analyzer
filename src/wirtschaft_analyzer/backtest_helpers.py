# File: src/wirtschaft_analyzer/backtest_helpers.py
# Version: 0.3.35 | Release Date: 2026-12-04
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Helper utilities for BitemporalBacktestEngine (SQLite WAL, SIGINT pause guard, graph ingestion, metrics).
# DE: Hilfsfunktionen fuer BitemporalBacktestEngine (SQLite-WAL, SIGINT-Pausenschutz, Graph-Erfassung, Metriken).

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
) -> Dict[str, Any]:
    verified = [r for r in rows if r.get("verified_at") is not None]
    actionable = [
        r for r in verified
        if str(r.get("action_signal") or r.get("signal_action") or "").upper() in {"BUY", "SELL"}
    ]
    correct = [
        r for r in verified
        if r.get("direction_correct") is not None and int(r["direction_correct"]) == 1
    ]
    briers = [float(r["brier_score"]) for r in verified if r.get("brier_score") is not None]

    principal = float(daily_contribution_eur) * float(max(1, step_days))
    equity = principal
    raw_return_sum = 0.0
    per_ticker: Dict[str, float] = {}

    for r in actionable:
        tkr = str(r.get("ticker") or "UNKNOWN")
        act = str(r.get("action_signal") or r.get("signal_action") or "HOLD").upper()
        actual_delta = float(r.get("actual_delta_pct") or 0.0)
        signed_ret = actual_delta if act == "BUY" else -actual_delta
        raw_return_sum += signed_ret
        per_ticker[tkr] = round(per_ticker.get(tkr, 0.0) + signed_ret, 4)
        alloc = equity * float(max_position_weight)
        equity += alloc * (signed_ret / 100.0)

    pnl = equity - principal
    roi_pct = (pnl / principal * 100.0) if principal > 0 else 0.0
    hit_rate = (len(correct) / len(verified) * 100.0) if verified else 0.0
    mean_brier = round(sum(briers) / len(briers), 4) if briers else None

    return {
        "decisions_total": len(rows),
        "verified_decisions": len(verified),
        "actionable_signals": len(actionable),
        "hit_rate_pct": round(hit_rate, 2),
        "mean_brier_score": mean_brier,
        "contribution_days": int(max(1, step_days)),
        "principal_eur": round(principal, 2),
        "current_equity_eur": round(equity, 2),
        "strategy_pnl_eur": round(pnl, 2),
        "roi_pct": round(roi_pct, 2),
        "raw_signal_return_pct_sum": round(raw_return_sum, 4),
        "per_ticker_return_pct": per_ticker,
    }
