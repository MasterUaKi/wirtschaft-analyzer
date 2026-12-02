# File: src/wirtschaft_analyzer/backtest_helpers.py
# Version: 0.3.7 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Helper utilities for BitemporalBacktestEngine (EntityNode upsert, semver lookup, slice metrics).
# DE: Hilfsfunktionen für BitemporalBacktestEngine (EntityNode-Upsert, Semver-Suche, Slice-Metriken).

from __future__ import annotations

import dataclasses
import importlib
import inspect
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple, Type, get_type_hints

from pycognition.temporal.graph import TemporalEventGraph

from wirtschaft_analyzer.pipeline import MarketForecastPipeline


def parse_step_dt(step_key: str) -> datetime:
    """
    EN: Parses a daily (YYYY-MM-DD) or intraday ISO-8601 step key into a UTC datetime.
    DE: Parst einen täglichen (YYYY-MM-DD) oder untertägigen ISO-8601-Schrittschlüssel in UTC-Datetime.
    """
    cleaned = str(step_key).strip()
    if "T" in cleaned:
        dt = datetime.fromisoformat(cleaned)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    d = date.fromisoformat(cleaned[:10])
    return datetime(d.year, d.month, d.day, 17, 0, 0, tzinfo=timezone.utc)


def semver_next(pipe: MarketForecastPipeline) -> str:
    """
    EN: Computes the next minor semantic version for System 1 skill evolution (e.g. 1.1.0 -> 1.2.0).
    DE: Berechnet die nächste Minor-Version für die System-1-Skill-Evolution (z. B. 1.1.0 -> 1.2.0).
    """
    reg = getattr(pipe, "skill_registry", None)
    versions: List[Tuple[int, int, int]] = []
    if reg is not None and hasattr(reg, "list_versions"):
        try:
            items = reg.list_versions("sys1_market_signal_skill")
        except TypeError:
            items = reg.list_versions()
        for item in items:
            raw = str(getattr(item, "version", item)).lstrip("vV")
            parts = raw.split(".")
            if len(parts) == 3 and all(p.isdigit() for p in parts):
                versions.append((int(parts[0]), int(parts[1]), int(parts[2])))
    if not versions:
        return "1.1.0"
    maj, minor, _ = max(versions)
    return f"{maj}.{minor + 1}.0"


def resolve_canonical_map(pipe: MarketForecastPipeline, tickers: Sequence[str]) -> Dict[str, str]:
    """
    EN: Builds a ticker -> canonical_id mapping from pipeline internals with deterministic fallbacks.
    DE: Erstellt eine Ticker -> canonical_id-Zuordnung aus der Pipeline mit deterministischen Fallbacks.
    """
    mapping: Dict[str, str] = {}
    for target in [pipe] + list(vars(pipe).values()):
        c2t = getattr(target, "canonical_to_ticker", None) if target is not None else None
        if isinstance(c2t, dict):
            for cid, tkr in c2t.items():
                mapping[str(tkr).upper()] = str(cid)
    for t in tickers:
        mapping.setdefault(t.upper(), f"equity:{t.lower()}")
    return mapping


def _discover_graph_node_class(graph: TemporalEventGraph) -> Optional[Type[Any]]:
    for method_name in ("upsert_node", "add_node"):
        fn = getattr(graph, method_name, None)
        if fn is None:
            continue
        try:
            hints = get_type_hints(fn)
            for param_name, hint_cls in hints.items():
                if param_name != "return" and isinstance(hint_cls, type):
                    return hint_cls
        except Exception:
            pass

    for mod_name in (TemporalEventGraph.__module__, "pycognition.temporal.models", "pycognition.temporal"):
        try:
            mod = importlib.import_module(mod_name)
        except Exception:
            continue
        for attr_name in ("EntityNode", "TemporalNode", "GraphNode", "EventNode", "Node"):
            candidate = getattr(mod, attr_name, None)
            if isinstance(candidate, type):
                return candidate
    return None


def upsert_graph_event_node(
    graph: TemporalEventGraph,
    *,
    node_id: str,
    canonical_id: str,
    canonical_name: str,
    node_type: str,
    valid_time: datetime,
    attributes: Dict[str, Any],
) -> None:
    """
    EN: Inserts or updates an EntityNode in TemporalEventGraph with primary_title, first_seen, and last_seen.
    DE: Fügt einen EntityNode in TemporalEventGraph mit primary_title, first_seen und last_seen ein.
    """
    first_seen_dt = valid_time
    if hasattr(graph, "get_node"):
        try:
            existing = graph.get_node(canonical_id)
            if existing is not None and getattr(existing, "first_seen", None) is not None:
                prev_first = existing.first_seen
                if isinstance(prev_first, datetime) and prev_first < valid_time:
                    first_seen_dt = prev_first
        except Exception:
            pass

    candidate_values: Dict[str, Any] = {
        "node_id": node_id,
        "id": node_id,
        "canonical_id": canonical_id,
        "primary_title": canonical_name,
        "canonical_name": canonical_name,
        "name": canonical_name,
        "label": canonical_name,
        "entity_type": node_type,
        "node_type": node_type,
        "type": node_type,
        "first_seen": first_seen_dt,
        "last_seen": valid_time,
        "valid_time": valid_time,
        "valid_from": valid_time,
        "observed_at": valid_time,
        "timestamp": valid_time,
        "transaction_time": valid_time,
        "recorded_at": valid_time,
        "attributes": attributes,
        "metadata": attributes,
        "properties": attributes,
    }

    node_cls = _discover_graph_node_class(graph)
    if node_cls is not None:
        if hasattr(node_cls, "model_fields"):
            allowed = set(node_cls.model_fields.keys())
        elif dataclasses.is_dataclass(node_cls):
            allowed = {f.name for f in dataclasses.fields(node_cls)}
        else:
            sig = inspect.signature(node_cls.__init__)
            allowed = {p for p in sig.parameters if p != "self"}

        filtered = {k: v for k, v in candidate_values.items() if not allowed or k in allowed}
        node_obj = node_cls(**filtered)
        if hasattr(graph, "upsert_node"):
            graph.upsert_node(node_obj)
        elif hasattr(graph, "add_node"):
            graph.add_node(node_obj)
        return

    for method_name in ("upsert_node", "add_node"):
        fn = getattr(graph, method_name, None)
        if fn is not None:
            sig = inspect.signature(fn)
            allowed = {p for p in sig.parameters if p != "self"}
            filtered = {k: v for k, v in candidate_values.items() if k in allowed}
            fn(**filtered)
            return


def summarize_journal_slice(
    rows: Sequence[Dict[str, Any]],
    *,
    daily_contribution_eur: float,
    max_position_weight: float,
    step_days: int,
) -> Dict[str, Any]:
    """
    EN: Computes hit rate, Brier score, simulated EUR capital growth, and per-ticker returns for a slice.
    DE: Berechnet Trefferquote, Brier-Score, simuliertes EUR-Kapitalwachstum und Ticker-Renditen für einen Abschnitt.
    """
    total = len(rows)
    verified = [r for r in rows if r.get("direction_correct") is not None]
    actionable = [r for r in verified if str(r.get("action_signal") or "HOLD").upper() in {"BUY", "SELL"}]
    correct_cnt = sum(1 for r in verified if int(r.get("direction_correct") or 0) == 1)
    hit_rate = round((correct_cnt / len(verified)) * 100.0, 2) if verified else 0.0

    brier_vals = [float(r["brier_score"]) for r in verified if r.get("brier_score") is not None]
    mean_brier = round(sum(brier_vals) / len(brier_vals), 4) if brier_vals else None

    principal = round(max(1, step_days) * float(daily_contribution_eur), 2)
    equity = principal
    per_ticker_ret: Dict[str, float] = {}
    raw_return_sum = 0.0

    for r in actionable:
        sig = str(r.get("action_signal") or "HOLD").upper()
        act_delta = float(r.get("actual_delta_pct") or 0.0)
        signed_ret = act_delta if sig == "BUY" else -act_delta
        raw_return_sum += signed_ret
        tkr = str(r.get("ticker") or "UNKNOWN")
        per_ticker_ret[tkr] = round(per_ticker_ret.get(tkr, 0.0) + signed_ret, 4)
        equity += equity * float(max_position_weight) * (signed_ret / 100.0)

    pnl = round(equity - principal, 2)
    roi = round((pnl / principal) * 100.0, 2) if principal > 0 else 0.0
    return {
        "decisions_total": total,
        "verified_decisions": len(verified),
        "actionable_signals": len(actionable),
        "hit_rate_pct": hit_rate,
        "mean_brier_score": mean_brier,
        "contribution_days": max(1, step_days),
        "principal_eur": principal,
        "current_equity_eur": round(equity, 2),
        "strategy_pnl_eur": pnl,
        "roi_pct": roi,
        "raw_signal_return_pct_sum": round(raw_return_sum, 4),
        "per_ticker_return_pct": per_ticker_ret,
    }
