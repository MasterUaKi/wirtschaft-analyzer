# File: src/wirtschaft_analyzer/backtest_helpers.py
# Version: 0.3.8 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Helper utilities for BitemporalBacktestEngine (EntityObservation ingestion, semver lookup, slice metrics).
# DE: Hilfsfunktionen für BitemporalBacktestEngine (EntityObservation-Erfassung, Semver-Suche, Slice-Metriken).

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pycognition.temporal.graph import EntityObservation, TemporalEventGraph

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


def bind_pipeline_tickers(pipe: MarketForecastPipeline, tickers: Sequence[str]) -> Dict[str, str]:
    """
    EN: Registers canonical IDs for all watchlist tickers inside pipeline & collector lookup maps.
    DE: Registriert kanonische IDs für alle Watchlist-Ticker in den Zuordnungstabellen der Pipeline.
    """
    mapping: Dict[str, str] = {}
    for t in tickers:
        t_up = t.upper()
        cid = pipe._ticker_to_canonical.get(t_up) or f"equity:{t_up.lower()}"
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
    """
    EN: Ingests a bitemporal EntityObservation into TemporalEventGraph matching live feed semantics.
    DE: Erfasst eine bitemporale EntityObservation im TemporalEventGraph analog zum Live-Feed-Collector.
    """
    graph.ingest_observation(
        EntityObservation(
            canonical_id=canonical_id,
            source_id=source_id,
            raw_uri=raw_uri,
            title=title,
            attributes=attributes,
            valid_time=valid_time,
            transaction_time=transaction_time,
        )
    )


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
