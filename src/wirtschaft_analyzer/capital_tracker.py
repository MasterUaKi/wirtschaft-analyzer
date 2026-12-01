# File: src/wirtschaft_analyzer/capital_tracker.py
# Version: 0.3.6 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Cumulative EUR capital tracker supporting daily 17 EUR contributions (~500 EUR/month) and strategy signal PnL.
# DE: Kumulativer EUR-Kapital-Tracker mit täglichen 17-EUR-Einlagen (~500 EUR/Monat) und Strategie-Signalen.

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from wirtschaft_analyzer.journal import DecisionJournalStore


def _count_daily_contributions(start_date: date, end_date: date) -> int:
    """
    EN: Counts inclusive calendar days in [start_date, end_date] for daily contributions.
    DE: Zählt die inklusiven Kalendertage im Zeitraum [start_date, end_date] für tägliche Einlagen.
    """
    if end_date < start_date:
        return 0
    return (end_date.toordinal() - start_date.toordinal()) + 1


def compute_cumulative_capital_report(
    *,
    journal_path: Path | str,
    start_date: date = date(2026, 11, 30),
    as_of_date: Optional[date] = None,
    daily_contribution_eur: float = 17.0,
    max_position_weight: float = 0.25,
) -> Dict[str, Any]:
    """
    EN: Computes cumulative EUR principal from daily 17 EUR contributions (~500 EUR/month)
        and strategy equity from verified decisions in DecisionJournalStore.
    DE: Berechnet das kumulierte Kapital aus täglichen 17-EUR-Einlagen (~500 EUR/Monat)
        sowie das Strategie-Kapital aus verifizierten Entscheidungen im DecisionJournalStore.
    """
    eval_date = as_of_date or datetime.now(timezone.utc).date()
    contribution_days = _count_daily_contributions(start_date, eval_date)
    principal_eur = round(contribution_days * float(daily_contribution_eur), 2)

    store = DecisionJournalStore(journal_path)
    try:
        rows = store.list_decisions_with_outcomes()
    finally:
        store.close()

    verified_rows = [
        r for r in rows
        if str(r.get("status") or "").upper() == "VERIFIED" or r.get("direction_correct") is not None
    ]

    strategy_return_pct_sum = 0.0
    correct_count = 0
    actionable_signals = 0
    per_ticker_pnl_pct: Dict[str, float] = {}

    for row in verified_rows:
        sig = str(row.get("action_signal") or "HOLD").upper()
        if sig in {"BUY", "SELL"}:
            actionable_signals += 1
        if row.get("direction_correct") is not None and int(row["direction_correct"]) == 1:
            correct_count += 1

        ret_pct = row.get("signal_return_pct")
        if ret_pct is None:
            act_delta = float(row.get("actual_delta_pct") or 0.0)
            if sig == "BUY":
                ret_pct = act_delta
            elif sig == "SELL":
                ret_pct = -act_delta
            else:
                ret_pct = 0.0

        ret_val = float(ret_pct or 0.0)
        strategy_return_pct_sum += ret_val
        ticker = str(row.get("ticker") or "UNKNOWN")
        per_ticker_pnl_pct[ticker] = round(per_ticker_pnl_pct.get(ticker, 0.0) + ret_val, 4)

    effective_return_rate = (strategy_return_pct_sum / 100.0) * float(max_position_weight)
    strategy_pnl_eur = round(principal_eur * effective_return_rate, 2)
    current_equity_eur = round(principal_eur + strategy_pnl_eur, 2)
    roi_pct = round((strategy_pnl_eur / principal_eur) * 100.0, 2) if principal_eur > 0 else 0.0
    hit_rate_pct = round((correct_count / len(verified_rows)) * 100.0, 2) if verified_rows else 0.0
    approx_monthly_eur = round(float(daily_contribution_eur) * 30.0, 2)

    return {
        "as_of_date": eval_date.isoformat(),
        "start_date": start_date.isoformat(),
        "contribution_mode": "daily",
        "daily_contribution_eur": round(float(daily_contribution_eur), 2),
        "approx_30d_contribution_eur": approx_monthly_eur,
        "contribution_days": contribution_days,
        "principal_eur": principal_eur,
        "current_equity_eur": current_equity_eur,
        "strategy_pnl_eur": strategy_pnl_eur,
        "roi_pct": roi_pct,
        "verified_decisions": len(verified_rows),
        "actionable_signals": actionable_signals,
        "hit_rate_pct": hit_rate_pct,
        "raw_signal_return_pct_sum": round(strategy_return_pct_sum, 4),
        "per_ticker_return_pct": per_ticker_pnl_pct,
    }
