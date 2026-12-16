# File: src/wirtschaft_analyzer/capital_tracker.py
# Version: 0.6.1 | Release Date: 2026-12-16
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Cumulative EUR capital tracker with bearish-flip exit, 35% single-stock cap, and full SELL-proceeds reinvestment.
# DE: Kumulativer EUR-Kapital-Tracker mit Bearish-Flip-Exit, 35%-Einzeltitel-Limit und vollstaendiger Reinvestition.

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from wirtschaft_analyzer.journal import DecisionJournalStore


def _count_daily_contributions(start_date: date, end_date: date) -> int:
    """
    EN: Counts inclusive calendar days in [start_date, end_date] for daily contributions.
    DE: Zaehlt die inklusiven Kalendertage im Zeitraum [start_date, end_date] fuer taegliche Einlagen.
    """
    if end_date < start_date:
        return 0
    return (end_date.toordinal() - start_date.toordinal()) + 1


def _extract_day_str(raw_ts: Any) -> Optional[str]:
    if raw_ts is None:
        return None
    txt = str(raw_ts).strip()
    if len(txt) >= 10:
        return txt[:10]
    return None


def simulate_cash_pool_portfolio(
    rows: Sequence[Dict[str, Any]],
    *,
    start_date: Optional[date] = None,
    as_of_date: Optional[date] = None,
    step_days: Optional[int] = None,
    daily_contribution_eur: float = 17.0,
    max_position_weight: float = 0.25,
    reinvest_free_cash: bool = True,
    allow_short: bool = False,
    hold_until_sell: bool = True,
    exit_on_bearish_signal: bool = True,
    max_single_position_share: float = 0.35,
) -> Dict[str, Any]:
    """
    EN: Simulates a spot cash-pool portfolio where daily 17 EUR contributions AND 100% of proceeds
        freed by SELL signals or bearish (DOWN) forecast reversals on held positions are pooled into
        free_cash_eur and deployed across BUY signals up to max_single_position_share (default 35%).
    DE: Simuliert ein Spot-Cash-Pool-Portfolio, bei dem taegliche 17-EUR-Einlagen UND 100% der durch
        SELL-Signale oder DOWN-Trendwechsel gehaltenen Positionen freiwerdenden Mittel in free_cash_eur
        gebuendelt und bis max_single_position_share (Standard 35%) in BUY-Signale investiert werden.
    """
    all_rows = list(rows)
    verified_rows = [
        r for r in all_rows
        if str(r.get("status") or "").upper() == "VERIFIED"
        or r.get("verified_at") is not None
        or r.get("direction_correct") is not None
    ]

    correct_count = 0
    actionable_signals = 0
    raw_return_sum = 0.0
    per_ticker_raw_pct: Dict[str, float] = {}
    briers: List[float] = []

    for row in verified_rows:
        sig = str(row.get("action_signal") or row.get("signal_action") or "HOLD").upper()
        if sig in {"BUY", "SELL"}:
            actionable_signals += 1
        if row.get("direction_correct") is not None and int(row["direction_correct"]) == 1:
            correct_count += 1
        if row.get("brier_score") is not None:
            briers.append(float(row["brier_score"]))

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
        raw_return_sum += ret_val
        tkr = str(row.get("ticker") or "UNKNOWN").upper()
        per_ticker_raw_pct[tkr] = round(per_ticker_raw_pct.get(tkr, 0.0) + ret_val, 4)

    rows_by_day: Dict[str, List[Dict[str, Any]]] = {}
    for idx, row in enumerate(all_rows):
        d_key = _extract_day_str(row.get("decided_at")) or _extract_day_str(row.get("verified_at"))
        if d_key is None:
            d_key = f"1970-01-{min(28, idx + 1):02d}"
        rows_by_day.setdefault(d_key, []).append(row)

    sorted_row_days = sorted(rows_by_day.keys())
    if start_date is not None and as_of_date is not None:
        day_keys: List[str] = []
        cur_d = start_date
        while cur_d <= as_of_date:
            day_keys.append(cur_d.isoformat())
            cur_d += timedelta(days=1)
        contribution_days = max(1, len(day_keys))
    elif step_days is not None and step_days > 0:
        contribution_days = int(step_days)
        day_keys = list(sorted_row_days)
        while len(day_keys) < contribution_days:
            day_keys.append(f"1969-01-{len(day_keys) + 1:02d}")
        day_keys.sort()
    else:
        day_keys = sorted_row_days or ["1970-01-01"]
        contribution_days = len(day_keys)

    daily_eur = float(daily_contribution_eur)
    principal_eur = 0.0
    free_cash_eur = 0.0
    open_positions: Dict[str, float] = {}
    per_ticker_pnl_eur: Dict[str, float] = {}
    total_sell_proceeds_reinvested = 0.0
    executed_buys = 0
    executed_sells = 0
    bearish_flip_exits = 0

    cap_share = max(0.05, min(1.0, float(max_single_position_share)))
    legacy_weight = max(0.01, min(1.0, float(max_position_weight)))

    for d_key in day_keys:
        principal_eur += daily_eur
        free_cash_eur += daily_eur

        day_rows = rows_by_day.get(d_key, [])
        if not day_rows:
            continue

        day_delta_by_ticker: Dict[str, float] = {}
        day_verified_by_ticker: Dict[str, bool] = {}
        exit_candidates: List[Tuple[str, bool, bool]] = []
        buy_candidates: List[Dict[str, Any]] = []

        for r in day_rows:
            tkr = str(r.get("ticker") or "UNKNOWN").upper()
            sig = str(r.get("action_signal") or r.get("signal_action") or "HOLD").upper()
            pred_dir = str(r.get("predicted_direction") or "").upper()
            is_ver = (
                str(r.get("status") or "").upper() == "VERIFIED"
                or r.get("verified_at") is not None
                or r.get("direction_correct") is not None
            )
            if is_ver and r.get("actual_delta_pct") is not None:
                day_delta_by_ticker[tkr] = float(r["actual_delta_pct"])
                day_verified_by_ticker[tkr] = True

            is_explicit_sell = sig == "SELL"
            is_bearish_flip = bool(exit_on_bearish_signal) and (tkr in open_positions) and (pred_dir == "DOWN")
            if is_explicit_sell or is_bearish_flip:
                exit_candidates.append((tkr, is_explicit_sell, is_bearish_flip and not is_explicit_sell))
            elif sig == "BUY":
                buy_candidates.append(r)

        # 1. Close held positions on explicit SELL or bearish (DOWN) reversal and return 100% proceeds to free_cash_eur.
        short_positions_today: Dict[str, float] = {}
        for tkr, is_explicit_sell, is_flip_only in exit_candidates:
            if tkr in open_positions:
                proceeds = open_positions.pop(tkr)
                free_cash_eur += proceeds
                total_sell_proceeds_reinvested += proceeds
                executed_sells += 1
                if is_flip_only:
                    bearish_flip_exits += 1
            elif is_explicit_sell and allow_short and free_cash_eur > 1e-6:
                budget_pool = free_cash_eur if reinvest_free_cash else min(free_cash_eur, daily_eur)
                short_alloc = budget_pool * (0.25 if reinvest_free_cash else legacy_weight)
                if short_alloc > 1e-6:
                    free_cash_eur -= short_alloc
                    short_positions_today[tkr] = short_alloc
                    executed_sells += 1

        # 2. Deploy available free_cash_eur across today's BUY signals subject to max_single_position_share.
        if buy_candidates and free_cash_eur > 1e-6:
            deployable_cash = (
                free_cash_eur
                if reinvest_free_cash
                else min(free_cash_eur, daily_eur * legacy_weight * len(buy_candidates))
            )
            scored: List[Tuple[float, str]] = []
            for r in buy_candidates:
                tkr = str(r.get("ticker") or "UNKNOWN").upper()
                prob = float(r.get("calibrated_probability") or 0.60)
                pred_d = abs(float(r.get("predicted_delta_pct") or 0.50))
                score = max(0.01, prob * max(0.05, pred_d))
                scored.append((score, tkr))

            total_equity_now = free_cash_eur + sum(open_positions.values()) + sum(short_positions_today.values())
            max_eur_per_ticker = total_equity_now * cap_share
            remaining_to_deploy = min(free_cash_eur, deployable_cash)

            active_pool = list(scored)
            while active_pool and remaining_to_deploy > 1e-6:
                weight_sum = sum(w for w, _ in active_pool)
                if weight_sum <= 0:
                    break
                next_pool: List[Tuple[float, str]] = []
                spent_this_pass = 0.0
                for w, tkr in active_pool:
                    current_tkr_eur = open_positions.get(tkr, 0.0)
                    room = max(0.0, max_eur_per_ticker - current_tkr_eur)
                    if room <= 1e-6:
                        continue
                    desired = remaining_to_deploy * (w / weight_sum)
                    actual_alloc = min(desired, room, free_cash_eur - spent_this_pass)
                    if actual_alloc > 1e-6:
                        open_positions[tkr] = current_tkr_eur + actual_alloc
                        spent_this_pass += actual_alloc
                        executed_buys += 1
                    if (room - actual_alloc) > 1e-6:
                        next_pool.append((w, tkr))
                if spent_this_pass <= 1e-6:
                    break
                free_cash_eur -= spent_this_pass
                remaining_to_deploy -= spent_this_pass
                active_pool = next_pool

        # 3. Mark open positions to market for verified 24h outcomes on day d.
        for tkr in list(open_positions.keys()):
            if day_verified_by_ticker.get(tkr, False):
                delta_pct = day_delta_by_ticker.get(tkr, 0.0)
                old_val = open_positions[tkr]
                new_val = max(0.0, old_val * (1.0 + delta_pct / 100.0))
                per_ticker_pnl_eur[tkr] = round(per_ticker_pnl_eur.get(tkr, 0.0) + (new_val - old_val), 4)
                if hold_until_sell:
                    open_positions[tkr] = new_val
                else:
                    del open_positions[tkr]
                    free_cash_eur += new_val
                    total_sell_proceeds_reinvested += new_val

        for tkr, short_val in short_positions_today.items():
            delta_pct = day_delta_by_ticker.get(tkr, 0.0)
            returned_val = max(0.0, short_val * (1.0 - delta_pct / 100.0))
            per_ticker_pnl_eur[tkr] = round(per_ticker_pnl_eur.get(tkr, 0.0) + (returned_val - short_val), 4)
            free_cash_eur += returned_val
            total_sell_proceeds_reinvested += returned_val

    invested_equity_eur = round(sum(open_positions.values()), 2)
    free_cash_rounded = round(free_cash_eur, 2)
    principal_rounded = round(principal_eur, 2)
    current_equity_eur = round(free_cash_eur + sum(open_positions.values()), 2)
    strategy_pnl_eur = round(current_equity_eur - principal_eur, 2)
    roi_pct = round((strategy_pnl_eur / principal_eur) * 100.0, 2) if principal_eur > 0 else 0.0
    hit_rate_pct = round((correct_count / len(verified_rows)) * 100.0, 2) if verified_rows else 0.0
    mean_brier = round(sum(briers) / len(briers), 4) if briers else None
    utilization_pct = round((invested_equity_eur / current_equity_eur) * 100.0, 2) if current_equity_eur > 0 else 0.0

    return {
        "allocation_mode": "spot_cash_pool_reinvest" if reinvest_free_cash else "legacy_weighted",
        "exit_on_bearish_signal": bool(exit_on_bearish_signal),
        "max_single_position_share": round(cap_share, 4),
        "decisions_total": len(all_rows),
        "verified_decisions": len(verified_rows),
        "actionable_signals": actionable_signals,
        "executed_buys": executed_buys,
        "executed_sells": executed_sells,
        "bearish_flip_exits": bearish_flip_exits,
        "hit_rate_pct": hit_rate_pct,
        "mean_brier_score": mean_brier,
        "contribution_days": contribution_days,
        "principal_eur": principal_rounded,
        "free_cash_eur": free_cash_rounded,
        "invested_equity_eur": invested_equity_eur,
        "capital_utilization_pct": utilization_pct,
        "total_sell_proceeds_reinvested_eur": round(total_sell_proceeds_reinvested, 2),
        "current_equity_eur": current_equity_eur,
        "strategy_pnl_eur": strategy_pnl_eur,
        "roi_pct": roi_pct,
        "raw_signal_return_pct_sum": round(raw_return_sum, 4),
        "per_ticker_return_pct": per_ticker_raw_pct,
        "per_ticker_pnl_eur": per_ticker_pnl_eur,
        "open_positions_eur": {k: round(v, 2) for k, v in sorted(open_positions.items()) if v > 0.01},
    }


def compute_cumulative_capital_report(
    *,
    journal_path: Path | str,
    start_date: date = date(2026, 11, 30),
    as_of_date: Optional[date] = None,
    daily_contribution_eur: float = 17.0,
    max_position_weight: float = 0.25,
    reinvest_free_cash: bool = True,
    allow_short: bool = False,
    hold_until_sell: bool = True,
    exit_on_bearish_signal: bool = True,
    max_single_position_share: float = 0.35,
) -> Dict[str, Any]:
    """
    EN: Computes cumulative EUR principal from daily 17 EUR contributions (~510 EUR/month)
        and strategy equity with bearish-flip exit, 35% cap, and full SELL-proceeds reinvestment.
    DE: Berechnet das kumulierte Kapital aus taeglichen 17-EUR-Einlagen (~510 EUR/Monat)
        sowie das Strategie-Kapital mit Bearish-Flip-Exit, 35%-Limit und voller Reinvestition.
    """
    eval_date = as_of_date or datetime.now(timezone.utc).date()
    store = DecisionJournalStore(journal_path)
    try:
        rows = store.list_decisions_with_outcomes()
    finally:
        store.close()

    sim = simulate_cash_pool_portfolio(
        rows,
        start_date=start_date,
        as_of_date=eval_date,
        daily_contribution_eur=daily_contribution_eur,
        max_position_weight=max_position_weight,
        reinvest_free_cash=reinvest_free_cash,
        allow_short=allow_short,
        hold_until_sell=hold_until_sell,
        exit_on_bearish_signal=exit_on_bearish_signal,
        max_single_position_share=max_single_position_share,
    )
    approx_monthly_eur = round(float(daily_contribution_eur) * 30.0, 2)

    return {
        "as_of_date": eval_date.isoformat(),
        "start_date": start_date.isoformat(),
        "contribution_mode": "daily",
        "daily_contribution_eur": round(float(daily_contribution_eur), 2),
        "approx_30d_contribution_eur": approx_monthly_eur,
        **sim,
    }
