# File: src/wirtschaft_analyzer/capital_tracker.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Cumulative EUR capital tracker with v0.6.2 stop-loss (4%), max-hold (10 days),
#     same-day reentry block, consolidated buy orders, min_buy_order_eur, optional
#     fees/spread, and fallback/stale BUY guard with full SELL-proceeds reinvestment.
# DE: Kumulativer EUR-Kapital-Tracker mit v0.6.2-Stop-Loss (4%), Max-Hold (10 Tage),
#     Sperre fuer Wiedereinstieg am selben Tag, gebuendelten Kauforders, min_buy_order_eur,
#     optionalen Gebuehren/Spread sowie Fallback-/Stale-Kaufsperre und voller Reinvestition.

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from wirtschaft_analyzer.journal import DecisionJournalStore
from wirtschaft_analyzer.v062_patch_kit import RiskPolicyConfig, evaluate_position_exit

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "capital_kwargs_from_strategy_config",
    "simulate_cash_pool_portfolio",
    "compute_cumulative_capital_report",
]


@dataclass
class _OpenPosition:
    """
    EN: Internal open-lot state anchoring entry_date across top-ups and tracking
        pure market cost basis separately from entry fees/spread.
    DE: Interner Positionszustand, der entry_date bei Nachkaeufen beibehaelt und
        die reine Marktkostenbasis getrennt von Gebuehren/Spread verfolgt.
    """

    ticker: str
    shares: float
    market_cost_eur: float
    value_eur: float
    entry_date: date
    trading_days_held: int = 0

    @property
    def avg_market_entry_price(self) -> float:
        if self.shares <= 0.0:
            return 0.0
        return self.market_cost_eur / self.shares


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


def _parse_day_date(day_str: str) -> date:
    """
    EN: Safely parses YYYY-MM-DD into a date object with a deterministic fallback.
    DE: Parst YYYY-MM-DD sicher in ein date-Objekt mit deterministischem Rueckfallwert.
    """
    try:
        return date.fromisoformat(day_str[:10])
    except ValueError:
        return date(1970, 1, 1)


def _truthy_flag(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return False


def _load_evidence_dict(row: Dict[str, Any]) -> Dict[str, Any]:
    ev = row.get("evidence_snapshot")
    if isinstance(ev, dict):
        return ev
    raw_json = row.get("evidence_snapshot_json")
    if isinstance(raw_json, str) and raw_json.strip():
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            return {}
    return {}


def _is_fallback_or_stale_row(row: Dict[str, Any]) -> Tuple[bool, str]:
    """
    EN: Checks top-level journal columns and nested evidence_snapshot signal flags
        for fallback or stale market/news data.
    DE: Prueft Journal-Spalten sowie verschachtelte evidence_snapshot-Flags auf
        Fallback- oder veraltete Kurs-/Nachrichtendaten.
    """
    if _truthy_flag(row.get("used_fallback_quote")):
        return True, "used_fallback_quote"
    if _truthy_flag(row.get("used_fallback_news")):
        return True, "used_fallback_news"
    if _truthy_flag(row.get("used_fallback")):
        return True, "used_fallback"
    if _truthy_flag(row.get("stale_data")):
        return True, "stale_data"

    ev = _load_evidence_dict(row)
    if ev:
        se = ev.get("signal_evaluation") if isinstance(ev.get("signal_evaluation"), dict) else {}
        if _truthy_flag(se.get("used_fallback")):
            return True, "signal_evaluation.used_fallback"
        if _truthy_flag(se.get("stale_data")):
            return True, "signal_evaluation.stale_data"
        if _truthy_flag(ev.get("used_fallback_quote")):
            return True, "evidence.used_fallback_quote"
        if _truthy_flag(ev.get("used_fallback_news")):
            return True, "evidence.used_fallback_news"
        if _truthy_flag(ev.get("used_fallback")):
            return True, "evidence.used_fallback"
        if _truthy_flag(ev.get("stale_data")):
            return True, "evidence.stale_data"

    return False, ""


def _water_fill_allocations(
    candidates: Sequence[Tuple[float, str]],
    budget_eur: float,
    open_positions: Dict[str, _OpenPosition],
    max_eur_per_ticker: float,
) -> Dict[str, float]:
    """
    EN: Distributes budget_eur across scored BUY candidates subject to max_eur_per_ticker,
        returning one consolidated allocation per ticker for the current day.
    DE: Verteilt budget_eur gewichtet auf BUY-Kandidaten bis max_eur_per_ticker und liefert
        eine gebuendelte Zuteilung pro Ticker fuer den jeweiligen Tag.
    """
    planned: Dict[str, float] = {}
    remaining = max(0.0, float(budget_eur))
    active = list(candidates)

    while active and remaining > 1e-6:
        weight_sum = sum(w for w, _ in active)
        if weight_sum <= 0.0:
            break
        next_active: List[Tuple[float, str]] = []
        spent_this_pass = 0.0
        for w, tkr in active:
            cur_val = open_positions[tkr].value_eur if tkr in open_positions else 0.0
            already_planned = planned.get(tkr, 0.0)
            room = max(0.0, max_eur_per_ticker - (cur_val + already_planned))
            if room <= 1e-6:
                continue
            desired = remaining * (w / weight_sum)
            alloc = min(desired, room, remaining - spent_this_pass)
            if alloc > 1e-6:
                planned[tkr] = already_planned + alloc
                spent_this_pass += alloc
            if (room - alloc) > 1e-6:
                next_active.append((w, tkr))
        if spent_this_pass <= 1e-6:
            break
        remaining -= spent_this_pass
        active = next_active

    return planned


def capital_kwargs_from_strategy_config(config_path: Path | str) -> Dict[str, Any]:
    """
    EN: Reads supported v0.6.2 capital_plan parameters from a strategy JSON config file.
    DE: Liest unterstuetzte v0.6.2-capital_plan-Parameter aus einer Strategie-JSON-Datei.
    """
    raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    cap = raw.get("capital_plan") if isinstance(raw.get("capital_plan"), dict) else {}
    mapping: Dict[str, Any] = {}
    allowed_keys = (
        "daily_contribution_eur",
        "max_position_weight",
        "reinvest_free_cash",
        "allow_short",
        "hold_until_sell",
        "exit_on_bearish_signal",
        "max_single_position_share",
        "stop_loss_pct",
        "max_hold_days",
        "use_trading_days",
        "fee_per_order_eur",
        "spread_bps_per_side",
        "min_buy_order_eur",
        "block_same_day_reentry",
        "block_buy_on_fallback",
    )
    for key in allowed_keys:
        if key in cap and cap[key] is not None:
            mapping[key] = cap[key]
    return mapping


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
    EN: Simulates a spot cash-pool portfolio where daily EUR contributions AND proceeds freed
        by stop-loss, max-hold-days, explicit SELL, or bearish (DOWN) reversals are pooled into
        free_cash_eur and deployed across consolidated BUY orders up to max_single_position_share.
        Optional fee_per_order_eur, spread_bps_per_side, min_buy_order_eur, and fallback BUY
        guards protect net returns from micro-order drag and stale/fallback entries.
    DE: Simuliert ein Spot-Cash-Pool-Portfolio, bei dem taegliche EUR-Einlagen UND durch Stop-Loss,
        Max-Hold-Tage, explizites SELL oder DOWN-Trendwechsel freiwerdende Mittel in free_cash_eur
        gebuendelt und in konsolidierte BUY-Orders bis max_single_position_share investiert werden.
        Optionale Gebuehren, Spread, min_buy_order_eur und Fallback-Kaufsperre schuetzen die Rendite.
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
            d_key = (date(1970, 1, 1) + timedelta(days=idx)).isoformat()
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
        pad_idx = 0
        while len(day_keys) < contribution_days:
            day_keys.append((date(1969, 1, 1) + timedelta(days=pad_idx)).isoformat())
            pad_idx += 1
        day_keys.sort()
    else:
        day_keys = sorted_row_days or ["1970-01-01"]
        contribution_days = len(day_keys)

    daily_eur = float(daily_contribution_eur)
    cap_share = max(0.05, min(1.0, float(max_single_position_share)))
    legacy_weight = max(0.01, min(1.0, float(max_position_weight)))
    fee_eur = max(0.0, float(fee_per_order_eur))
    spread_bps = max(0.0, float(spread_bps_per_side))
    spread_frac = spread_bps / 10000.0
    min_order_eur = max(0.0, float(min_buy_order_eur))
    min_thresh = max(min_order_eur, (fee_eur + 0.01) if fee_eur > 0.0 else 0.0)

    policy = RiskPolicyConfig(
        stop_loss_pct=max(0.0, float(stop_loss_pct)),
        max_hold_days=max(0, int(max_hold_days)),
        use_trading_days=bool(use_trading_days),
        exit_on_bearish_signal=bool(exit_on_bearish_signal),
        max_single_position_share=cap_share,
        allow_short=bool(allow_short),
        fee_per_order_eur=fee_eur,
        spread_bps_per_side=spread_bps,
        min_buy_order_eur=min_order_eur,
        block_same_day_reentry=bool(block_same_day_reentry),
    )

    principal_eur = 0.0
    free_cash_eur = 0.0
    open_positions: Dict[str, _OpenPosition] = {}
    ticker_price_idx: Dict[str, float] = {}
    per_ticker_pnl_raw: Dict[str, float] = {}
    exit_log: List[Dict[str, Any]] = []

    total_sell_proceeds_reinvested = 0.0
    total_fees_eur = 0.0
    total_spread_cost_eur = 0.0
    executed_buys = 0
    executed_sells = 0
    bearish_flip_exits = 0
    stop_loss_exits = 0
    max_hold_exits = 0
    skipped_fallback_buys = 0
    skipped_min_order_buys = 0
    skipped_same_day_reentries = 0

    for d_key in day_keys:
        principal_eur += daily_eur
        free_cash_eur += daily_eur

        day_rows = rows_by_day.get(d_key, [])
        if not day_rows:
            continue

        cur_date_obj = _parse_day_date(d_key)
        day_delta_by_ticker: Dict[str, float] = {}
        day_verified_by_ticker: Dict[str, bool] = {}
        explicit_sell_tickers: Set[str] = set()
        bearish_flip_tickers: Set[str] = set()
        buy_candidates: List[Dict[str, Any]] = []

        # Advance trading-day holding age for positions carried into today.
        for pos in open_positions.values():
            pos.trading_days_held += 1
            pos.value_eur = pos.shares * ticker_price_idx.get(pos.ticker, 1.0)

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

            if sig == "SELL":
                explicit_sell_tickers.add(tkr)
            elif pred_dir == "DOWN":
                bearish_flip_tickers.add(tkr)

            if sig == "BUY":
                buy_candidates.append(r)

        # 1. Close held positions (priority: stop_loss -> max_hold_days -> explicit_sell -> bearish_flip).
        exited_today: Set[str] = set()
        for tkr in sorted(list(open_positions.keys())):
            pos = open_positions[tkr]
            px_now = ticker_price_idx.get(tkr, 1.0)
            pos.value_eur = pos.shares * px_now
            avg_entry_px = pos.avg_market_entry_price
            is_explicit_sell = tkr in explicit_sell_tickers
            is_bearish = tkr in bearish_flip_tickers

            risk_reason = evaluate_position_exit(
                avg_entry_price=avg_entry_px,
                current_price=px_now,
                entry_date=pos.entry_date,
                as_of_date=cur_date_obj,
                bearish_signal=is_bearish,
                policy=policy,
                trading_days_held=pos.trading_days_held,
            )
            if risk_reason in {"stop_loss", "max_hold_days"}:
                exit_reason: Optional[str] = risk_reason
            elif is_explicit_sell:
                exit_reason = "explicit_sell"
            elif risk_reason == "bearish_flip":
                exit_reason = "bearish_flip"
            else:
                exit_reason = None

            if exit_reason is None:
                continue

            gross_mtm = pos.shares * px_now
            sell_spread = gross_mtm * spread_frac
            after_spread = gross_mtm - sell_spread
            sell_fee = min(fee_eur, after_spread)
            net_proceeds = max(0.0, after_spread - sell_fee)
            exit_friction = gross_mtm - net_proceeds

            free_cash_eur += net_proceeds
            total_sell_proceeds_reinvested += net_proceeds
            total_fees_eur += sell_fee
            total_spread_cost_eur += sell_spread
            if exit_friction > 1e-12:
                per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) - exit_friction

            executed_sells += 1
            if exit_reason == "stop_loss":
                stop_loss_exits += 1
            elif exit_reason == "max_hold_days":
                max_hold_exits += 1
            elif exit_reason == "bearish_flip":
                bearish_flip_exits += 1

            dd_pct = ((px_now - avg_entry_px) / avg_entry_px * 100.0) if avg_entry_px > 0.0 else 0.0
            exit_log.append(
                {
                    "date": d_key,
                    "ticker": tkr,
                    "reason": exit_reason,
                    "held_calendar_days": max(0, (cur_date_obj - pos.entry_date).days),
                    "held_trading_days": pos.trading_days_held,
                    "avg_entry_price_idx": round(avg_entry_px, 6),
                    "exit_price_idx": round(px_now, 6),
                    "drawdown_pct": round(dd_pct, 4),
                    "gross_mtm_eur": round(gross_mtm, 2),
                    "net_proceeds_eur": round(net_proceeds, 2),
                }
            )
            del open_positions[tkr]
            exited_today.add(tkr)

        # Optional 1-day short positions on explicit SELL when allow_short=True.
        short_positions_today: Dict[str, float] = {}
        if allow_short:
            for tkr in sorted(explicit_sell_tickers):
                if tkr in exited_today or tkr in open_positions or free_cash_eur <= 1e-6:
                    continue
                budget_pool = free_cash_eur if reinvest_free_cash else min(free_cash_eur, daily_eur)
                short_alloc = budget_pool * (0.25 if reinvest_free_cash else legacy_weight)
                if short_alloc <= 1e-6:
                    continue
                order_fee = min(fee_eur, short_alloc)
                net_short_after_fee = max(0.0, short_alloc - order_fee)
                short_effective = (
                    net_short_after_fee / (1.0 + spread_frac)
                    if spread_frac > 0.0
                    else net_short_after_fee
                )
                short_entry_spread = net_short_after_fee - short_effective
                free_cash_eur -= short_alloc
                total_fees_eur += order_fee
                total_spread_cost_eur += short_entry_spread
                if (order_fee + short_entry_spread) > 1e-12:
                    per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) - (order_fee + short_entry_spread)
                short_positions_today[tkr] = short_effective
                executed_sells += 1

        # 2. Deploy free_cash_eur across consolidated BUY orders with fallback/reentry/min-order guards.
        if buy_candidates and free_cash_eur > 1e-6:
            scored_by_ticker: Dict[str, float] = {}
            for r in buy_candidates:
                tkr = str(r.get("ticker") or "UNKNOWN").upper()
                if policy.block_same_day_reentry and tkr in exited_today:
                    skipped_same_day_reentries += 1
                    continue
                if block_buy_on_fallback:
                    is_fb, _fb_reason = _is_fallback_or_stale_row(r)
                    if is_fb:
                        skipped_fallback_buys += 1
                        continue
                prob = float(r.get("calibrated_probability") or 0.60)
                pred_d = abs(float(r.get("predicted_delta_pct") or 0.50))
                score = max(0.01, prob * max(0.05, pred_d))
                if tkr not in scored_by_ticker or score > scored_by_ticker[tkr]:
                    scored_by_ticker[tkr] = score

            scored = sorted(
                ((score, tkr) for tkr, score in scored_by_ticker.items()),
                key=lambda item: (-item[0], item[1]),
            )
            if scored:
                deployable_cash = (
                    free_cash_eur
                    if reinvest_free_cash
                    else min(free_cash_eur, daily_eur * legacy_weight * len(scored))
                )
                total_equity_now = (
                    free_cash_eur
                    + sum(pos.value_eur for pos in open_positions.values())
                    + sum(short_positions_today.values())
                )
                max_eur_per_ticker = total_equity_now * cap_share
                remaining_to_deploy = min(free_cash_eur, deployable_cash)

                eligible: List[Tuple[float, str]] = []
                for w, tkr in scored:
                    cur_val = open_positions[tkr].value_eur if tkr in open_positions else 0.0
                    room = max(0.0, max_eur_per_ticker - cur_val)
                    if room <= 1e-6:
                        continue
                    if min_thresh > 1e-6 and room + 1e-9 < min_thresh:
                        skipped_min_order_buys += 1
                        continue
                    eligible.append((w, tkr))

                planned_orders: Dict[str, float] = {}
                if remaining_to_deploy + 1e-9 >= min_thresh:
                    while eligible:
                        allocs = _water_fill_allocations(
                            eligible, remaining_to_deploy, open_positions, max_eur_per_ticker
                        )
                        if not allocs:
                            break
                        if min_thresh <= 1e-6:
                            planned_orders = allocs
                            break
                        under_min = [
                            (w, tkr)
                            for w, tkr in eligible
                            if allocs.get(tkr, 0.0) + 1e-9 < min_thresh
                        ]
                        if not under_min:
                            planned_orders = allocs
                            break
                        under_min.sort(key=lambda item: (item[0], allocs.get(item[1], 0.0), item[1]))
                        drop_tkr = under_min[0][1]
                        eligible = [(w, tkr) for w, tkr in eligible if tkr != drop_tkr]
                        skipped_min_order_buys += 1
                else:
                    skipped_min_order_buys += len(eligible)

                for _w, tkr in eligible:
                    budget = min(planned_orders.get(tkr, 0.0), free_cash_eur)
                    if budget <= 1e-6:
                        continue
                    if min_thresh > 1e-6 and budget + 1e-9 < min_thresh:
                        skipped_min_order_buys += 1
                        continue

                    order_fee = min(fee_eur, budget)
                    net_after_fee = max(0.0, budget - order_fee)
                    market_val_added = (
                        net_after_fee / (1.0 + spread_frac) if spread_frac > 0.0 else net_after_fee
                    )
                    buy_spread_cost = net_after_fee - market_val_added
                    immediate_friction = budget - market_val_added

                    px_now = ticker_price_idx.get(tkr, 1.0)
                    if px_now <= 0.0:
                        px_now = 1.0
                        ticker_price_idx[tkr] = 1.0
                    shares_added = market_val_added / px_now

                    if tkr in open_positions:
                        pos = open_positions[tkr]
                        pos.shares += shares_added
                        pos.market_cost_eur += market_val_added
                        pos.value_eur = pos.shares * px_now
                    else:
                        open_positions[tkr] = _OpenPosition(
                            ticker=tkr,
                            shares=shares_added,
                            market_cost_eur=market_val_added,
                            value_eur=market_val_added,
                            entry_date=cur_date_obj,
                            trading_days_held=0,
                        )

                    free_cash_eur -= budget
                    total_fees_eur += order_fee
                    total_spread_cost_eur += buy_spread_cost
                    if immediate_friction > 1e-12:
                        per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) - immediate_friction
                    executed_buys += 1

        # 3. Mark open positions to market for verified 24h outcomes on day d.
        for tkr in list(open_positions.keys()):
            if day_verified_by_ticker.get(tkr, False):
                pos = open_positions[tkr]
                delta_pct = day_delta_by_ticker.get(tkr, 0.0)
                old_px = ticker_price_idx.get(tkr, 1.0)
                old_val = pos.shares * old_px
                new_px = max(0.0, old_px * (1.0 + delta_pct / 100.0))
                new_val = pos.shares * new_px
                ticker_price_idx[tkr] = new_px
                pos.value_eur = new_val
                per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) + (new_val - old_val)

                if not hold_until_sell:
                    sell_spread = new_val * spread_frac
                    after_spread = new_val - sell_spread
                    sell_fee = min(fee_eur, after_spread)
                    net_proceeds = max(0.0, after_spread - sell_fee)
                    exit_friction = new_val - net_proceeds
                    if exit_friction > 1e-12:
                        per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) - exit_friction
                    total_fees_eur += sell_fee
                    total_spread_cost_eur += sell_spread
                    del open_positions[tkr]
                    free_cash_eur += net_proceeds
                    total_sell_proceeds_reinvested += net_proceeds

        for tkr, short_val in short_positions_today.items():
            delta_pct = day_delta_by_ticker.get(tkr, 0.0)
            gross_returned = max(0.0, short_val * (1.0 - delta_pct / 100.0))
            close_spread = gross_returned * spread_frac
            after_spread = gross_returned - close_spread
            close_fee = min(fee_eur, after_spread)
            net_returned = max(0.0, after_spread - close_fee)
            per_ticker_pnl_raw[tkr] = per_ticker_pnl_raw.get(tkr, 0.0) + (net_returned - short_val)
            total_fees_eur += close_fee
            total_spread_cost_eur += close_spread
            free_cash_eur += net_returned
            total_sell_proceeds_reinvested += net_returned

    open_vals = {k: pos.value_eur for k, pos in sorted(open_positions.items())}
    invested_equity_eur = round(sum(open_vals.values()), 2)
    free_cash_rounded = round(free_cash_eur, 2)
    principal_rounded = round(principal_eur, 2)
    current_equity_eur = round(free_cash_eur + sum(open_vals.values()), 2)
    strategy_pnl_eur = round(current_equity_eur - principal_eur, 2)
    roi_pct = round((strategy_pnl_eur / principal_eur) * 100.0, 2) if principal_eur > 0 else 0.0
    hit_rate_pct = round((correct_count / len(verified_rows)) * 100.0, 2) if verified_rows else 0.0
    mean_brier = round(sum(briers) / len(briers), 4) if briers else None
    utilization_pct = round((invested_equity_eur / current_equity_eur) * 100.0, 2) if current_equity_eur > 0 else 0.0
    per_ticker_pnl_eur = {k: round(v, 4) for k, v in per_ticker_pnl_raw.items()}

    return {
        "version": VERSION,
        "allocation_mode": "spot_cash_pool_reinvest" if reinvest_free_cash else "legacy_weighted",
        "exit_on_bearish_signal": bool(exit_on_bearish_signal),
        "max_single_position_share": round(cap_share, 4),
        "stop_loss_pct": round(policy.stop_loss_pct, 4),
        "max_hold_days": int(policy.max_hold_days),
        "use_trading_days": bool(policy.use_trading_days),
        "fee_per_order_eur": round(fee_eur, 4),
        "spread_bps_per_side": round(spread_bps, 4),
        "min_buy_order_eur": round(min_order_eur, 2),
        "block_same_day_reentry": bool(policy.block_same_day_reentry),
        "block_buy_on_fallback": bool(block_buy_on_fallback),
        "decisions_total": len(all_rows),
        "verified_decisions": len(verified_rows),
        "actionable_signals": actionable_signals,
        "executed_buys": executed_buys,
        "executed_sells": executed_sells,
        "bearish_flip_exits": bearish_flip_exits,
        "stop_loss_exits": stop_loss_exits,
        "max_hold_exits": max_hold_exits,
        "skipped_fallback_buys": skipped_fallback_buys,
        "skipped_min_order_buys": skipped_min_order_buys,
        "skipped_same_day_reentries": skipped_same_day_reentries,
        "total_fees_eur": round(total_fees_eur, 2),
        "total_spread_cost_eur": round(total_spread_cost_eur, 2),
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
        "open_positions_eur": {k: round(v, 2) for k, v in open_vals.items() if v > 0.01},
        "exit_log": exit_log,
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
    EN: Computes cumulative EUR principal from daily contributions (~510 EUR/month) and
        v0.6.2 strategy equity with stop-loss (4%), max-hold (10d), fallback BUY guard,
        consolidated orders, optional fees/spread, and full SELL-proceeds reinvestment.
    DE: Berechnet das kumulierte Kapital aus taeglichen Einlagen (~510 EUR/Monat) sowie das
        v0.6.2-Strategie-Kapital mit Stop-Loss (4%), Max-Hold (10T), Fallback-Kaufsperre,
        gebuendelten Orders, optionalen Gebuehren/Spread und voller Reinvestition.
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
        stop_loss_pct=stop_loss_pct,
        max_hold_days=max_hold_days,
        use_trading_days=use_trading_days,
        fee_per_order_eur=fee_per_order_eur,
        spread_bps_per_side=spread_bps_per_side,
        min_buy_order_eur=min_buy_order_eur,
        block_same_day_reentry=block_same_day_reentry,
        block_buy_on_fallback=block_buy_on_fallback,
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
