# File: tests/test_cash_pool_capital.py
# Version: 0.6.1 | Release Date: 2026-12-16
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Unit tests verifying bearish-flip exit, 35% single-position cap, and SELL-proceeds reinvestment.
# DE: Modultests fuer Bearish-Flip-Exit, 35%-Einzelpositionslimit und SELL-Erloes-Reinvestition.

from __future__ import annotations

from datetime import date

import pytest

from wirtschaft_analyzer.capital_tracker import simulate_cash_pool_portfolio


def test_sell_proceeds_and_daily_cash_fully_reinvest_into_next_buy() -> None:
    rows = [
        # Day 1 (2026-12-01): +17 EUR -> BUY NVDA.US (+10% gain -> 18.70 EUR held)
        {
            "ticker": "NVDA.US",
            "decided_at": "2026-12-01T12:00:00+00:00",
            "verified_at": "2026-12-02T12:00:00+00:00",
            "action_signal": "BUY",
            "predicted_direction": "UP",
            "direction_correct": 1,
            "actual_delta_pct": 10.0,
            "calibrated_probability": 0.75,
            "predicted_delta_pct": 1.5,
        },
        # Day 2 (2026-12-02): +17 EUR -> SELL NVDA.US frees 18.70 EUR -> total 35.70 EUR invested into BUY AMZN.US (+20%)
        {
            "ticker": "NVDA.US",
            "decided_at": "2026-12-02T12:00:00+00:00",
            "verified_at": "2026-12-03T12:00:00+00:00",
            "action_signal": "SELL",
            "predicted_direction": "DOWN",
            "direction_correct": 1,
            "actual_delta_pct": -2.0,
            "calibrated_probability": 0.70,
            "predicted_delta_pct": -1.2,
        },
        {
            "ticker": "AMZN.US",
            "decided_at": "2026-12-02T12:00:00+00:00",
            "verified_at": "2026-12-03T12:00:00+00:00",
            "action_signal": "BUY",
            "predicted_direction": "UP",
            "direction_correct": 1,
            "actual_delta_pct": 20.0,
            "calibrated_probability": 0.78,
            "predicted_delta_pct": 1.8,
        },
    ]

    res = simulate_cash_pool_portfolio(
        rows,
        start_date=date(2026, 12, 1),
        as_of_date=date(2026, 12, 2),
        daily_contribution_eur=17.0,
        reinvest_free_cash=True,
        allow_short=False,
        hold_until_sell=True,
        exit_on_bearish_signal=True,
        max_single_position_share=1.0,
    )

    assert res["principal_eur"] == pytest.approx(34.00)
    assert res["total_sell_proceeds_reinvested_eur"] == pytest.approx(18.70)
    assert res["free_cash_eur"] == pytest.approx(0.00)
    assert res["invested_equity_eur"] == pytest.approx(42.84)
    assert res["current_equity_eur"] == pytest.approx(42.84)
    assert res["strategy_pnl_eur"] == pytest.approx(8.84)
    assert res["roi_pct"] == pytest.approx(26.00)


def test_bearish_down_forecast_exits_held_position_and_caps_share_at_35_pct() -> None:
    rows = [
        # Day 1: +17 EUR, 35% cap -> 5.95 EUR in MSFT.US (+10% -> 6.545 EUR), 11.05 EUR free cash
        {
            "ticker": "MSFT.US",
            "decided_at": "2026-12-01T12:00:00+00:00",
            "verified_at": "2026-12-02T12:00:00+00:00",
            "action_signal": "BUY",
            "predicted_direction": "UP",
            "direction_correct": 1,
            "actual_delta_pct": 10.0,
            "calibrated_probability": 0.72,
            "predicted_delta_pct": 1.2,
        },
        # Day 2: +17 EUR -> MSFT.US flips to DOWN (even with HOLD signal) -> exits 6.545 EUR, total equity = 34.595 EUR
        # 35% cap on AMZN.US = 12.10825 EUR (+10% -> 13.32 EUR), remaining cash stays free
        {
            "ticker": "MSFT.US",
            "decided_at": "2026-12-02T12:00:00+00:00",
            "verified_at": "2026-12-03T12:00:00+00:00",
            "action_signal": "HOLD",
            "predicted_direction": "DOWN",
            "direction_correct": 1,
            "actual_delta_pct": -5.0,
            "calibrated_probability": 0.58,
            "predicted_delta_pct": -0.8,
        },
        {
            "ticker": "AMZN.US",
            "decided_at": "2026-12-02T12:00:00+00:00",
            "verified_at": "2026-12-03T12:00:00+00:00",
            "action_signal": "BUY",
            "predicted_direction": "UP",
            "direction_correct": 1,
            "actual_delta_pct": 10.0,
            "calibrated_probability": 0.74,
            "predicted_delta_pct": 1.5,
        },
    ]

    res = simulate_cash_pool_portfolio(
        rows,
        start_date=date(2026, 12, 1),
        as_of_date=date(2026, 12, 2),
        daily_contribution_eur=17.0,
        reinvest_free_cash=True,
        allow_short=False,
        hold_until_sell=True,
        exit_on_bearish_signal=True,
        max_single_position_share=0.35,
    )

    assert res["bearish_flip_exits"] == 1
    assert res["executed_sells"] == 1
    assert "MSFT.US" not in res["open_positions_eur"]
    assert res["open_positions_eur"]["AMZN.US"] == pytest.approx(13.32)
    assert res["free_cash_eur"] == pytest.approx(22.49)
    assert res["current_equity_eur"] == pytest.approx(35.81)


def test_unowned_sell_does_not_open_phantom_short_when_allow_short_false() -> None:
    rows = [
        {
            "ticker": "UNH.US",
            "decided_at": "2026-12-01T12:00:00+00:00",
            "verified_at": "2026-12-02T12:00:00+00:00",
            "action_signal": "SELL",
            "predicted_direction": "DOWN",
            "direction_correct": 0,
            "actual_delta_pct": 15.0,
            "calibrated_probability": 0.68,
            "predicted_delta_pct": -1.5,
        },
    ]
    res = simulate_cash_pool_portfolio(
        rows,
        start_date=date(2026, 12, 1),
        as_of_date=date(2026, 12, 1),
        daily_contribution_eur=17.0,
        reinvest_free_cash=True,
        allow_short=False,
        exit_on_bearish_signal=True,
        max_single_position_share=0.35,
    )
    assert res["executed_sells"] == 0
    assert res["free_cash_eur"] == pytest.approx(17.00)
    assert res["current_equity_eur"] == pytest.approx(17.00)
