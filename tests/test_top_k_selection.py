# File: tests/test_top_k_selection.py
# Version: 0.6.0 | Release Date: 2026-12-14
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Unit tests for cross-sectional Top-K signal selection and sector caps in v0.6.0.
# DE: Modultests fuer querschnittliche Top-K-Signalauswahl und Sektorobergrenzen in v0.6.0.

from __future__ import annotations

from datetime import datetime, timezone

from pycognition.prediction.hypothesis import Hypothesis, PredictionDirection
from pycognition.verification import CalibrationReport

from wirtschaft_analyzer.models import InstrumentConfig
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.strategy_signals import SignalPolicyConfig, StrategyConfig


def _build_test_pipeline(top_k_enabled: bool = True) -> MarketForecastPipeline:
    instruments = [
        InstrumentConfig(ticker="NVDA.US", canonical_name="NVIDIA", quote_url="https://example.com/nvda", news_rss_url="https://example.com/rss"),
        InstrumentConfig(ticker="MSFT.US", canonical_name="Microsoft", quote_url="https://example.com/msft", news_rss_url="https://example.com/rss"),
        InstrumentConfig(ticker="AMZN.US", canonical_name="Amazon", quote_url="https://example.com/amzn", news_rss_url="https://example.com/rss"),
        InstrumentConfig(ticker="JPM.US", canonical_name="JPMorgan", quote_url="https://example.com/jpm", news_rss_url="https://example.com/rss"),
    ]
    raw_cfg = {
        "version": "0.6.0",
        "top_k_selection": {
            "enabled": top_k_enabled,
            "max_daily_signals": 2,
            "max_signals_per_sector": 1,
            "ranking_metric": "prob_x_abs_delta",
            "downgrade_signal": "HOLD",
            "downgrade_reason": "top_k_rank_cutoff",
            "ticker_sectors": {
                "NVDA.US": "information_technology",
                "MSFT.US": "information_technology",
                "AMZN.US": "consumer_discretionary",
                "JPM.US": "financials",
            },
        },
    }
    strat_cfg = StrategyConfig(
        version="0.6.0",
        release_date="2026-12-14",
        author="Oleh Riabtsev (MasterUaKi)",
        signal_policy=SignalPolicyConfig(
            min_calibrated_probability=0.52,
            min_buy_delta_pct=0.20,
            max_sell_delta_pct=-0.20,
            min_matched_headlines=5,
        ),
        raw=raw_cfg,
    )
    pipe = MarketForecastPipeline(
        instruments=instruments,
        enable_semantic_predictor=False,
        enable_calibration=False,
        enable_self_healing=False,
        strategy_config=strat_cfg,
        in_memory=True,
    )
    for inst in instruments:
        cid = f"equity:{inst.ticker}"
        pipe._ticker_to_canonical[inst.ticker] = cid
        pipe._canonical_to_ticker[cid] = inst.ticker
        pipe._latest_price_by_ticker[inst.ticker] = 100.0
    return pipe


def test_top_k_respects_sector_cap_and_max_daily_signals() -> None:
    pipe = _build_test_pipeline(top_k_enabled=True)
    now = datetime(2026, 12, 14, 8, 0, tzinfo=timezone.utc)
    report = CalibrationReport(
        sample_count=10,
        mean_predicted_prob=0.60,
        empirical_hit_rate=0.55,
        mean_brier_score=0.24,
        bias_offset=0.0,
        shrinkage_factor=1.0,
    )
    specs = [
        ("NVDA.US", PredictionDirection.UP, 1.50, 0.70),   # score = 1.050 (IT #1 -> BUY)
        ("MSFT.US", PredictionDirection.UP, 1.40, 0.68),   # score = 0.952 (IT #2 -> HOLD, sector cap)
        ("AMZN.US", PredictionDirection.UP, 1.10, 0.65),   # score = 0.715 (Consumer #1 -> BUY)
        ("JPM.US", PredictionDirection.DOWN, -0.90, 0.64), # score = 0.576 (Financials #1 -> HOLD, daily cap K=2)
    ]
    items = []
    for tkr, direction, delta, prob in specs:
        hyp = Hypothesis.create(
            target_canonical_id=f"equity:{tkr}",
            target_metric="price",
            direction=direction,
            predicted_delta_pct=delta,
            predicted_value=round(100.0 * (1.0 + delta / 100.0), 4),
            baseline_value=100.0,
            probability=prob,
            confidence=0.80,
            horizon_seconds=86400,
            issued_at=now,
            metadata={"target_matched_headlines": 20},
        )
        items.append((hyp, prob))

    pipe.reconciler.log_hypothesis_decisions_batch(
        items=items,
        report=report,
        horizon_seconds=86400,
        decided_at=now,
    )

    by_tkr = {v["ticker"]: v for v in pipe.last_signals.values()}
    assert by_tkr["NVDA.US"]["signal"] == "BUY"
    assert by_tkr["NVDA.US"]["top_k"]["selected"] is True
    assert by_tkr["MSFT.US"]["signal"] == "HOLD"
    assert by_tkr["MSFT.US"]["reason"] == "top_k_rank_cutoff"
    assert by_tkr["AMZN.US"]["signal"] == "BUY"
    assert by_tkr["AMZN.US"]["top_k"]["selected"] is True
    assert by_tkr["JPM.US"]["signal"] == "HOLD"
    assert by_tkr["JPM.US"]["reason"] == "top_k_rank_cutoff"
    pipe.close()
