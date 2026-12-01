# File: tests/test_reconcile_and_skills.py
# Version: 0.3.6 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Compact pytest suite for reconcile_and_evolve(), register_system1_skill(), and rollback_system1_skill().
# DE: Kompakte Pytest-Suite für reconcile_and_evolve(), register_system1_skill() und rollback_system1_skill().

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
import pytest

from wirtschaft_analyzer.models import NewsEvent, QuoteTick
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.strategy_signals import ActionSignal


def _create_offline_pipeline(tmp_path: Path, subdir: str = "pipe_data") -> MarketForecastPipeline:
    wl_path = tmp_path / f"{subdir}_watchlist.json"
    wl_path.write_text(
        json.dumps({"instruments": [], "default_horizon_seconds": 86400}, indent=2),
        encoding="utf-8",
    )
    strat_path = tmp_path / f"{subdir}_strategy.json"
    strat_path.write_text(
        json.dumps(
            {
                "version": "0.3.6",
                "release_date": "2026-12-01",
                "forecasting": {
                    "default_horizon_seconds": 86400,
                    "enable_semantic_predictor": False,
                    "min_matched_headlines_for_directional": 0,
                },
                "calibration": {"enabled": False, "min_samples": 3, "learning_rate": 0.35},
                "signal_policy": {
                    "min_calibrated_probability": 0.52,
                    "min_buy_delta_pct": 0.10,
                    "max_sell_delta_pct": -0.10,
                    "min_matched_headlines": 0,
                    "allow_fallback_assisted_signals": True,
                    "hold_on_stale_data": True,
                    "hold_on_low_headline_count": False,
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return MarketForecastPipeline.from_config_file(
        config_path=wl_path,
        data_dir=tmp_path / subdir,
        enable_semantic_predictor=False,
        enable_calibration=False,
        enable_self_healing=False,
        strategy_config_path=strat_path,
    )


def test_register_rollback_and_fallback_of_system1_skill(tmp_path: Path) -> None:
    """
    EN: Verifies System 1 skill registration, AST guard, version rollback, and safe fallback on runtime error.
    DE: Prüft Registrierung, AST-Schutz, Rollback und sicheren Fallback bei Laufzeitfehlern in System-1-Skills.
    """
    pipe = _create_offline_pipeline(tmp_path, "skills_lifecycle")

    # Unsafe AST (import os) must be rejected before compile().
    with pytest.raises(ValueError):
        pipe.register_system1_skill(
            version="0.9.0",
            source_code="import os\ndef run_system1(ctx):\n    return 'BUY'\n",
            activate_immediately=True,
        )

    skill_v1 = (
        "def run_system1(ctx):\n"
        "    if ctx.get('direction') == 'UP' and float(ctx.get('calibrated_probability', 0.0)) >= 0.60:\n"
        "        return 'BUY'\n"
        "    return ctx.get('default_signal', 'HOLD')\n"
    )
    skill_v2 = (
        "def run_system1(ctx):\n"
        "    if ctx.get('direction') == 'UP' and float(ctx.get('calibrated_probability', 0.0)) >= 0.90:\n"
        "        return 'BUY'\n"
        "    return 'HOLD'\n"
    )

    rec1 = pipe.register_system1_skill(version="1.0.0", source_code=skill_v1, activate_immediately=True)
    assert rec1.status == "active"

    ev1, active1 = pipe.evaluate_signal_with_skill_or_engine(
        direction="UP",
        predicted_delta_pct=0.80,
        calibrated_probability=0.65,
        matched_headlines_count=5,
        ticker="SAP.DE",
    )
    assert active1 is not None and active1.version == "1.0.0"
    assert ev1.signal == ActionSignal.BUY

    pipe.register_system1_skill(version="1.1.0", source_code=skill_v2, activate_immediately=True)
    ev2, active2 = pipe.evaluate_signal_with_skill_or_engine(
        direction="UP",
        predicted_delta_pct=0.80,
        calibrated_probability=0.65,
        matched_headlines_count=5,
        ticker="SAP.DE",
    )
    assert active2 is not None and active2.version == "1.1.0"
    assert ev2.signal == ActionSignal.HOLD

    rolled = pipe.rollback_system1_skill(reason="degraded_buy_coverage")
    assert rolled.version == "1.0.0"
    assert rolled.status == "active"

    ev3, active3 = pipe.evaluate_signal_with_skill_or_engine(
        direction="UP",
        predicted_delta_pct=0.80,
        calibrated_probability=0.65,
        matched_headlines_count=5,
        ticker="SAP.DE",
    )
    assert active3 is not None and active3.version == "1.0.0"
    assert ev3.signal == ActionSignal.BUY

    # Broken skill raising ZeroDivisionError must fall back cleanly to StrategySignalEngine.
    broken_skill = "def run_system1(ctx):\n    return 1 / 0\n"
    pipe.register_system1_skill(version="1.2.0", source_code=broken_skill, activate_immediately=True)
    ev_fb, active_fb = pipe.evaluate_signal_with_skill_or_engine(
        direction="UP",
        predicted_delta_pct=0.80,
        calibrated_probability=0.65,
        matched_headlines_count=5,
        ticker="SAP.DE",
    )
    assert active_fb is not None and active_fb.version == "1.2.0"
    assert ev_fb.signal == ActionSignal.BUY
    assert "fallback" in ev_fb.reason.lower()

    pipe.close()


@pytest.mark.asyncio
async def test_reconcile_and_evolve_detects_mismatch_and_activates_skill(tmp_path: Path) -> None:
    """
    EN: Reconciles yesterday's bullish forecast against today's price drop and negative news,
        verifies journal outcome update, and checks evolved System 1 skill activation.
    DE: Gleicht gestrige bullische Prognose mit heutigem Kursrückgang und negativen News ab,
        prüft Journal-Aktualisierung und Aktivierung des weiterentwickelten System-1-Skills.
    """
    pipe = _create_offline_pipeline(tmp_path, "reconcile_mismatch")
    yesterday = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    today = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)

    await pipe.ingest_quote(
        QuoteTick(
            ticker="SAP.DE",
            price=100.0,
            source_id="feed_test",
            raw_uri="https://example.local/quotes/SAP.DE?d=1",
            valid_time=yesterday,
            transaction_time=yesterday,
        )
    )
    await pipe.ingest_news(
        NewsEvent(
            headline="SAP expands cloud guidance",
            source_id="rss_test",
            raw_uri="https://example.local/news/sap-1",
            sentiment_score=0.65,
            matched_ticker="SAP.DE",
            valid_time=yesterday,
            transaction_time=yesterday,
        )
    )
    hyps = await pipe.generate_hypotheses(horizon_seconds=86400, reference_time=yesterday)
    assert len(hyps) == 1

    # Today: price drops -2.5% and negative headline arrives.
    await pipe.ingest_quote(
        QuoteTick(
            ticker="SAP.DE",
            price=97.5,
            source_id="feed_test",
            raw_uri="https://example.local/quotes/SAP.DE?d=2",
            valid_time=today,
            transaction_time=today,
        )
    )
    await pipe.ingest_news(
        NewsEvent(
            headline="SAP faces regulatory delay warning",
            source_id="rss_test",
            raw_uri="https://example.local/news/sap-2",
            sentiment_score=-0.45,
            matched_ticker="SAP.DE",
            valid_time=today,
            transaction_time=today,
        )
    )

    res = pipe.reconcile_and_evolve(reference_time=today, next_skill_version="1.1.0")
    assert res["reconciled_count"] == 1
    assert res["mismatch_count"] == 1
    assert res["evolution"] is not None
    assert res["evolution"]["version"] == "1.1.0"
    assert res["evolution"]["activated"] is True

    patterns = {d["pattern_id"] for d in res["evolution"]["dependencies"]}
    assert "low_headline_coverage" in patterns

    journal_rows = pipe.journal.list_decisions_with_outcomes()
    assert len(journal_rows) == 1
    assert journal_rows[0]["status"] == "VERIFIED"
    assert int(journal_rows[0]["direction_correct"]) == 0
    assert journal_rows[0]["actual_delta_pct"] == pytest.approx(-2.5)

    # Evolved skill must now gate low-headline BUY signals onto HOLD.
    gated_eval, active_rec = pipe.evaluate_signal_with_skill_or_engine(
        direction="UP",
        predicted_delta_pct=0.80,
        calibrated_probability=0.70,
        matched_headlines_count=1,
        ticker="SAP.DE",
    )
    assert active_rec is not None and active_rec.version == "1.1.0"
    assert gated_eval.signal == ActionSignal.HOLD

    pipe.close()


@pytest.mark.asyncio
async def test_reconcile_and_evolve_skips_evolution_when_forecast_confirmed(tmp_path: Path) -> None:
    """
    EN: Verifies reconcile_and_evolve() records a positive outcome without synthesizing a new skill
        when yesterday's BUY forecast matches today's +2.0% price move.
    DE: Prüft, dass reconcile_and_evolve() ein positives Ergebnis ohne unnötige Skill-Synthese
        protokolliert, wenn die gestrige BUY-Prognose durch +2,0 % Kursanstieg bestätigt wurde.
    """
    pipe = _create_offline_pipeline(tmp_path, "reconcile_confirmed")
    yesterday = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    today = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)

    await pipe.ingest_quote(
        QuoteTick(
            ticker="SIE.DE",
            price=180.0,
            source_id="feed_test",
            raw_uri="https://example.local/quotes/SIE.DE?d=1",
            valid_time=yesterday,
            transaction_time=yesterday,
        )
    )
    for idx, title in enumerate(
        [
            "Siemens wins major industrial automation contract",
            "Siemens raises full-year digital industries margin outlook",
            "Siemens expands smart grid software orders in Europe",
        ],
        start=1,
    ):
        await pipe.ingest_news(
            NewsEvent(
                headline=title,
                source_id="rss_test",
                raw_uri=f"https://example.local/news/sie-{idx}",
                sentiment_score=0.80,
                matched_ticker="SIE.DE",
                valid_time=yesterday,
                transaction_time=yesterday,
            )
        )
    await pipe.generate_hypotheses(horizon_seconds=86400, reference_time=yesterday)

    await pipe.ingest_quote(
        QuoteTick(
            ticker="SIE.DE",
            price=183.6,
            source_id="feed_test",
            raw_uri="https://example.local/quotes/SIE.DE?d=2",
            valid_time=today,
            transaction_time=today,
        )
    )

    res = pipe.reconcile_and_evolve(reference_time=today, next_skill_version="1.1.0")
    assert res["reconciled_count"] == 1
    assert res["mismatch_count"] == 0
    assert res["evolution"] is None

    rows = pipe.journal.list_decisions_with_outcomes()
    assert len(rows) == 1
    assert int(rows[0]["direction_correct"]) == 1
    assert rows[0]["actual_delta_pct"] == pytest.approx(2.0)
    assert rows[0]["action_signal"] == "BUY"
    assert rows[0]["signal_return_pct"] == pytest.approx(2.0)

    pipe.close()
