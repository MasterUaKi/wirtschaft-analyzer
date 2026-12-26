# File: tests/test_strategy_and_retrospective.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Pytest suite for StrategySignalEngine, DecisionJournalStore, MonthlyRetrospectiveAnalyzer,
#     System2RuleSynthesizer, and MarketForecastPipeline.synthesize_system1_rule()
#     (uses relative UTC timestamps so 30-day synthesis checks remain date-independent).
# DE: Pytest-Suite fuer StrategySignalEngine, DecisionJournalStore, MonthlyRetrospectiveAnalyzer,
#     System2RuleSynthesizer und MarketForecastPipeline.synthesize_system1_rule()
#     (verwendet relative UTC-Zeitstempel fuer datumsunabhaengige 30-Tage-Synthesetests).

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest

from wirtschaft_analyzer.journal import DecisionJournalStore
from wirtschaft_analyzer.models import InstrumentConfig
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.retrospective import MonthlyRetrospectiveAnalyzer
from wirtschaft_analyzer.rule_synthesizer import System2RuleSynthesizer
from wirtschaft_analyzer.strategy_signals import (
    ActionSignal,
    SignalPolicyConfig,
    StrategyConfig,
    StrategySignalEngine,
    load_strategy_config,
)


def _make_config(tmp_path: Path) -> Path:
    cfg_path = tmp_path / "strategy_and_retrospective.json"
    payload = {
        "version": "0.3.2",
        "release_date": "2026-12-01",
        "author": "Oleh Riabtsev (MasterUaKi)",
        "forecasting": {
            "default_horizon_seconds": 3600,
            "enable_semantic_predictor": False,
            "min_matched_headlines_for_directional": 3,
        },
        "calibration": {
            "enabled": True,
            "min_samples": 3,
            "learning_rate": 0.35,
            "up_direction_shrinkage_factor": 1.0,
            "down_direction_shrinkage_factor": 1.0,
        },
        "signal_policy": {
            "min_calibrated_probability": 0.60,
            "min_buy_delta_pct": 0.50,
            "max_sell_delta_pct": -0.50,
            "min_matched_headlines": 3,
            "allow_fallback_assisted_signals": False,
            "hold_on_stale_data": True,
            "hold_on_low_headline_count": True,
        },
        "retrospective": {
            "default_days": 30,
            "write_json_report": True,
            "write_markdown_report": True,
            "reports_subdir": "retrospectives",
            "min_verified_for_tuning": 5,
            "target_direction_accuracy": 0.60,
            "max_up_down_accuracy_gap": 0.10,
            "max_brier_degradation_lift": 0.01,
        },
    }
    cfg_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return cfg_path


def test_strategy_signal_engine_buy_sell_hold(tmp_path: Path) -> None:
    """
    EN: Verifies BUY, SELL, and HOLD classification across probability, delta, headline, and fallback guards.
    DE: Prueft BUY-, SELL- und HOLD-Klassifikation anhand Wahrscheinlichkeit, Delta, Schlagzeilen und Fallback.
    """
    cfg_path = _make_config(tmp_path)
    cfg = load_strategy_config(cfg_path)
    assert isinstance(cfg, StrategyConfig)
    assert isinstance(cfg.signal_policy, SignalPolicyConfig)

    engine = StrategySignalEngine(config=cfg)

    buy_eval = engine.evaluate(
        direction="UP",
        predicted_delta_pct=0.85,
        calibrated_probability=0.65,
        matched_headlines_count=6,
        used_fallback=False,
        stale_data=False,
        ticker="SAP.DE",
    )
    assert buy_eval.signal == ActionSignal.BUY

    sell_eval = engine.evaluate(
        direction="DOWN",
        predicted_delta_pct=-0.75,
        calibrated_probability=0.62,
        matched_headlines_count=5,
        used_fallback=False,
        stale_data=False,
        ticker="NVDA.US",
    )
    assert sell_eval.signal == ActionSignal.SELL

    # Low headline count forces HOLD.
    hold_headlines = engine.evaluate(
        direction="UP",
        predicted_delta_pct=1.20,
        calibrated_probability=0.75,
        matched_headlines_count=1,
        ticker="SIE.DE",
    )
    assert hold_headlines.signal == ActionSignal.HOLD

    # Fallback-assisted signal is blocked when allow_fallback_assisted_signals=False.
    hold_fallback = engine.evaluate(
        direction="UP",
        predicted_delta_pct=1.20,
        calibrated_probability=0.75,
        matched_headlines_count=8,
        used_fallback=True,
        ticker="SAP.DE",
    )
    assert hold_fallback.signal == ActionSignal.HOLD

    # Stale data forces HOLD.
    hold_stale = engine.evaluate(
        direction="DOWN",
        predicted_delta_pct=-1.50,
        calibrated_probability=0.80,
        matched_headlines_count=10,
        stale_data=True,
        ticker="SAP.DE",
    )
    assert hold_stale.signal == ActionSignal.HOLD


def test_journal_and_monthly_retrospective_metrics(tmp_path: Path) -> None:
    """
    EN: Verifies decision recording, outcome verification, conditional signal return, and retrospective report files.
    DE: Prueft Entscheidungsprotokollierung, Verifikation, bedingte Signalrendite und Retrospektivberichte.
    """
    journal = DecisionJournalStore(tmp_path / "decision_journal.db")
    base_time = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)

    # 1) BUY decision that gains +2.0% -> correct, signal_return_pct = +2.0
    journal.record_decision(
        hypothesis_id="hyp_buy_ok",
        ticker="SAP.DE",
        canonical_id="ent_sap",
        horizon_seconds=3600,
        decision_mode="system2_semantic",
        model_or_rule_id="deepseek-chat",
        baseline_price=100.0,
        predicted_direction="UP",
        predicted_delta_pct=1.0,
        raw_probability=0.70,
        calibrated_probability=0.75,
        action_signal="BUY",
        signal_reason="bullish momentum",
        matched_headlines_count=8,
        avg_sentiment_score=0.6,
        decided_at=base_time,
    )
    journal.record_outcome(
        hypothesis_id="hyp_buy_ok",
        actual_price=102.0,
        actual_direction="UP",
        actual_delta_pct=2.0,
        direction_correct=True,
        brier_score=(0.75 - 1.0) ** 2,
        absolute_error=1.0,
        root_cause="NONE",
        healing_action="NO_ACTION",
        verified_at=base_time + timedelta(hours=1),
    )

    # 2) SELL decision where price rises +1.5% -> wrong direction, signal_return_pct = -1.5
    journal.record_decision(
        hypothesis_id="hyp_sell_miss",
        ticker="NVDA.US",
        canonical_id="ent_nvda",
        horizon_seconds=3600,
        decision_mode="system1_symbolic",
        model_or_rule_id="sentiment_momentum_rule",
        baseline_price=200.0,
        predicted_direction="DOWN",
        predicted_delta_pct=-1.0,
        raw_probability=0.65,
        calibrated_probability=0.65,
        action_signal="SELL",
        signal_reason="bearish rule",
        matched_headlines_count=4,
        avg_sentiment_score=-0.4,
        decided_at=base_time + timedelta(days=1),
    )
    journal.record_outcome(
        hypothesis_id="hyp_sell_miss",
        actual_price=203.0,
        actual_direction="UP",
        actual_delta_pct=1.5,
        direction_correct=False,
        brier_score=(0.65 - 0.0) ** 2,
        absolute_error=5.0,
        root_cause="DIRECTION_MISMATCH",
        healing_action="REFINE_SYMBOLIC_RULES",
        verified_at=base_time + timedelta(days=1, hours=1),
    )

    # 3) Pending decision without outcome yet.
    journal.record_decision(
        hypothesis_id="hyp_pending",
        ticker="SIE.DE",
        canonical_id="ent_sie",
        horizon_seconds=3600,
        decision_mode="system1_symbolic",
        model_or_rule_id="sentiment_momentum_rule",
        baseline_price=150.0,
        predicted_direction="FLAT",
        predicted_delta_pct=0.0,
        raw_probability=0.50,
        calibrated_probability=0.50,
        action_signal="HOLD",
        signal_reason="neutral",
        matched_headlines_count=2,
        decided_at=base_time + timedelta(days=2),
    )

    analyzer = MonthlyRetrospectiveAnalyzer(journal=journal, reports_dir=tmp_path / "retrospectives")
    report = analyzer.analyze_period(
        days=30,
        end_time=datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc),
        write_files=True,
    )

    assert report.total_decisions == 3
    assert report.verified_decisions == 2
    assert report.pending_decisions == 1
    assert report.overall_direction_accuracy == 0.5
    assert report.overall_mean_signal_return_pct == pytest.approx(0.25)

    buy_slice = next(s for s in report.by_action_signal if s.slice_key == "BUY")
    sell_slice = next(s for s in report.by_action_signal if s.slice_key == "SELL")
    assert buy_slice.mean_signal_return_pct == pytest.approx(2.0)
    assert sell_slice.mean_signal_return_pct == pytest.approx(-1.5)

    md_text = analyzer.render_markdown(report)
    assert "## By Action Signal (BUY / SELL / HOLD)" in md_text

    saved_files = list((tmp_path / "retrospectives").glob("retro_*"))
    assert len(saved_files) == 2
    journal.close()


def test_synthesizer_and_pipeline_synthesize_system1_rule(tmp_path: Path) -> None:
    """
    EN: Verifies System2RuleSynthesizer tightening on poor accuracy/negative BUY return and
        MarketForecastPipeline.synthesize_system1_rule() config persistence and live update.
    DE: Prueft System2RuleSynthesizer bei schwacher Trefferquote/negativer BUY-Rendite sowie
        Persistenz und Live-Aktualisierung ueber MarketForecastPipeline.synthesize_system1_rule().
    """
    cfg_path = _make_config(tmp_path)
    journal = DecisionJournalStore(tmp_path / "data" / "decision_journal.db")
    # EN: Anchor timestamps relative to current UTC so all 6 records stay inside days=30.
    # DE: Zeitstempel relativ zu aktuellem UTC verankern, damit alle 6 Eintraege in days=30 bleiben.
    now_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    base_time = now_utc - timedelta(days=10)

    # Create 6 verified decisions on distinct UTC days with poor accuracy (1/6 = 16.7%)
    # and negative BUY signal return.
    for idx in range(6):
        hyp_id = f"hyp_case_{idx}"
        sig = "BUY" if idx < 4 else "SELL"
        pred_dir = "UP" if sig == "BUY" else "DOWN"
        actual_dir = "DOWN" if sig == "BUY" else "UP"
        actual_delta = -1.2 if sig == "BUY" else 1.1
        is_ok = idx == 5  # Only the last SELL is correct.

        journal.record_decision(
            hypothesis_id=hyp_id,
            ticker="SAP.DE",
            canonical_id="ent_sap",
            horizon_seconds=3600,
            decision_mode="system1_symbolic",
            model_or_rule_id="sentiment_momentum_rule",
            baseline_price=100.0,
            predicted_direction=pred_dir,
            predicted_delta_pct=0.8 if pred_dir == "UP" else -0.8,
            raw_probability=0.70,
            calibrated_probability=0.72,
            action_signal=sig,
            matched_headlines_count=5,
            decided_at=base_time + timedelta(days=idx),
        )
        journal.record_outcome(
            hypothesis_id=hyp_id,
            actual_price=100.0 * (1.0 + actual_delta / 100.0),
            actual_direction=actual_dir,
            actual_delta_pct=actual_delta,
            direction_correct=is_ok,
            brier_score=(0.72 - (1.0 if is_ok else 0.0)) ** 2,
            absolute_error=1.5,
            root_cause="DIRECTION_MISMATCH" if not is_ok else "NONE",
            healing_action="REFINE_SYMBOLIC_RULES" if not is_ok else "NO_ACTION",
            verified_at=base_time + timedelta(days=idx, hours=1),
        )
    journal.close()

    # Reuse the same data_dir for MarketForecastPipeline so its journal already holds the 6 outcomes.
    pipe_data_dir = tmp_path / "data"
    pipe = MarketForecastPipeline.from_config_file(
        config_path=tmp_path / "empty_watchlist.json"
        if (tmp_path / "empty_watchlist.json").exists()
        else _write_empty_watchlist(tmp_path),
        data_dir=pipe_data_dir,
        enable_semantic_predictor=False,
        enable_calibration=True,
        enable_self_healing=False,
        strategy_config_path=cfg_path,
    )

    persisted_cfg_path = tmp_path / "strategy_synthesized.json"
    result = pipe.synthesize_system1_rule(
        days=30,
        rule_version="1.2.0",
        write_artifact=True,
        persist_config_path=persisted_cfg_path,
        apply_to_pipeline=True,
    )

    assert result.rule_spec.version == "1.2.0"
    assert result.rule_spec.min_calibrated_probability > 0.60
    assert result.rule_spec.min_buy_delta_pct > 0.50
    assert pipe.signal_engine.config.signal_policy.min_calibrated_probability == result.rule_spec.min_calibrated_probability
    assert persisted_cfg_path.exists()

    written = json.loads(persisted_cfg_path.read_text(encoding="utf-8"))
    assert written["active_system1_rule"]["version"] == "1.2.0"
    assert result.artifact_path is not None and Path(result.artifact_path).exists()

    # Also verify standalone System2RuleSynthesizer instantiation.
    standalone_synth = System2RuleSynthesizer(base_config=load_strategy_config(cfg_path))
    assert standalone_synth.base_config.version == "0.3.2"

    pipe.close()


def _write_empty_watchlist(tmp_path: Path) -> Path:
    wl = tmp_path / "watchlist.json"
    wl.write_text(json.dumps({"instruments": [], "default_horizon_seconds": 3600}), encoding="utf-8")
    return wl
