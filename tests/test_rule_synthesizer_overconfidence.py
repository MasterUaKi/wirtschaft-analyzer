# File: tests/test_rule_synthesizer_overconfidence.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Pytest suite verifying RuleSynthesizer raises embedded `min_prob` in System 1 skill code on overconfidence.
# DE: Pytest-Suite zur Prüfung, dass RuleSynthesizer bei Überkonfidenz `min_prob` im System-1-Skill-Code erhöht.

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest

from pycognition.skill_evolution import MismatchObservation
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.rule_synthesizer import RuleSynthesizer, extract_min_prob_from_skill_code
from wirtschaft_analyzer.strategy_signals import load_strategy_config


def test_rule_synthesizer_raises_embedded_min_prob_and_blocks_overconfident_signals() -> None:
    """
    EN: Verifies RuleSynthesizer detects overconfident mismatches, raises `min_prob` in generated
        `run_system1(ctx)` code, and forces HOLD when calibrated_probability falls below the new threshold.
    DE: Prüft, dass RuleSynthesizer Überkonfidenz-Abweichungen erkennt, `min_prob` im generierten
        `run_system1(ctx)`-Code anhebt und HOLD ausgibt, wenn die Wahrscheinlichkeit darunter liegt.
    """
    cfg = load_strategy_config("config/strategy_and_retrospective.json")
    synth = RuleSynthesizer(base_config=cfg)

    obs = [
        MismatchObservation(
            record_id="m1",
            subject_id="NVDA.US",
            predicted_direction="DOWN",
            actual_direction="UP",
            action_signal="SELL",
            predicted_delta_pct=-1.2,
            actual_delta_pct=1.8,
            calibrated_probability=0.62,
            matched_headlines_count=90,
        ),
        MismatchObservation(
            record_id="m2",
            subject_id="MSFT.US",
            predicted_direction="UP",
            actual_direction="DOWN",
            action_signal="BUY",
            predicted_delta_pct=0.8,
            actual_delta_pct=-2.1,
            calibrated_probability=0.62,
            matched_headlines_count=95,
        ),
    ]

    spec = synth.synthesize_skill_from_mismatches(
        obs,
        current_min_prob=0.62,
        current_min_headlines=25,
        rule_version="1.3.0",
    )
    assert spec is not None
    assert spec.min_calibrated_probability == pytest.approx(0.65)
    assert extract_min_prob_from_skill_code(spec.skill_source_code) == pytest.approx(0.65)

    ns: dict = {}
    exec(spec.skill_source_code, {}, ns)
    run_fn = ns["run_system1"]

    blocked = run_fn(
        {
            "default_signal": "BUY",
            "calibrated_probability": 0.64,
            "matched_headlines_count": 95,
        }
    )
    assert blocked["signal"] == "HOLD"
    assert blocked["reason"] == "system1_skill_overconfidence_prob_guard"

    allowed = run_fn(
        {
            "default_signal": "BUY",
            "calibrated_probability": 0.66,
            "matched_headlines_count": 95,
        }
    )
    assert allowed["signal"] == "BUY"
    assert allowed["reason"] == "system1_skill_confirmed"


def test_reconcile_and_evolve_updates_skill_code_min_prob_on_overconfidence(tmp_path: Path) -> None:
    """
    EN: End-to-end check that reconcile_and_evolve embeds a higher `min_prob` into the newly
        activated System 1 skill version when high-probability decisions miss.
    DE: End-to-End-Prüfung, dass reconcile_and_evolve bei fehlgeschlagenen Hochwahrscheinlichkeits-Prognosen
        ein höheres `min_prob` in die neu aktivierte System-1-Skill-Version einbettet.
    """
    wl_path = tmp_path / "wl.json"
    wl_path.write_text(json.dumps({"instruments": [], "default_horizon_seconds": 86400}), encoding="utf-8")

    pipe = MarketForecastPipeline.from_config_file(
        config_path=wl_path,
        data_dir=tmp_path / "pipe_oc",
        enable_semantic_predictor=False,
        enable_calibration=False,
        enable_self_healing=False,
        strategy_config_path="config/strategy_and_retrospective.json",
    )

    t0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    pipe.journal.record_decision(
        hypothesis_id="hyp_oc_1",
        ticker="NVDA.US",
        canonical_id="ent_nvda",
        horizon_seconds=86400,
        decision_mode="system1_symbolic",
        model_or_rule_id="sentiment_momentum_rule",
        baseline_price=140.0,
        predicted_direction="DOWN",
        predicted_delta_pct=-1.2,
        raw_probability=0.63,
        calibrated_probability=0.63,
        action_signal="SELL",
        signal_reason="confirmed",
        matched_headlines_count=85,
        decided_at=t0,
    )

    for obj in vars(pipe).values():
        if hasattr(obj, "latest_price_by_ticker") and isinstance(obj.latest_price_by_ticker, dict):
            obj.latest_price_by_ticker["NVDA.US"] = 143.5

    res = pipe.reconcile_and_evolve(reference_time=t0 + timedelta(hours=24), next_skill_version="1.3.0")
    assert res["mismatch_count"] == 1
    assert res["evolution"]["activated"] is True

    active = pipe.skill_registry.get_active("sys1_market_signal_skill")
    assert active is not None
    assert active.version == "1.3.0"
    src = getattr(active, "source_code", None) or getattr(active, "code", "")
    embedded = extract_min_prob_from_skill_code(src)
    assert embedded is not None and embedded >= 0.64
    pipe.close()
