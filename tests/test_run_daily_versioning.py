# File: tests/test_run_daily_versioning.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: [https://github.com/MasterUaKi/wirtschaft-analyzer](https://github.com/MasterUaKi/wirtschaft-analyzer)
# EN: Pytest suite for run_daily auto-incrementing skill versions, LLM strategy config, and StageProgressTracker.
# DE: Pytest-Suite für automatische Skill-Versionierung in run_daily, Strategie-Config und StageProgressTracker.

from __future__ import annotations

import io
import json
from pathlib import Path
import pytest

from scripts.run_daily import _resolve_next_skill_version
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.progress_ui import StageProgressTracker


def test_resolve_next_skill_version_auto_increments_and_respects_override(tmp_path: Path) -> None:
    """
    EN: Verifies _resolve_next_skill_version returns 1.1.0 when empty, increments to 1.2.0
        after 1.1.0 is registered, and honors explicit CLI overrides.
    DE: Prüft, dass _resolve_next_skill_version bei leerer Registry 1.1.0 liefert, nach 1.1.0
        auf 1.2.0 hochzählt und explizite CLI-Vorgaben respektiert.
    """
    wl_path = tmp_path / "wl.json"
    wl_path.write_text(json.dumps({"instruments": [], "default_horizon_seconds": 86400}), encoding="utf-8")

    pipe = MarketForecastPipeline.from_config_file(
        config_path=wl_path,
        data_dir=tmp_path / "pipe_ver",
        enable_semantic_predictor=False,
        enable_calibration=False,
        enable_self_healing=False,
    )

    assert _resolve_next_skill_version(pipe, "") == "1.1.0"
    assert _resolve_next_skill_version(pipe, "2.5.0") == "2.5.0"

    skill_code = "def run_system1(ctx):\n    return ctx.get('default_signal', 'HOLD')\n"
    pipe.register_system1_skill(version="1.1.0", source_code=skill_code, activate_immediately=True)

    assert _resolve_next_skill_version(pipe, "") == "1.2.0"
    pipe.close()


def test_strategy_config_loads_deepseek_reasoner_and_llm_tuning_baseline() -> None:
    """
    EN: Verifies config/strategy_and_retrospective.json defines deepseek-reasoner, enables LLM
        threshold tuning, and sets the 0.60 baseline threshold that the LLM tunes into 0.62-0.65.
    DE: Prüft, dass config/strategy_and_retrospective.json deepseek-reasoner definiert, LLM-Tuning
        aktiviert und die Basisschwelle 0.60 für die LLM-Anpassung auf 0.62-0.65 setzt.
    """
    cfg_path = Path("config/strategy_and_retrospective.json")
    if not cfg_path.exists():
        pytest.skip("config/strategy_and_retrospective.json not found in working directory")

    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    fc = raw["forecasting"]
    policy = raw["signal_policy"]
    pricing = raw["token_pricing"]["current_model"]

    assert fc["semantic_model"] == "deepseek-reasoner"
    assert fc["enable_llm_threshold_tuning"] is True
    assert pricing["model_name"] == "deepseek-reasoner"
    assert policy["min_calibrated_probability"] == pytest.approx(0.60)
    assert policy["min_buy_delta_pct"] == pytest.approx(0.80)
    assert policy["max_sell_delta_pct"] == pytest.approx(-0.80)
    assert int(policy["min_matched_headlines"]) == 25


def test_stage_progress_tracker_emits_elapsed_eta_and_clamps_line_width(tmp_path: Path) -> None:
    """
    EN: Verifies StageProgressTracker renders step counters, elapsed time, ETA, clamps line width,
        and persists stage timings.
    DE: Prüft, dass StageProgressTracker Schrittzähler, verstrichene Zeit, ETA ausgibt, Zeilenbreite
        begrenzt und Laufzeiten speichert.
    """
    buf = io.StringIO()
    timings_file = tmp_path / "stage_timings.json"
    tracker = StageProgressTracker(
        stage_keys=["collect", "hypotheses"],
        timings_path=timings_file,
        stream=buf,
        heartbeat_interval=5.0,
        max_width=80,
    )

    tracker.start_stage("collect", "Сбор данных")
    tracker.complete_stage("10 акций")
    tracker.start_stage("hypotheses", "Генерация гипотез", status_fn=lambda: "LLM: 2")
    tracker.complete_stage("9 гипотез")
    tracker.finish_all()

    output = buf.getvalue()
    assert "[1/2]" in output
    assert "[2/2]" in output
    assert "прошло:" in output
    assert "осталось:" in output
    assert "LLM: 2" in output
    assert len(tracker._clamp_line("X" * 150)) == 80
    assert timings_file.exists()
