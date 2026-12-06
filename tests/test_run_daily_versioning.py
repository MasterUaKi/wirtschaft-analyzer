# File: tests/test_run_daily_versioning.py
# Version: 0.3.17 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Pytest suite for run_daily auto-incrementing skill versions, LLM config, and single-line progress UI.
# DE: Pytest-Suite für automatische Skill-Versionierung, LLM-Config und einzeilige Fortschrittsanzeige.

from __future__ import annotations

import io
import json
import time
from pathlib import Path
import pytest

from scripts.run_daily import _resolve_next_skill_version
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.progress_ui import StageProgressTracker


def test_resolve_next_skill_version_auto_increments_and_respects_override(tmp_path: Path) -> None:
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
    assert 0.50 <= float(policy["min_calibrated_probability"]) <= 0.75
    assert float(policy["min_buy_delta_pct"]) > 0.0
    assert float(policy["max_sell_delta_pct"]) == pytest.approx(-float(policy["min_buy_delta_pct"]))
    assert int(policy["min_matched_headlines"]) >= 1


def test_stage_progress_tracker_single_line_in_place_and_eta(tmp_path: Path) -> None:
    """
    EN: Verifies StageProgressTracker emits pure EN/DE single-line updates (no Cyrillic, no ANSI escapes),
        in-place worker summary, sub-stage ETA, and persists stage timings.
    DE: Prüft, dass StageProgressTracker einzeilige EN/DE-Updates (ohne Kyrillisch, ohne ANSI-Escapes),
        Worker-Zusammenfassung, Sub-Stage-ETA und Laufzeitpersistenz ausgibt.
    """
    buf = io.StringIO()
    timings_file = tmp_path / "stage_timings.json"
    tracker = StageProgressTracker(
        stage_keys=["collect", "grid_sweep"],
        timings_path=timings_file,
        stream=buf,
        heartbeat_interval=0.2,
        max_width=120,
    )

    frac = [0.25]
    tracker.start_stage("collect", "Data Collection")
    tracker.complete_stage("10 tickers")
    tracker.start_stage(
        "grid_sweep",
        "Grid Sweep (12 ideas, 12W)",
        status_fn=lambda: "Done:2/12 | Act:10/12 Day~150/252 (W01:60%..W12:55%)",
        progress_fraction_fn=lambda: frac[0],
    )
    time.sleep(0.45)
    frac[0] = 0.75
    tracker.complete_stage("12 ideas")
    tracker.finish_all()

    output = buf.getvalue()
    assert "[1/2]" in output
    assert "[2/2]" in output
    assert "Elapsed:" in output
    assert "ETA ~" in output
    assert "W01:60%..W12:55%" in output
    assert "\x1b" not in output
    assert not any("\u0400" <= ch <= "\u04ff" for ch in output)
    assert len(tracker._clamp_line("X" * 160)) == 120
    assert timings_file.exists()
