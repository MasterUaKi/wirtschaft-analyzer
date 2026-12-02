# File: tests/test_run_daily_versioning.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Compact pytest suite verifying auto-incrementing skill versions in run_daily.py and tightened strategy config.
# DE: Kompakte Pytest-Suite für automatische Skill-Versionierung in run_daily.py und geschärfte Strategie-Schwellen.

from __future__ import annotations

import json
from pathlib import Path
import pytest

from scripts.run_daily import _resolve_next_skill_version
from wirtschaft_analyzer.pipeline import MarketForecastPipeline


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


def test_strategy_config_loads_tightened_thresholds() -> None:
    """
    EN: Verifies config/strategy_and_retrospective.json has the tightened v0.3.6 signal_policy thresholds.
    DE: Prüft, dass config/strategy_and_retrospective.json die geschärften v0.3.6-Schwellenwerte enthält.
    """
    cfg_path = Path("config/strategy_and_retrospective.json")
    if not cfg_path.exists():
        pytest.skip("config/strategy_and_retrospective.json not found in working directory")

    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    policy = raw["signal_policy"]
    assert policy["min_calibrated_probability"] == pytest.approx(0.62)
    assert policy["min_buy_delta_pct"] == pytest.approx(0.80)
    assert policy["max_sell_delta_pct"] == pytest.approx(-0.80)
    assert int(policy["min_matched_headlines"]) == 25
