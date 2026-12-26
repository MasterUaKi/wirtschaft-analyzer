# File: tests/test_strategy_idea_lab.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Offline pytest suite verifying news_count propagation (with isolated +/-0.20% strategy config),
#     summarize_journal_slice action_signal/hit_rate, and IdeaLab pause/resume/CLI workflows.
# DE: Offline-Pytest-Suite fuer news_count-Uebergabe (mit isolierter +/-0.20%-Konfig),
#     summarize_journal_slice action_signal/hit_rate sowie IdeaLab Pause/Resume/CLI.

from __future__ import annotations

import argparse
import json
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import pytest

from pycognition.skill_evolution import SkillEvolutionEngine
from pycognition.skill_versioning import VersionedSkillRegistry
from pycognition.temporal.graph import TemporalEventGraph
from pycognition.verification import CalibrationReport
from scripts.run_idea_lab import _run_idea_lab_cli
from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.backtest_helpers import summarize_journal_slice
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsItem, make_headline_hash
from wirtschaft_analyzer.historical_prices import HistoricalPriceBar, HistoricalPriceCache
from wirtschaft_analyzer.journal import DecisionJournalStore
from wirtschaft_analyzer.reconciliation_engine import SkillReconciliationManager
from wirtschaft_analyzer.strategy_idea_lab import (
    StrategyIdeaLab,
    build_candidate_grid,
    format_compact_worker_summary,
    load_execution_config,
    load_idea_lab_config,
    make_worker_slot_names,
)
from wirtschaft_analyzer.strategy_signals import StrategySignalEngine, load_strategy_config


def _make_isolated_strategy_config(tmp_path: Path) -> Path:
    """
    EN: Writes an isolated +/-0.20% strategy config so metadata propagation tests do not
        break when production signal_policy thresholds are tuned (e.g. +/-0.50%).
    DE: Erstellt eine isolierte +/-0.20%-Konfiguration, damit Metadaten-Tests nicht durch
        Anpassungen der Produktions-Schwellenwerte (z.B. +/-0.50%) fehlschlagen.
    """
    cfg_path = tmp_path / "strategy_isolated.json"
    payload = {
        "version": "0.6.2",
        "forecasting": {
            "default_horizon_seconds": 86400,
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
            "min_calibrated_probability": 0.52,
            "min_buy_delta_pct": 0.20,
            "max_sell_delta_pct": -0.20,
            "min_matched_headlines": 10,
            "allow_fallback_assisted_signals": False,
            "hold_on_stale_data": True,
            "hold_on_low_headline_count": True,
        },
    }
    cfg_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return cfg_path


def _seed_idea_lab_caches(cache_dir: Path) -> None:
    p_cache = HistoricalPriceCache(cache_dir / "prices.db")
    n_cache = HistoricalNewsCache(cache_dir / "news.db")

    base_day = datetime(2026, 11, 1, 12, 0, 0, tzinfo=timezone.utc)
    bars = []
    news = []
    price = 100.0
    for idx in range(8):
        dt = base_day + timedelta(days=idx)
        day_str = dt.date().isoformat()
        delta = 2.1 if idx % 2 == 0 else -1.6
        next_price = round(price * (1.0 + delta / 100.0), 4)
        bars.append(
            HistoricalPriceBar(
                ticker="SAP.DE",
                bar_date=day_str,
                open_price=price,
                high_price=max(price, next_price) + 0.4,
                low_price=min(price, next_price) - 0.4,
                close_price=next_price,
                volume=1_100_000.0,
                source="test_seed",
            )
        )
        price = next_price

        for k in range(28):
            title = (
                f"SAP beats cloud revenue growth forecast #{idx}-{k}"
                if idx % 2 == 0
                else f"SAP faces European enterprise spending slowdown warning #{idx}-{k}"
            )
            pub_iso = (dt - timedelta(hours=2, minutes=k)).isoformat()
            news.append(
                HistoricalNewsItem(
                    headline_hash=make_headline_hash("SAP.DE", title, day_str),
                    ticker="SAP.DE",
                    published_at=pub_iso,
                    title=title,
                    source_name="TestWire",
                    link=f"https://example.com/{idx}/{k}",
                    sentiment_score=0.72 if idx % 2 == 0 else -0.72,
                )
            )

    p_cache.upsert_bars(bars)
    n_cache.upsert_items(news)
    p_cache.close()
    n_cache.close()


def test_reconciler_extracts_news_count_and_avg_sentiment_from_symbolic_metadata(tmp_path: Path) -> None:
    graph = TemporalEventGraph(":memory:")
    journal = DecisionJournalStore(":memory:")
    reg = VersionedSkillRegistry(tmp_path / "skills")
    evo = SkillEvolutionEngine(registry=reg, default_skill_id="sys1_market_signal_skill")
    cfg = load_strategy_config(_make_isolated_strategy_config(tmp_path))
    mgr = SkillReconciliationManager(
        graph=graph,
        journal=journal,
        skill_registry=reg,
        skill_evolution=evo,
        signal_engine=StrategySignalEngine(config=cfg),
        canonical_to_ticker={"asset:MSFT.US": "MSFT.US"},
    )
    hyp = SimpleNamespace(
        hypothesis_id="hyp_test_news_cnt",
        target_canonical_id="asset:MSFT.US",
        baseline_value=555.8,
        direction="UP",
        predicted_delta_pct=0.42,
        probability=0.63,
        source="neuro_symbolic",
        metadata={"avg_sentiment": 0.3158, "news_count": 38, "track": "SYSTEM_1_SYMBOLIC"},
    )
    report = CalibrationReport(sample_count=0, brier_score=0.25, bias_offset=0.0)
    mgr.log_hypothesis_decision(
        hyp=hyp,  # type: ignore[arg-type]
        raw_prob=0.63,
        report=report,
        horizon_seconds=86400,
        decided_at=datetime(2026, 12, 4, 10, 0, 0, tzinfo=timezone.utc),
    )
    rows = journal.list_decisions_with_outcomes()
    assert len(rows) == 1
    assert rows[0]["matched_headlines_count"] == 38
    assert rows[0]["avg_sentiment_score"] == pytest.approx(0.3158)
    assert rows[0]["action_signal"] == "BUY"


def test_summarize_journal_slice_counts_action_signal_and_sqlite_bool() -> None:
    rows = [
        {
            "ticker": "MSFT.US",
            "verified_at": "2026-12-04T10:00:00+00:00",
            "action_signal": "BUY",
            "direction_correct": 1,
            "actual_delta_pct": 2.0,
            "brier_score": 0.16,
        },
        {
            "ticker": "NVDA.US",
            "verified_at": "2026-12-04T10:00:00+00:00",
            "action_signal": "SELL",
            "direction_correct": 1,
            "actual_delta_pct": -1.5,
            "brier_score": 0.20,
        },
        {
            "ticker": "SAP.DE",
            "verified_at": "2026-12-04T10:00:00+00:00",
            "action_signal": "HOLD",
            "direction_correct": 0,
            "actual_delta_pct": 0.5,
            "brier_score": 0.30,
        },
    ]
    summary = summarize_journal_slice(
        rows,
        daily_contribution_eur=17.0,
        max_position_weight=0.10,
        step_days=10,
    )
    assert summary["actionable_signals"] == 2
    assert summary["hit_rate_pct"] == pytest.approx(66.67)
    assert summary["roi_pct"] > 0.0
    assert summary["strategy_pnl_eur"] > 0.0


def test_load_execution_and_idea_lab_config() -> None:
    cfg_path = Path("config/strategy_and_retrospective.json")
    if cfg_path.exists():
        raw_json = json.loads(cfg_path.read_text(encoding="utf-8"))
        expected_workers = int(raw_json.get("execution", {}).get("worker_threads", 2))
        exec_cfg = load_execution_config(config_path=cfg_path)
        assert exec_cfg.worker_threads == expected_workers
        assert 1 <= exec_cfg.worker_threads <= 32
        assert exec_cfg.in_memory_workers is True
        assert exec_cfg.auto_resume is True

        lab_cfg = load_idea_lab_config(config_path=cfg_path)
        assert lab_cfg.min_calibrated_probability_grid == [0.52, 0.55, 0.58]
        assert lab_cfg.min_buy_delta_pct_grid == [0.20, 0.35, 0.50]
        assert lab_cfg.min_matched_headlines_grid == [3, 6, 10]
        grid = build_candidate_grid(lab_cfg)
        assert len(grid) == 27

    slots = make_worker_slot_names(1)
    assert slots == ["W1"]
    summary = format_compact_worker_summary(
        {"W1": {"state": "RUN", "idea": "idea_01", "frac": 0.5, "step": 129, "total": 258}},
        slots,
        done_count=2,
        total_count=27,
    )
    assert "Done:2/27" in summary
    assert "idea_01 (50% Day 129/258)" in summary


@pytest.mark.asyncio
async def test_backtest_engine_in_memory_snapshot_pause_and_resume(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    _seed_idea_lab_caches(cache_dir)

    wl_path = tmp_path / "watchlist.json"
    wl_path.write_text(
        json.dumps({"default_horizon_seconds": 86400, "instruments": [{"ticker": "SAP.DE", "canonical_name": "SAP SE"}]}),
        encoding="utf-8",
    )

    run_dir = tmp_path / "bt_pause_resume"
    ref_dt = datetime(2026, 11, 8, 18, 0, 0, tzinfo=timezone.utc)
    pause_ev = threading.Event()

    def _on_step(step_i: int, tot: int, phase: str, key: str) -> None:
        if step_i >= 4:
            pause_ev.set()

    cfg = BacktestConfig(
        watchlist_path=str(wl_path),
        strategy_config_path="config/strategy_and_retrospective.json",
        cache_dir=str(cache_dir),
        data_dir=str(run_dir),
        depth_spec="1mo",
        explicit_start_date="2026-11-01",
        explicit_end_date="2026-11-08",
        train_ratio=0.75,
        offline_symbolic=True,
        skip_fetch=True,
        in_memory=True,
        checkpoint_interval_days=2,
        resume_from_checkpoint=True,
    )
    paused_res = await BitemporalBacktestEngine(cfg, on_step_progress=_on_step, pause_event=pause_ev).run(reference_time=ref_dt)
    assert paused_res["status"] == "paused"
    assert paused_res["completed_steps"] == 4
    assert (run_dir / "replay_snapshot" / "replay_meta.json").exists()

    resumed_res = await BitemporalBacktestEngine(cfg).run(reference_time=ref_dt)
    assert resumed_res["status"] == "completed"
    assert resumed_res["split"]["total_steps"] == 8
    assert not (run_dir / "replay_snapshot").exists()


@pytest.mark.asyncio
async def test_strategy_idea_lab_locked_thresholds_zero_evolutions_and_resume(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    _seed_idea_lab_caches(cache_dir)

    wl_path = tmp_path / "watchlist.json"
    wl_path.write_text(
        json.dumps({"default_horizon_seconds": 86400, "instruments": [{"ticker": "SAP.DE", "canonical_name": "SAP SE"}]}),
        encoding="utf-8",
    )

    strat_path = tmp_path / "strategy.json"
    strat_path.write_text(
        json.dumps(
            {
                "execution": {
                    "worker_threads": 1,
                    "monitoring_threads": 1,
                    "use_process_pool": False,
                    "in_memory_workers": True,
                    "auto_resume": True,
                },
                "forecasting": {"default_horizon_seconds": 86400, "enable_semantic_predictor": True},
                "signal_policy": {
                    "min_calibrated_probability": 0.55,
                    "min_buy_delta_pct": 0.35,
                    "max_sell_delta_pct": -0.35,
                    "min_matched_headlines": 6,
                },
                "idea_lab": {
                    "min_calibrated_probability_grid": [0.52, 0.55],
                    "min_buy_delta_pct_grid": [0.20],
                    "min_matched_headlines_grid": [3, 6],
                    "lock_candidate_thresholds": True,
                },
            }
        ),
        encoding="utf-8",
    )

    ws = tmp_path / "lab_ws_resume"
    ref_dt = datetime(2026, 11, 8, 18, 0, 0, tzinfo=timezone.utc)

    lab_part1 = StrategyIdeaLab(
        watchlist_path=str(wl_path),
        strategy_config_path=str(strat_path),
        cache_dir=str(cache_dir),
        workspace_dir=str(ws),
        depth_spec="1mo",
        explicit_start_date="2026-11-01",
        explicit_end_date="2026-11-08",
        train_ratio=0.75,
        skip_fetch=True,
    )
    res1 = await lab_part1.run_grid_search(reference_time=ref_dt, max_candidates=2)
    assert res1["candidates_evaluated"] == 2
    assert all(item["evolutions_count"] == 0 for item in res1["all_results"])

    lab_part2 = StrategyIdeaLab(
        watchlist_path=str(wl_path),
        strategy_config_path=str(strat_path),
        cache_dir=str(cache_dir),
        workspace_dir=str(ws),
        depth_spec="1mo",
        explicit_start_date="2026-11-01",
        explicit_end_date="2026-11-08",
        train_ratio=0.75,
        skip_fetch=True,
    )
    res2 = await lab_part2.run_grid_search(reference_time=ref_dt, max_candidates=4)
    assert res2["status"] == "completed"
    assert res2["candidates_evaluated"] == 4
    assert res2["total_tokens_spent"] == 0
    assert all(item["evolutions_count"] == 0 for item in res2["all_results"])
    assert list((ws / "candidates").rglob("*.db")) == []


@pytest.mark.asyncio
async def test_run_idea_lab_cli_writes_markdown_and_json_leaderboard(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    _seed_idea_lab_caches(cache_dir)

    wl_path = tmp_path / "watchlist.json"
    wl_path.write_text(
        json.dumps({"default_horizon_seconds": 86400, "instruments": [{"ticker": "SAP.DE", "canonical_name": "SAP SE"}]}),
        encoding="utf-8",
    )

    args = argparse.Namespace(
        watchlist=str(wl_path),
        strategy_config="config/strategy_and_retrospective.json",
        cache_dir=str(cache_dir),
        data_dir=str(tmp_path / "cli_lab"),
        depth="1mo",
        start_date="2026-11-01",
        end_date="2026-11-05",
        train_ratio=0.60,
        workers=1,
        daily_eur=17.0,
        position_weight=0.10,
        horizon_seconds=86400,
        max_candidates=2,
        fetch_first=False,
        fresh=True,
        apply_best_to_config=False,
    )

    res = await _run_idea_lab_cli(args)
    assert res["status"] == "completed"
    assert res["total_tokens_spent"] == 0
    assert res["candidates_evaluated"] == 2
    assert Path(res["saved_files"]["markdown"]).exists()
    assert Path(res["saved_files"]["json"]).exists()
