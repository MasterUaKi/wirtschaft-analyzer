# File: tests/test_strategy_idea_lab.py
# Version: 0.3.16 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Offline pytest suite verifying parallel StrategyIdeaLab execution config, grid ranking, and CLI reports.
# DE: Offline-Pytest-Suite für parallele StrategyIdeaLab-Ausführungskonfiguration, Grid-Ranking und CLI-Berichte.

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest

from scripts.run_idea_lab import _run_idea_lab_cli
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsItem, make_headline_hash
from wirtschaft_analyzer.historical_prices import HistoricalPriceBar, HistoricalPriceCache
from wirtschaft_analyzer.strategy_idea_lab import (
    StrategyIdeaLab,
    build_candidate_grid,
    load_execution_config,
    load_idea_lab_config,
    make_worker_slot_names,
)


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


def test_load_execution_and_idea_lab_config() -> None:
    """
    EN: Verifies `execution` worker settings (matching JSON config) and `idea_lab` grid load properly.
    DE: Prüft, dass `execution`-Worker-Einstellungen und `idea_lab`-Suchraster korrekt geladen werden.
    """
    cfg_path = Path("config/strategy_and_retrospective.json")
    if cfg_path.exists():
        raw_json = json.loads(cfg_path.read_text(encoding="utf-8"))
        expected_workers = int(raw_json.get("execution", {}).get("worker_threads", 5))
        exec_cfg = load_execution_config(config_path=cfg_path)
        assert exec_cfg.worker_threads == expected_workers
        assert 1 <= exec_cfg.worker_threads <= 32
        assert exec_cfg.monitoring_threads == 1
        assert exec_cfg.use_process_pool is True

        lab_cfg = load_idea_lab_config(config_path=cfg_path)
        grid = build_candidate_grid(lab_cfg)
        assert len(grid) == (
            len(lab_cfg.min_calibrated_probability_grid)
            * len(lab_cfg.min_buy_delta_pct_grid)
            * len(lab_cfg.min_matched_headlines_grid)
        )

    assert make_worker_slot_names(12) == [f"W{i:02d}" for i in range(1, 13)]
    overridden = load_execution_config(raw_config={"execution": {"worker_threads": 12}}, worker_override=4)
    assert overridden.worker_threads == 4


@pytest.mark.asyncio
async def test_parallel_strategy_idea_lab_ranks_candidates_with_zero_tokens(tmp_path: Path) -> None:
    """
    EN: Runs a 4-candidate grid sweep across parallel CPU workers on seeded historical cache
        and confirms 0 LLM tokens, ranked leaderboard ordering, and best_strategy_policy.json export.
    DE: Führt eine 4-Kandidaten-Rastersuche parallel über CPU-Worker aus und prüft 0 LLM-Token,
        Out-of-Sample-Ranking und den Export von best_strategy_policy.json.
    """
    cache_dir = tmp_path / "cache"
    _seed_idea_lab_caches(cache_dir)

    wl_path = tmp_path / "watchlist.json"
    wl_path.write_text(
        json.dumps(
            {
                "default_horizon_seconds": 86400,
                "instruments": [{"ticker": "SAP.DE", "canonical_name": "SAP SE"}],
            }
        ),
        encoding="utf-8",
    )

    strat_path = tmp_path / "strategy.json"
    strat_path.write_text(
        json.dumps(
            {
                "execution": {"worker_threads": 2, "monitoring_threads": 1, "use_process_pool": True},
                "forecasting": {"default_horizon_seconds": 86400, "enable_semantic_predictor": True},
                "signal_policy": {
                    "min_calibrated_probability": 0.60,
                    "min_buy_delta_pct": 0.80,
                    "max_sell_delta_pct": -0.80,
                    "min_matched_headlines": 20,
                },
                "idea_lab": {
                    "min_calibrated_probability_grid": [0.60, 0.65],
                    "min_buy_delta_pct_grid": [0.60],
                    "min_matched_headlines_grid": [10, 25],
                    "lock_candidate_thresholds": True,
                },
            }
        ),
        encoding="utf-8",
    )

    lab = StrategyIdeaLab(
        watchlist_path=str(wl_path),
        strategy_config_path=str(strat_path),
        cache_dir=str(cache_dir),
        workspace_dir=str(tmp_path / "lab_ws"),
        depth_spec="1mo",
        explicit_start_date="2026-11-01",
        explicit_end_date="2026-11-08",
        train_ratio=0.75,
        skip_fetch=True,
    )
    res = await lab.run_grid_search(reference_time=datetime(2026, 11, 8, 18, 0, 0, tzinfo=timezone.utc))

    assert res["total_tokens_spent"] == 0
    assert res["execution"]["worker_threads"] == 2
    assert res["candidates_evaluated"] == 4
    assert res["best_idea"] is not None
    assert res["best_idea"]["rank"] == 1
    assert len(res["all_results"]) == 4
    assert Path(res["best_policy_artifact"]).exists()


@pytest.mark.asyncio
async def test_run_idea_lab_cli_writes_markdown_and_json_leaderboard(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    _seed_idea_lab_caches(cache_dir)

    wl_path = tmp_path / "watchlist.json"
    wl_path.write_text(
        json.dumps(
            {
                "default_horizon_seconds": 86400,
                "instruments": [{"ticker": "SAP.DE", "canonical_name": "SAP SE"}],
            }
        ),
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
        workers=2,
        daily_eur=17.0,
        position_weight=0.10,
        horizon_seconds=86400,
        max_candidates=2,
        fetch_first=False,
        apply_best_to_config=False,
    )

    res = await _run_idea_lab_cli(args)
    assert res["total_tokens_spent"] == 0
    assert res["candidates_evaluated"] == 2
    md_path = Path(res["saved_files"]["markdown"])
    json_path = Path(res["saved_files"]["json"])
    assert md_path.exists()
    assert json_path.exists()
    md_text = md_path.read_text(encoding="utf-8")
    assert "Out-of-Sample Leaderboard" in md_text
    assert "`2` CPU worker threads" in md_text
