# File: tests/test_backtest_engine.py
# Version: 0.3.9 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Offline pytest suite verifying BitemporalBacktestEngine Train/Test split, EntityObservation replay, and reports.
# DE: Offline-Pytest-Suite für BitemporalBacktestEngine Train/Test-Split, EntityObservation-Replay und Berichte.

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest

from scripts.run_backtest import _run_backtest_cli
from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsItem, make_headline_hash
from wirtschaft_analyzer.historical_prices import HistoricalPriceBar, HistoricalPriceCache


def _seed_historical_caches(cache_dir: Path) -> None:
    p_cache = HistoricalPriceCache(cache_dir / "prices.db")
    n_cache = HistoricalNewsCache(cache_dir / "news.db")

    base_day = datetime(2026, 11, 1, 12, 0, 0, tzinfo=timezone.utc)
    bars = []
    news = []
    price = 100.0
    for idx in range(10):
        dt = base_day + timedelta(days=idx)
        day_str = dt.date().isoformat()
        delta = 2.4 if idx % 2 == 0 else -1.9
        next_price = round(price * (1.0 + delta / 100.0), 4)
        bars.append(
            HistoricalPriceBar(
                ticker="SAP.DE",
                bar_date=day_str,
                open_price=price,
                high_price=max(price, next_price) + 0.5,
                low_price=min(price, next_price) - 0.5,
                close_price=next_price,
                volume=1_200_000.0,
                source="test_seed",
            )
        )
        price = next_price

        for k in range(30):
            title = (
                f"SAP beats cloud growth expectations #{idx}-{k}"
                if idx % 3 != 1
                else f"SAP faces European software demand warning and drop #{idx}-{k}"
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
                    sentiment_score=0.75 if idx % 3 != 1 else -0.75,
                )
            )

    p_cache.upsert_bars(bars)
    n_cache.upsert_items(news)
    p_cache.close()
    n_cache.close()


@pytest.mark.asyncio
async def test_bitemporal_backtest_engine_train_test_split_and_economics(tmp_path: Path) -> None:
    """
    EN: Verifies BitemporalBacktestEngine executes a 10-day replay from cache with 70/30 Train/Test split,
        emits directional forecasts on non-neutral days, and computes Train/Test capital & token economics.
    DE: Prüft BitemporalBacktestEngine über 10 Tage aus dem Cache mit 70/30 Train/Test-Split,
        gerichteten Prognosen an nicht-neutralen Tagen sowie Train/Test-Kapital- und Token-Ökonomie.
    """
    cache_dir = tmp_path / "cache"
    _seed_historical_caches(cache_dir)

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

    cfg = BacktestConfig(
        watchlist_path=str(wl_path),
        strategy_config_path="config/strategy_and_retrospective.json",
        cache_dir=str(cache_dir),
        data_dir=str(tmp_path / "bt_run"),
        depth_spec="1mo",
        explicit_start_date="2026-11-01",
        explicit_end_date="2026-11-10",
        train_ratio=0.70,
        offline_symbolic=True,
        skip_fetch=True,
    )
    engine = BitemporalBacktestEngine(cfg)
    res = await engine.run(reference_time=datetime(2026, 11, 10, 18, 0, 0, tzinfo=timezone.utc))

    assert res["split"]["total_steps"] == 10
    assert res["split"]["train_steps"] == 7
    assert res["split"]["test_steps"] == 3
    # Day 1 balances +0.75 and -0.75 headlines to 0.0 neutral sentiment, yielding 9 directional decisions
    assert 8 <= res["metrics_overall"]["decisions_total"] <= 10
    assert res["metrics_overall"]["verified_decisions"] >= 8
    assert res["metrics_train"]["principal_eur"] == pytest.approx(7 * 17.0)
    assert res["metrics_test_out_of_sample"]["principal_eur"] == pytest.approx(3 * 17.0)
    assert res["token_economics"]["runs_recorded"] == 10
    assert res["token_economics"]["spent_since_start"]["total_tokens_spent"] == 0


@pytest.mark.asyncio
async def test_run_backtest_cli_writes_json_and_markdown_reports(tmp_path: Path) -> None:
    """
    EN: End-to-end check that scripts/run_backtest.py writes timestamped JSON and Markdown reports.
    DE: End-to-End-Prüfung, dass scripts/run_backtest.py JSON- und Markdown-Berichte erstellt.
    """
    cache_dir = tmp_path / "cache"
    _seed_historical_caches(cache_dir)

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

    out_dir = tmp_path / "cli_bt"
    args = argparse.Namespace(
        watchlist=str(wl_path),
        strategy_config="config/strategy_and_retrospective.json",
        cache_dir=str(cache_dir),
        data_dir=str(out_dir),
        depth="1mo",
        start_date="2026-11-01",
        end_date="2026-11-06",
        train_ratio=0.67,
        daily_eur=17.0,
        position_weight=0.10,
        horizon_seconds=86400,
        offline_symbolic=True,
        skip_fetch=True,
        force_refresh=False,
        allow_test_evolution=False,
        current_model="",
    )

    res = await _run_backtest_cli(args)
    json_file = Path(res["saved_files"]["json"])
    md_file = Path(res["saved_files"]["markdown"])
    assert json_file.exists()
    assert md_file.exists()
    md_text = md_file.read_text(encoding="utf-8")
    assert "Train vs. Out-of-Sample Test Performance" in md_text
    assert "Token & Cost Economics" in md_text
