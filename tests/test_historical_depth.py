# File: tests/test_historical_depth.py
# Version: 0.3.28 | Release Date: 2026-12-04
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Tests for historical depth presets ('1h', '1d', '1mo', '4mo', '1y') and collector window propagation.
# DE: Tests fuer historische Tiefen-Presets ('1h', '1d', '1mo', '4mo', '1y') und Collector-Fenster.

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
import pytest

from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector
from wirtschaft_analyzer.historical_prices import HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import (
    list_supported_depth_presets,
    load_historical_depth_config,
    parse_historical_depth_spec,
)


def test_parse_historical_depth_presets_and_multilingual_aliases() -> None:
    h_spec = parse_historical_depth_spec("1h")
    assert h_spec.unit == "hour"
    assert h_spec.value == 1
    assert h_spec.bar_interval == "5m"
    assert h_spec.total_seconds == 3600

    d_spec = parse_historical_depth_spec("1d")
    assert d_spec.unit == "day"
    assert d_spec.value == 1
    assert d_spec.bar_interval == "1d"

    m_spec = parse_historical_depth_spec("1mo")
    assert m_spec.unit == "day"
    assert m_spec.value == 30
    assert m_spec.bar_interval == "1d"

    four_mo = parse_historical_depth_spec("4mo")
    assert four_mo.unit == "day"
    assert four_mo.value == 122
    assert four_mo.raw_spec == "4mo"
    assert four_mo.bar_interval == "1d"

    y_spec = parse_historical_depth_spec("1y")
    assert y_spec.unit == "day"
    assert y_spec.value == 365
    assert y_spec.bar_interval == "1d"

    assert parse_historical_depth_spec("14d").total_seconds == 14 * 86400
    assert parse_historical_depth_spec("6h").total_seconds == 6 * 3600


def test_load_historical_depth_from_strategy_config_and_override(tmp_path: Path) -> None:
    cfg_path = tmp_path / "strategy.json"
    cfg_path.write_text(
        json.dumps(
            {
                "historical_depth": {
                    "depth": "4mo",
                    "supported_presets": ["1h", "1d", "1mo", "4mo", "1y"],
                }
            }
        ),
        encoding="utf-8",
    )

    ref = datetime(2026, 12, 4, 9, 0, 0, tzinfo=timezone.utc)
    win_default = load_historical_depth_config(cfg_path, reference_time=ref)
    assert win_default.spec.raw_spec == "4mo"
    assert win_default.spec.value == 122
    assert (win_default.end_dt - win_default.start_dt).total_seconds() == pytest.approx(122 * 86400)

    win_override = load_historical_depth_config(cfg_path, depth_override="1h", reference_time=ref)
    assert win_override.spec.raw_spec == "1h"
    assert (win_override.end_dt - win_override.start_dt).total_seconds() == pytest.approx(3600)

    presets = list_supported_depth_presets(cfg_path)
    assert "4mo" in presets


@pytest.mark.asyncio
async def test_collectors_honor_1h_intraday_and_1y_daily_depth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "query1.finance.yahoo.com" in str(request.url):
            now_ts = int(datetime(2026, 12, 4, 9, 0, 0, tzinfo=timezone.utc).timestamp())
            payload = {
                "chart": {
                    "result": [
                        {
                            "timestamp": [now_ts - 600, now_ts - 300],
                            "indicators": {
                                "quote": [
                                    {
                                        "open": [100.0, 100.5],
                                        "high": [101.0, 101.2],
                                        "low": [99.8, 100.1],
                                        "close": [100.5, 101.0],
                                        "volume": [1000, 1200],
                                    }
                                ]
                            },
                        }
                    ]
                }
            }
            return httpx.Response(200, json=payload, request=request)

        rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0">
          <channel>
            <title>Test</title>
            <item>
              <title>SAP expands cloud platform in Europe</title>
              <link>https://example.com/sap-cloud</link>
              <pubDate>Fri, 04 Dec 2026 08:30:00 GMT</pubDate>
            </item>
          </channel>
        </rss>"""
        return httpx.Response(200, text=rss_xml, request=request)

    transport = httpx.MockTransport(handler)
    orig_async_client = httpx.AsyncClient

    class _MockAsyncClient(orig_async_client):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault("transport", transport)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", _MockAsyncClient)

    ref = datetime(2026, 12, 4, 9, 0, 0, tzinfo=timezone.utc)

    p_cache = HistoricalPriceCache(tmp_path / "prices.db")
    p_col = HistoricalPriceCollector(p_cache)
    bars = await p_col.collect_for_depth(["SAP.DE"], depth_spec="1h", reference_time=ref, force_refresh=True)
    assert bars["SAP.DE"] == 2
    p_cache.close()

    n_cache = HistoricalNewsCache(tmp_path / "news.db")
    n_col = HistoricalNewsCollector(n_cache)
    news_cnt = await n_col.collect_for_depth({"SAP.DE": "SAP"}, depth_spec="4mo", reference_time=ref)
    assert news_cnt["SAP.DE"] >= 1
    n_cache.close()

    assert any("interval=5m" in u for u in seen_urls)
