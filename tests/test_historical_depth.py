# File: tests/test_historical_depth.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Pytest suite verifying configurable historical depth presets (1h, 1d, 1mo, 1y) and collector routing.
# DE: Pytest-Suite zur Prüfung konfigurierbarer historischer Tiefen (1h, 1d, 1mo, 1y) und Sammler-Integration.

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import httpx
import pytest

from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector
from wirtschaft_analyzer.historical_prices import HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import (
    load_historical_depth_config,
    parse_historical_depth,
    resolve_historical_window,
)


def test_parse_historical_depth_presets_and_multilingual_aliases() -> None:
    """
    EN: Verifies parsing of hour, day, month, and year depth specs in English, German, and Russian.
    DE: Prüft das Parsing von Stunden-, Tages-, Monats- und Jahrestiefen auf Englisch, Deutsch und Russisch.
    """
    h1 = parse_historical_depth("1h")
    assert h1.unit == "hour"
    assert h1.value == 1
    assert h1.bar_interval == "5m"
    assert h1.news_window_days == 1

    h_ru = parse_historical_depth("на час")
    assert h_ru.unit == "hour" and h_ru.value == 1

    d1 = parse_historical_depth("1d")
    assert d1.unit == "day"
    assert d1.value == 1
    assert d1.bar_interval == "1h"

    d_ru = parse_historical_depth("на день")
    assert d_ru.unit == "day" and d_ru.value == 1

    mo1 = parse_historical_depth("1mo")
    assert mo1.unit == "month"
    assert mo1.value == 1
    assert mo1.bar_interval == "1d"
    assert mo1.news_window_days == 7

    mo_ru = parse_historical_depth("на месяц")
    assert mo_ru.unit == "month" and mo_ru.value == 1

    y1 = parse_historical_depth("1y")
    assert y1.unit == "year"
    assert y1.value == 1
    assert y1.bar_interval == "1d"
    assert y1.news_window_days == 14

    y_ru = parse_historical_depth("на год")
    assert y_ru.unit == "year" and y_ru.value == 1


def test_load_historical_depth_from_strategy_config_and_override() -> None:
    """
    EN: Verifies config/strategy_and_retrospective.json loads historical_depth and respects CLI overrides.
    DE: Prüft, dass config/strategy_and_retrospective.json historical_depth lädt und Overrides respektiert.
    """
    cfg_path = Path("config/strategy_and_retrospective.json")
    if not cfg_path.exists():
        pytest.skip("config/strategy_and_retrospective.json not found")

    ref = datetime(2026, 12, 2, 15, 0, 0, tzinfo=timezone.utc)
    default_win = load_historical_depth_config(cfg_path, reference_time=ref)
    assert default_win.spec.unit == "month"
    assert default_win.spec.value == 1
    assert (default_win.end_date - default_win.start_date).days == 30

    year_win = load_historical_depth_config(cfg_path, depth_override="1y", reference_time=ref)
    assert year_win.spec.unit == "year"
    assert (year_win.end_date - year_win.start_date).days == 365

    hour_win = resolve_historical_window("1h", reference_time=ref)
    assert int((hour_win.end_dt - hour_win.start_dt).total_seconds()) == 3600


@pytest.mark.asyncio
async def test_collectors_honor_1h_intraday_and_1y_daily_depth(tmp_path: Path) -> None:
    """
    EN: Verifies HistoricalPriceCollector and HistoricalNewsCollector route '1h' to intraday bars
        and sub-day RSS filtering, while '1y' routes to daily bars and 14-day RSS windows.
    DE: Prüft, dass die Sammler bei '1h' Intraday-Kerzen und Stunden-News nutzen und bei '1y' Tageskerzen.
    """
    ref_dt = datetime(2026, 12, 2, 15, 0, 0, tzinfo=timezone.utc)
    ts_in_hour = int(datetime(2026, 12, 2, 14, 30, 0, tzinfo=timezone.utc).timestamp())

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "query1.finance.yahoo.com" in url_str:
            assert "interval=5m" in url_str
            payload = {
                "chart": {
                    "result": [
                        {
                            "timestamp": [ts_in_hour],
                            "indicators": {
                                "quote": [
                                    {
                                        "open": [141.0],
                                        "high": [141.8],
                                        "low": [140.9],
                                        "close": [141.5],
                                        "volume": [500000],
                                    }
                                ]
                            },
                        }
                    ]
                }
            }
            return httpx.Response(200, json=payload)
        if "stooq.com" in url_str:
            csv_body = "Date,Open,High,Low,Close,Volume\n2026-01-15,120.0,122.0,119.5,121.4,1000000\n"
            return httpx.Response(200, text=csv_body)
        if "news.google.com" in url_str:
            rss_body = """<?xml version="1.0" encoding="UTF-8"?>
            <rss version="2.0"><channel>
              <item>
                <title>NVIDIA intraday rally accelerates</title>
                <link>https://example.com/in-hour</link>
                <pubDate>Wed, 02 Dec 2026 14:35:00 GMT</pubDate>
                <source url="https://example.com">Desk</source>
              </item>
              <item>
                <title>Older morning headline outside 1h window</title>
                <link>https://example.com/old</link>
                <pubDate>Wed, 02 Dec 2026 08:00:00 GMT</pubDate>
                <source url="https://example.com">Desk</source>
              </item>
            </channel></rss>"""
            return httpx.Response(200, text=rss_body)
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        p_cache = HistoricalPriceCache(tmp_path / "prices.db")
        p_col = HistoricalPriceCollector(p_cache, client=client)

        res_1h = await p_col.collect_for_depth(["NVDA.US"], depth_spec="1h", reference_time=ref_dt)
        assert res_1h["NVDA.US"] == 1

        res_1y = await p_col.collect_for_depth(["NVDA.US"], depth_spec="1y", reference_time=ref_dt)
        assert res_1y["NVDA.US"] == 1
        p_cache.close()

        n_cache = HistoricalNewsCache(tmp_path / "news.db")
        n_col = HistoricalNewsCollector(n_cache, client=client)
        news_1h = await n_col.collect_for_depth({"NVDA.US": "NVIDIA"}, depth_spec="1h", reference_time=ref_dt)
        assert news_1h["NVDA.US"] == 1
        assert n_cache.count_for_ticker("NVDA.US") == 1
        n_cache.close()
