# File: tests/test_historical_collectors.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Offline pytest suite for historical OHLCV price & RSS news collectors and look-ahead-free SQLite caches.
# DE: Offline-Pytest-Suite für historische OHLCV-Kurs- & RSS-News-Sammler sowie Look-Ahead-sichere SQLite-Caches.

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import httpx
import pytest

from wirtschaft_analyzer.historical_news import (
    HistoricalNewsCache,
    HistoricalNewsCollector,
    iter_date_windows,
    parse_google_news_rss_items,
)
from wirtschaft_analyzer.historical_prices import (
    HistoricalPriceCache,
    HistoricalPriceCollector,
    parse_stooq_historical_csv,
    parse_yahoo_historical_json,
)


def test_historical_price_parsers_and_no_lookahead_cache(tmp_path: Path) -> None:
    """
    EN: Verifies Stooq CSV and Yahoo chart JSON historical parsers and confirms
        HistoricalPriceCache.get_bar_on_or_before strictly prevents look-ahead leakage.
    DE: Prüft Stooq-CSV- und Yahoo-Chart-JSON-Parser sowie die Look-Ahead-Sperre in HistoricalPriceCache.
    """
    csv_sample = (
        "Date,Open,High,Low,Close,Volume\n"
        "2026-11-10,210.0,213.5,209.2,212.4,1540000\n"
        "2026-11-11,212.5,215.0,211.8,214.9,1620000\n"
        "2026-11-12,215.0,216.2,213.0,213.5,1490000\n"
    )
    stooq_bars = parse_stooq_historical_csv("SAP.DE", csv_sample)
    assert len(stooq_bars) == 3
    assert stooq_bars[1].close_price == pytest.approx(214.9)

    yahoo_sample = {
        "chart": {
            "result": [
                {
                    "timestamp": [1762776000, 1762862400],
                    "indicators": {
                        "quote": [
                            {
                                "open": [140.0, 142.0],
                                "high": [143.0, 145.5],
                                "low": [139.5, 141.0],
                                "close": [142.2, 144.8],
                                "volume": [32000000, 29000000],
                            }
                        ]
                    },
                }
            ]
        }
    }
    yahoo_bars = parse_yahoo_historical_json("NVDA.US", yahoo_sample)
    assert len(yahoo_bars) == 2
    assert yahoo_bars[-1].close_price == pytest.approx(144.8)

    cache = HistoricalPriceCache(tmp_path / "prices.db")
    cache.upsert_bars(stooq_bars)
    bar_at_11 = cache.get_bar_on_or_before("SAP.DE", date(2026, 11, 11))
    assert bar_at_11 is not None
    assert bar_at_11.bar_date == "2026-11-11"
    assert bar_at_11.close_price == pytest.approx(214.9)

    trading_days = cache.list_trading_dates(["SAP.DE"], start_date="2026-11-10", end_date="2026-11-12")
    assert trading_days == ["2026-11-10", "2026-11-11", "2026-11-12"]
    cache.close()


def test_historical_news_rss_parser_and_strict_timestamp_cutoff(tmp_path: Path) -> None:
    """
    EN: Verifies Google News RSS XML parsing, sentiment scoring, deduplication, and strict
        `published_at <= as_of_dt` filtering in HistoricalNewsCache.
    DE: Prüft RSS-XML-Parsing, Sentiment-Bewertung, Deduplizierung und strikte Zeitstempel-Filterung.
    """
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>NVIDIA beats earnings expectations on strong AI chip demand</title>
        <link>https://example.com/nvda-1</link>
        <pubDate>Tue, 10 Nov 2026 09:30:00 GMT</pubDate>
        <source url="https://example.com">MarketDesk</source>
      </item>
      <item>
        <title>NVIDIA beats earnings expectations on strong AI chip demand</title>
        <link>https://example.com/nvda-1-dup</link>
        <pubDate>Tue, 10 Nov 2026 09:30:00 GMT</pubDate>
        <source url="https://example.com">MarketDesk</source>
      </item>
      <item>
        <title>NVIDIA faces new export warning and stock drops</title>
        <link>https://example.com/nvda-2</link>
        <pubDate>Thu, 12 Nov 2026 16:00:00 GMT</pubDate>
        <source url="https://example.com">GlobalWire</source>
      </item>
    </channel></rss>
    """
    items = parse_google_news_rss_items(
        "NVDA.US",
        rss_xml,
        min_date=date(2026, 11, 10),
        max_date=date(2026, 11, 12),
    )
    assert len(items) == 2
    assert items[0].sentiment_score > 0.0
    assert items[1].sentiment_score < 0.0

    cache = HistoricalNewsCache(tmp_path / "news.db")
    cache.upsert_items(items)
    assert cache.count_for_ticker("NVDA.US") == 2

    visible_on_nov11 = cache.get_headlines_up_to(
        "NVDA.US",
        as_of_dt=datetime(2026, 11, 11, 12, 0, 0, tzinfo=timezone.utc),
        lookback_days=5,
    )
    assert len(visible_on_nov11) == 1
    assert "beats earnings" in visible_on_nov11[0].title
    cache.close()


@pytest.mark.asyncio
async def test_async_historical_collectors_with_mock_transport(tmp_path: Path) -> None:
    """
    EN: End-to-end async check for HistoricalPriceCollector and HistoricalNewsCollector
        using httpx.MockTransport without external network calls.
    DE: Asynchroner End-to-End-Test für HistoricalPriceCollector und HistoricalNewsCollector
        mit httpx.MockTransport ohne externe Netzwerkzugriffe.
    """
    assert len(iter_date_windows(date(2026, 11, 1), date(2026, 11, 14), window_days=7)) == 2

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        if "stooq.com" in host:
            csv_body = "Date,Open,High,Low,Close,Volume\n2026-11-03,180.0,182.0,179.5,181.4,900000\n"
            return httpx.Response(200, text=csv_body)
        if "news.google.com" in host:
            rss_body = """<?xml version="1.0" encoding="UTF-8"?>
            <rss version="2.0"><channel><item>
              <title>Siemens wins major industrial automation growth contract</title>
              <link>https://example.com/sie</link>
              <pubDate>Tue, 03 Nov 2026 08:15:00 GMT</pubDate>
              <source url="https://example.com">Handelsblatt</source>
            </item></channel></rss>"""
            return httpx.Response(200, text=rss_body)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        p_cache = HistoricalPriceCache(tmp_path / "p.db")
        p_col = HistoricalPriceCollector(p_cache, client=client)
        bars = await p_col.fetch_ticker_history(
            "SIE.DE",
            start_date=date(2026, 11, 1),
            end_date=date(2026, 11, 7),
        )
        assert len(bars) == 1
        assert bars[0].close_price == pytest.approx(181.4)
        p_cache.close()

        n_cache = HistoricalNewsCache(tmp_path / "n.db")
        n_col = HistoricalNewsCollector(n_cache, client=client)
        added = await n_col.collect_ticker_news_history(
            "SIE.DE",
            query_term="Siemens AG",
            start_date=date(2026, 11, 1),
            end_date=date(2026, 11, 7),
            window_days=7,
        )
        assert added == 1
        assert n_cache.count_for_ticker("SIE.DE") == 1
        n_cache.close()
