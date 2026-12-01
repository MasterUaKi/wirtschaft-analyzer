# File: tests/test_feed_healing.py
# Version: 0.3.6 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Compact pytest suite for parse_fallback_quote_payload and MarketFeedCollector (offline mocked HTTP).
# DE: Kompakte Pytest-Suite für parse_fallback_quote_payload und MarketFeedCollector (ohne Live-Netzwerk).

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List
import httpx
import pytest

from pycognition.temporal.graph import TemporalEventGraph
from pycognition.temporal.resolver import AliasMemoryStore, NeuroSymbolicEntityResolver

from wirtschaft_analyzer.feed_collector import MarketFeedCollector
from wirtschaft_analyzer.healing import FeedSelfHealingService, parse_fallback_quote_payload
from wirtschaft_analyzer.models import InstrumentConfig, NewsEvent, QuoteTick


def test_parse_fallback_quote_payload_stooq_and_yahoo() -> None:
    """
    EN: Verifies Stooq CSV and Yahoo Finance chart JSON fallback quote parsing and invalid payloads.
    DE: Prüft Stooq-CSV- und Yahoo-Finance-JSON-Parsing für Fallback-Kurse sowie ungültige Eingaben.
    """
    stooq_csv = (
        "Symbol,Date,Time,Open,High,Low,Close,Volume\n"
        "SAP.DE,2026-12-01,09:15:00,210.00,213.50,209.20,212.40,1450000\n"
    )
    tick_stooq = parse_fallback_quote_payload(
        ticker="SAP.DE",
        url="https://stooq.com/q/l/?s=sap.de&f=sd2t2ohlcv&h&e=csv",
        text=stooq_csv,
    )
    assert tick_stooq is not None
    assert tick_stooq.ticker == "SAP.DE"
    assert tick_stooq.price == pytest.approx(212.40)

    yahoo_json = json.dumps(
        {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "symbol": "NVDA",
                            "regularMarketPrice": 138.75,
                            "chartPreviousClose": 136.00,
                            "regularMarketDayHigh": 140.10,
                            "regularMarketDayLow": 135.80,
                            "regularMarketVolume": 28900000,
                        }
                    }
                ]
            }
        }
    )
    tick_yahoo = parse_fallback_quote_payload(
        ticker="NVDA.US",
        url="https://query1.finance.yahoo.com/v8/finance/chart/NVDA",
        text=yahoo_json,
    )
    assert tick_yahoo is not None
    assert tick_yahoo.ticker == "NVDA.US"
    assert tick_yahoo.price == pytest.approx(138.75)

    assert parse_fallback_quote_payload(ticker="SAP.DE", url="https://example.local/empty", text="") is None
    assert parse_fallback_quote_payload(ticker="SAP.DE", url="https://example.local/bad", text="not a quote") is None


@pytest.mark.asyncio
async def test_market_feed_collector_fallback_cache_and_healing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """
    EN: Verifies primary quote failure falls back to Stooq CSV, caches the working URL,
        reuses cache on the next cycle, and ingests matching news events.
    DE: Prüft Fallback auf Stooq-CSV bei fehlerhaftem Primärkurs, Caching der URL,
        Wiederverwendung im Folgezyklus sowie Aufnahme passender News-Ereignisse.
    """
    requested_urls: List[str] = []
    stooq_payload = (
        "Symbol,Date,Time,Open,High,Low,Close,Volume\n"
        "SIE.DE,2026-12-01,09:20:00,181.00,184.00,180.50,183.25,920000\n"
    )
    rss_payload = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Test Market Feed</title>
    <item>
      <title>SIE.DE expands digital factory automation orders</title>
      <link>https://example.local/news/sie-101</link>
      <pubDate>Tue, 01 Dec 2026 09:00:00 +0000</pubDate>
    </item>
  </channel>
</rss>"""

    async def fake_get(self: httpx.AsyncClient, url: Any, **kwargs: Any) -> httpx.Response:
        url_str = str(url)
        requested_urls.append(url_str)
        req = httpx.Request("GET", url_str)
        if "broken-primary" in url_str:
            return httpx.Response(status_code=503, text="Service Unavailable", request=req)
        if "stooq-fallback" in url_str:
            return httpx.Response(status_code=200, text=stooq_payload, request=req)
        if "rss" in url_str:
            return httpx.Response(status_code=200, text=rss_payload, request=req)
        return httpx.Response(status_code=404, text="Not Found", request=req)

    async def fake_heal(
        self: FeedSelfHealingService,
        *,
        ticker: str,
        feed_kind: str,
        url: str,
        diagnostic: Any,
        client: Any = None,
    ) -> Dict[str, Any]:
        if feed_kind == "quote":
            return {
                "healed": True,
                "strategy": "stooq_csv_probe",
                "fallback_url": "https://example.local/stooq-fallback/sie.csv",
            }
        return {"healed": False}

    monkeypatch.setattr(httpx.AsyncClient, "get", fake_get)
    monkeypatch.setattr(FeedSelfHealingService, "heal_feed", fake_heal)

    graph = TemporalEventGraph(tmp_path / "graph_feed.db")
    alias_store = AliasMemoryStore(tmp_path / "alias_feed.db")
    resolver = NeuroSymbolicEntityResolver(alias_store=alias_store)

    inst = InstrumentConfig(
        ticker="SIE.DE",
        canonical_name="Siemens AG",
        quote_url="https://example.local/broken-primary/SIE.DE",
        news_rss_url="https://example.local/rss/sie.xml",
    )
    collector = MarketFeedCollector(
        instruments=[inst],
        graph=graph,
        resolver=resolver,
        self_healing=FeedSelfHealingService(),
        enable_self_healing=True,
    )

    summary_1 = await collector.collect_live_cycle()
    assert summary_1["quotes_ingested"] == 1
    assert summary_1["news_ingested"] == 1
    assert summary_1["healed_retries"] == 1
    assert collector.latest_price_by_ticker["SIE.DE"] == pytest.approx(183.25)
    assert collector.get_cached_fallback("SIE.DE", "quote") == "https://example.local/stooq-fallback/sie.csv"

    # Second cycle should hit cached fallback URL directly without calling broken-primary again.
    requested_urls.clear()
    summary_2 = await collector.collect_live_cycle()
    assert summary_2["quotes_ingested"] == 1
    assert summary_2["cached_hits"] >= 1
    assert not any("broken-primary" in u for u in requested_urls)

    # Direct ingest_quote and ingest_news check.
    now = datetime(2026, 12, 1, 9, 30, 0, tzinfo=timezone.utc)
    cid = await collector.ingest_quote(
        QuoteTick(
            ticker="SIE.DE",
            price=184.50,
            source_id="manual_test",
            raw_uri="https://example.local/manual/sie",
            valid_time=now,
            transaction_time=now,
        )
    )
    await collector.ingest_news(
        NewsEvent(
            headline="Siemens raises automation guidance",
            source_id="manual_rss",
            raw_uri="https://example.local/manual/news",
            sentiment_score=0.60,
            matched_ticker="SIE.DE",
            valid_time=now,
            transaction_time=now,
        )
    )
    assert cid in collector.canonical_to_ticker
    assert collector.latest_price_by_ticker["SIE.DE"] == pytest.approx(184.50)

    alias_store.close()
    graph.close()
