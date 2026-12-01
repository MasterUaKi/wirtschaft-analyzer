# File: src/wirtschaft_analyzer/feed_collector.py
# Version: 0.3.6 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Feed ingestion, cached fallback routing, and self-healing collector for MarketForecastPipeline.
# DE: Feed-Erfassung, gecachtes Fallback-Routing und Self-Healing-Collector für MarketForecastPipeline.

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import httpx

from pycognition.temporal.graph import EntityObservation, TemporalEventGraph
from pycognition.temporal.resolver import NeuroSymbolicEntityResolver

from wirtschaft_analyzer.feeds import (
    DEFAULT_HEADERS,
    fetch_news_events_with_diag,
    fetch_quote_tick_with_diag,
)
from wirtschaft_analyzer.healing import FeedSelfHealingService, parse_fallback_quote_payload
from wirtschaft_analyzer.models import FeedDiagnostic, InstrumentConfig, NewsEvent, QuoteTick


class MarketFeedCollector:
    """
    EN: Handles quote/news resolution into TemporalEventGraph, fallback quote parsing,
        verified fallback URL caching, and FeedSelfHealingService recovery cycles.
    DE: Übernimmt Kurs-/News-Auflösung im TemporalEventGraph, Fallback-Parsing,
        Caching geprüfter Fallback-URLs und FeedSelfHealingService-Wiederherstellung.
    """

    def __init__(
        self,
        *,
        instruments: List[InstrumentConfig],
        graph: TemporalEventGraph,
        resolver: NeuroSymbolicEntityResolver,
        self_healing: Optional[FeedSelfHealingService] = None,
        enable_self_healing: bool = True,
        ticker_to_canonical: Optional[Dict[str, str]] = None,
        canonical_to_ticker: Optional[Dict[str, str]] = None,
        latest_price_by_ticker: Optional[Dict[str, float]] = None,
        fallback_used_by_ticker: Optional[Dict[str, Dict[str, bool]]] = None,
        cached_fallback_urls: Optional[Dict[Tuple[str, str], str]] = None,
    ) -> None:
        self.instruments = instruments
        self.graph = graph
        self.resolver = resolver
        self.self_healing = self_healing
        self.enable_self_healing = enable_self_healing

        self.ticker_to_canonical = ticker_to_canonical if ticker_to_canonical is not None else {}
        self.canonical_to_ticker = canonical_to_ticker if canonical_to_ticker is not None else {}
        self.latest_price_by_ticker = latest_price_by_ticker if latest_price_by_ticker is not None else {}
        self.fallback_used_by_ticker = fallback_used_by_ticker if fallback_used_by_ticker is not None else {}
        self.cached_fallback_urls = cached_fallback_urls if cached_fallback_urls is not None else {}

        self.last_diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports: List[Dict[str, Any]] = []

    def mark_fallback_used(self, ticker: str, feed_kind: str) -> None:
        entry = self.fallback_used_by_ticker.setdefault(ticker, {"quote": False, "news_rss": False})
        entry[feed_kind] = True

    def get_cached_fallback(self, ticker: str, feed_kind: str) -> Optional[str]:
        return self.cached_fallback_urls.get((ticker, feed_kind))

    def cache_fallback(self, ticker: str, feed_kind: str, fallback_url: str) -> None:
        if fallback_url:
            self.cached_fallback_urls[(ticker, feed_kind)] = fallback_url

    async def fetch_quote_with_fallback_parsers(
        self,
        ticker: str,
        url: str,
        client: httpx.AsyncClient,
    ) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
        """
        EN: Fetches a quote via fetch_quote_tick_with_diag and falls back to Stooq CSV
            or Yahoo Finance chart JSON parsing when needed.
        DE: Ruft einen Kurs über fetch_quote_tick_with_diag ab und nutzt bei Bedarf
            Stooq-CSV- oder Yahoo-Finance-JSON-Parsing.
        """
        tick, diag = await fetch_quote_tick_with_diag(ticker, url, client=client)
        if tick is not None:
            return tick, diag
        try:
            resp = await client.get(url)
            if 200 <= resp.status_code < 300:
                parsed = parse_fallback_quote_payload(ticker=ticker, url=url, text=resp.text)
                if parsed is not None:
                    now = datetime.now(timezone.utc)
                    ok_diag = FeedDiagnostic(
                        ticker=ticker,
                        feed_kind="quote",
                        source_id=parsed.source_id,
                        url=url,
                        ok=True,
                        status_code=resp.status_code,
                        fetched_at=now,
                    )
                    return parsed, ok_diag
        except Exception:
            pass
        return None, diag

    async def heal_failed_feed(
        self,
        inst: InstrumentConfig,
        kind: str,
        url: str,
        diag: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        EN: Triggers FeedSelfHealingService when a quote or news RSS feed fails or yields no items.
        DE: Löst FeedSelfHealingService aus, wenn ein Kurs- oder News-RSS-Feed fehlschlägt.
        """
        if not self.enable_self_healing or self.self_healing is None:
            return None
        try:
            res = await self.self_healing.heal_feed(
                ticker=inst.ticker,
                feed_kind=kind,
                url=url,
                diagnostic=diag,
                client=client,
            )
            fb_url = res.get("fallback_url") if isinstance(res, dict) else None
            if isinstance(fb_url, str) and fb_url:
                self.cache_fallback(inst.ticker, kind, fb_url)
            report_entry: Dict[str, Any] = {
                "ticker": inst.ticker,
                "feed_kind": kind,
                "url": url,
                "error": diag.error,
                "result": res,
                "retried_items": 0,
                "used_cache": False,
            }
            self.last_healing_reports.append(report_entry)
            return report_entry
        except Exception as exc:
            err_entry: Dict[str, Any] = {
                "ticker": inst.ticker,
                "feed_kind": kind,
                "url": url,
                "error": diag.error,
                "healing_exception": str(exc),
                "retried_items": 0,
                "used_cache": False,
            }
            self.last_healing_reports.append(err_entry)
            return err_entry

    async def ingest_quote(self, tick: QuoteTick) -> str:
        decision = await self.resolver.resolve_async(
            title=tick.ticker,
            source_id=tick.source_id,
            raw_uri=tick.raw_uri,
            existing_nodes=self.graph.list_nodes(),
            attributes={"ticker": tick.ticker, "price": tick.price},
        )
        self.ticker_to_canonical[tick.ticker] = decision.canonical_id
        self.canonical_to_ticker[decision.canonical_id] = tick.ticker
        self.latest_price_by_ticker[tick.ticker] = float(tick.price)
        self.graph.ingest_observation(
            EntityObservation(
                canonical_id=decision.canonical_id,
                source_id=tick.source_id,
                raw_uri=tick.raw_uri,
                title=tick.ticker,
                attributes={
                    "ticker": tick.ticker,
                    "price": tick.price,
                    "open_price": tick.open_price,
                    "high_price": tick.high_price,
                    "low_price": tick.low_price,
                    "volume": tick.volume,
                },
                valid_time=tick.valid_time,
                transaction_time=tick.transaction_time,
            )
        )
        return decision.canonical_id

    async def ingest_news(self, event: NewsEvent) -> str:
        decision = await self.resolver.resolve_async(
            title=event.headline,
            source_id=event.source_id,
            raw_uri=event.raw_uri,
            existing_nodes=self.graph.list_nodes(),
            attributes={
                "headline": event.headline,
                "sentiment_score": event.sentiment_score,
                "matched_ticker": event.matched_ticker,
            },
        )
        self.graph.ingest_observation(
            EntityObservation(
                canonical_id=decision.canonical_id,
                source_id=event.source_id,
                raw_uri=event.raw_uri,
                title=event.headline,
                attributes={
                    "headline": event.headline,
                    "sentiment_score": event.sentiment_score,
                    "matched_ticker": event.matched_ticker,
                },
                valid_time=event.valid_time,
                transaction_time=event.transaction_time,
            )
        )
        return decision.canonical_id

    async def collect_live_cycle(self) -> Dict[str, int]:
        """
        EN: Executes a live collection cycle for quotes and news feeds with cached fallback recovery.
        DE: Führt einen Live-Erfassungszyklus für Kurse und News-Feeds mit gecachter Wiederherstellung aus.
        """
        quotes_ingested = 0
        news_ingested = 0
        healed_retries = 0
        cached_hits = 0
        diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports = []

        async with httpx.AsyncClient(
            timeout=15.0,
            follow_redirects=True,
            headers=DEFAULT_HEADERS,
        ) as client:
            for inst in self.instruments:
                self.fallback_used_by_ticker[inst.ticker] = {"quote": False, "news_rss": False}
                tick: Optional[QuoteTick] = None
                primary_diag: Optional[FeedDiagnostic] = None
                cached_quote_url = self.get_cached_fallback(inst.ticker, "quote") if self.enable_self_healing else None

                if cached_quote_url:
                    tick, c_diag = await self.fetch_quote_with_fallback_parsers(
                        inst.ticker, cached_quote_url, client=client
                    )
                    diagnostics.append(c_diag)
                    if tick is not None:
                        self.mark_fallback_used(inst.ticker, "quote")
                        await self.ingest_quote(tick)
                        quotes_ingested += 1
                        cached_hits += 1
                        self.last_healing_reports.append(
                            {
                                "ticker": inst.ticker,
                                "feed_kind": "quote",
                                "url": cached_quote_url,
                                "error": None,
                                "result": {
                                    "healed": True,
                                    "strategy": "cached_fallback_endpoint",
                                    "fallback_url": cached_quote_url,
                                    "price": tick.price,
                                },
                                "retried_items": 1,
                                "used_cache": True,
                            }
                        )
                    else:
                        self.cached_fallback_urls.pop((inst.ticker, "quote"), None)

                if tick is None and inst.quote_url:
                    tick, primary_diag = await fetch_quote_tick_with_diag(inst.ticker, inst.quote_url, client=client)
                    diagnostics.append(primary_diag)
                    if tick is not None:
                        await self.ingest_quote(tick)
                        quotes_ingested += 1

                if tick is None and inst.fallback_quote_url:
                    tick, fb_diag = await self.fetch_quote_with_fallback_parsers(
                        inst.ticker, inst.fallback_quote_url, client=client
                    )
                    diagnostics.append(fb_diag)
                    if tick is not None:
                        self.mark_fallback_used(inst.ticker, "quote")
                        await self.ingest_quote(tick)
                        quotes_ingested += 1

                if tick is None and inst.quote_url and primary_diag is not None and not primary_diag.ok:
                    rep = await self.heal_failed_feed(inst, "quote", inst.quote_url, primary_diag, client=client)
                    fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                    if fb_url:
                        rtick, rdiag = await self.fetch_quote_with_fallback_parsers(inst.ticker, fb_url, client=client)
                        diagnostics.append(rdiag)
                        if rtick is not None:
                            self.mark_fallback_used(inst.ticker, "quote")
                            await self.ingest_quote(rtick)
                            quotes_ingested += 1
                            healed_retries += 1
                            if isinstance(rep, dict):
                                rep["retried_items"] = 1
                                rep["parsed_price"] = rtick.price

                if inst.news_rss_url:
                    cached_rss_url = (
                        self.get_cached_fallback(inst.ticker, "news_rss") if self.enable_self_healing else None
                    )
                    if cached_rss_url:
                        revents, cr_diag = await fetch_news_events_with_diag(
                            cached_rss_url, ticker=inst.ticker, client=client
                        )
                        diagnostics.append(cr_diag)
                        if cr_diag.ok and len(revents) > 0:
                            self.mark_fallback_used(inst.ticker, "news_rss")
                            for rev in revents:
                                await self.ingest_news(rev)
                                news_ingested += 1
                            cached_hits += 1
                            self.last_healing_reports.append(
                                {
                                    "ticker": inst.ticker,
                                    "feed_kind": "news_rss",
                                    "url": cached_rss_url,
                                    "error": None,
                                    "result": {
                                        "healed": True,
                                        "strategy": "cached_fallback_endpoint",
                                        "fallback_url": cached_rss_url,
                                    },
                                    "retried_items": len(revents),
                                    "used_cache": True,
                                }
                            )
                            continue
                        self.cached_fallback_urls.pop((inst.ticker, "news_rss"), None)

                    events, n_diag = await fetch_news_events_with_diag(
                        inst.news_rss_url, ticker=inst.ticker, client=client
                    )
                    diagnostics.append(n_diag)
                    for ev in events:
                        await self.ingest_news(ev)
                        news_ingested += 1
                    if not n_diag.ok or len(events) == 0:
                        rep = await self.heal_failed_feed(inst, "news_rss", inst.news_rss_url, n_diag, client=client)
                        fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                        if fb_url:
                            revents, rdiag = await fetch_news_events_with_diag(
                                fb_url, ticker=inst.ticker, client=client
                            )
                            diagnostics.append(rdiag)
                            for rev in revents:
                                await self.ingest_news(rev)
                                news_ingested += 1
                            if isinstance(rep, dict):
                                rep["retried_items"] = len(revents)
                            if revents:
                                self.mark_fallback_used(inst.ticker, "news_rss")
                                healed_retries += 1

        self.last_diagnostics = diagnostics
        return {
            "quotes_ingested": quotes_ingested,
            "news_ingested": news_ingested,
            "healing_attempts": len(self.last_healing_reports),
            "healed_retries": healed_retries,
            "cached_hits": cached_hits,
        }
