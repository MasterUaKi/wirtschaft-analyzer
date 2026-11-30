# File: src/wirtschaft_analyzer/healing.py
# Version: 0.2.6 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Self-healing service for market quote and news RSS feeds with candidate fallback resolution for immediate retry.
# DE: Selbstheilungsdienst für Kurs- und News-RSS-Feeds mit Ermittlung funktionierender Fallback-URLs zur sofortigen Wiederholung.

from __future__ import annotations

from typing import Any, Dict, List, Optional
from urllib.parse import quote_plus
import httpx

from wirtschaft_analyzer.feeds import DEFAULT_HEADERS
from wirtschaft_analyzer.models import FeedDiagnostic


class FeedSelfHealingService:
    """
    EN: Probes candidate fallback endpoints and returns a verified fallback_url when reachable.
    DE: Prüft alternative Fallback-Endpunkte und liefert bei Erreichbarkeit eine geprüfte fallback_url.
    """

    def __init__(self, timeout_sec: float = 10.0) -> None:
        self.timeout_sec = timeout_sec

    def build_candidate_urls(self, ticker: str, feed_kind: str, failed_url: str) -> List[str]:
        """
        EN: Builds ordered fallback URLs for a failed quote or news RSS feed.
        DE: Erzeugt sortierte Fallback-URLs für einen fehlgeschlagenen Kurs- oder News-RSS-Feed.
        """
        candidates: List[str] = []
        clean_ticker = ticker.strip()
        if feed_kind == "news_rss" and clean_ticker:
            query = quote_plus(f"{clean_ticker} stock OR shares OR market")
            candidates.append(f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en")
        elif feed_kind == "quote" and clean_ticker:
            enc = quote_plus(clean_ticker)
            candidates.append(f"https://stooq.com/q/l/?s={enc.lower()}&f=sd2t2ohlcv&h&e=csv")
        return [u for u in candidates if u and u != failed_url]

    async def heal_feed(
        self,
        ticker: str,
        feed_kind: str,
        url: str,
        diagnostic: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, Any]:
        """
        EN: Attempts feed recovery by probing candidate fallback URLs and returning a diagnostic status.
        DE: Versucht eine Feed-Wiederherstellung über Fallback-URLs und liefert einen Diagnosestatus.
        """
        candidates = self.build_candidate_urls(ticker=ticker, feed_kind=feed_kind, failed_url=url)
        own_client = client is None
        http = client or httpx.AsyncClient(
            timeout=self.timeout_sec,
            follow_redirects=True,
            headers=DEFAULT_HEADERS,
        )
        try:
            for cand in candidates:
                try:
                    resp = await http.get(cand)
                    if 200 <= resp.status_code < 300 and len(resp.content) > 0:
                        return {
                            "healed": True,
                            "strategy": "fallback_endpoint_reachable",
                            "fallback_url": cand,
                            "status_code": resp.status_code,
                            "original_error": diagnostic.error,
                        }
                except Exception:
                    continue
        finally:
            if own_client:
                await http.aclose()

        return {
            "healed": False,
            "strategy": "no_reachable_fallback",
            "fallback_url": None,
            "tried_candidates": candidates,
            "original_error": diagnostic.error,
        }

    async def heal_rss_feed(
        self,
        ticker: str,
        rss_url: str,
        diagnostic: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, Any]:
        """
        EN: Convenience wrapper for healing a failed news RSS feed.
        DE: Hilfsmethode zur Wiederherstellung eines fehlgeschlagenen News-RSS-Feeds.
        """
        return await self.heal_feed(
            ticker=ticker,
            feed_kind="news_rss",
            url=rss_url,
            diagnostic=diagnostic,
            client=client,
        )

    async def heal_quote_feed(
        self,
        ticker: str,
        quote_url: str,
        diagnostic: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, Any]:
        """
        EN: Convenience wrapper for healing a failed quote feed.
        DE: Hilfsmethode zur Wiederherstellung eines fehlgeschlagenen Kurs-Feeds.
        """
        return await self.heal_feed(
            ticker=ticker,
            feed_kind="quote",
            url=quote_url,
            diagnostic=diagnostic,
            client=client,
        )
