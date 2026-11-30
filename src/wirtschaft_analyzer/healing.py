# File: src/wirtschaft_analyzer/healing.py
# Version: 0.2.8 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Self-healing service for market quote and news RSS feeds with ticker suffix normalization and multi-source quote fallbacks.
# DE: Selbstheilungsdienst für Kurs- und News-RSS-Feeds mit Ticker-Suffix-Normalisierung und Multi-Source-Kurs-Fallbacks.

from __future__ import annotations

from typing import Any, Dict, List, Optional
from urllib.parse import quote_plus
import httpx

from wirtschaft_analyzer.feeds import DEFAULT_HEADERS
from wirtschaft_analyzer.models import FeedDiagnostic


EXCHANGE_SUFFIXES: tuple[str, ...] = (
    ".DE",
    ".F",
    ".HM",
    ".MU",
    ".BE",
    ".DU",
    ".SG",
    ".PA",
    ".L",
    ".TO",
    ".SW",
)


class FeedSelfHealingService:
    """
    EN: Probes candidate fallback endpoints—including normalized tickers without exchange suffixes
        like .DE—and returns a verified fallback_url when reachable.
    DE: Prüft alternative Fallback-Endpunkte—inklusive normalisierter Ticker ohne Börsen-Suffix
        wie .DE—und liefert bei Erreichbarkeit eine geprüfte fallback_url.
    """

    def __init__(self, timeout_sec: float = 10.0) -> None:
        self.timeout_sec = timeout_sec

    @staticmethod
    def _normalize_ticker_variants(ticker: str) -> List[str]:
        """
        EN: Returns ordered ticker variants (raw symbol and base symbol without exchange suffix).
        DE: Liefert sortierte Ticker-Varianten (Original-Symbol und Basis-Symbol ohne Börsen-Suffix).
        """
        cleaned = ticker.strip()
        if not cleaned:
            return []
        variants: List[str] = [cleaned]
        upper = cleaned.upper()
        for suffix in EXCHANGE_SUFFIXES:
            if upper.endswith(suffix):
                base = cleaned[: -len(suffix)].strip()
                if base and base not in variants:
                    variants.append(base)
                break
        if "." in cleaned:
            prefix = cleaned.split(".", 1)[0].strip()
            if prefix and prefix not in variants:
                variants.append(prefix)
        return variants

    def build_candidate_urls(self, ticker: str, feed_kind: str, failed_url: str) -> List[str]:
        """
        EN: Builds ordered fallback URLs for a failed quote or news RSS feed.
        DE: Erzeugt sortierte Fallback-URLs für einen fehlgeschlagenen Kurs- oder News-RSS-Feed.
        """
        candidates: List[str] = []
        variants = self._normalize_ticker_variants(ticker)

        if feed_kind == "news_rss" and variants:
            primary_sym = variants[0]
            query = quote_plus(f"{primary_sym} stock OR shares OR market")
            candidates.append(f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en")
        elif feed_kind == "quote" and variants:
            for sym in variants:
                enc_lower = quote_plus(sym.lower())
                enc_raw = quote_plus(sym)
                candidates.append(f"https://stooq.com/q/l/?s={enc_lower}&f=sd2t2ohlcv&h&e=csv")
                candidates.append(
                    f"https://query1.finance.yahoo.com/v8/finance/chart/{enc_raw}?interval=1d&range=5d"
                )

        deduped: List[str] = []
        seen = set()
        for u in candidates:
            if u and u != failed_url and u not in seen:
                seen.add(u)
                deduped.append(u)
        return deduped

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
                            "ticker_variants": self._normalize_ticker_variants(ticker),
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
            "ticker_variants": self._normalize_ticker_variants(ticker),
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
