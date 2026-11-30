# File: src/wirtschaft_analyzer/healing.py
# Version: 0.2.9 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Self-healing service for market quote and news RSS feeds with Stooq CSV and Yahoo Finance JSON quote parsing.
# DE: Selbstheilungsdienst für Kurs- und News-RSS-Feeds mit Parsing von Stooq-CSV und Yahoo-Finance-JSON.

from __future__ import annotations

import csv
import io
import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import quote_plus
import httpx

from wirtschaft_analyzer.feeds import DEFAULT_HEADERS
from wirtschaft_analyzer.models import FeedDiagnostic, QuoteTick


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


def _to_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip()
    if not s or s.upper() in {"N/A", "NAN", "NULL", "NONE", "-"}:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _to_int(val: Any) -> Optional[int]:
    f = _to_float(val)
    if f is None:
        return None
    return int(round(f))


def parse_stooq_csv_quote(ticker: str, url: str, text: str) -> Optional[QuoteTick]:
    """
    EN: Parses Stooq CSV quote output into a QuoteTick instance.
    DE: Parst Stooq-CSV-Kursdaten in eine QuoteTick-Instanz.
    """
    cleaned = (text or "").strip()
    if not cleaned:
        return None
    reader = csv.DictReader(io.StringIO(cleaned))
    if not reader.fieldnames:
        return None
    rows = list(reader)
    if not rows:
        return None

    # Prefer the last non-empty row with a valid Close/Price value.
    for row in reversed(rows):
        norm = {str(k or "").strip().lower(): v for k, v in row.items()}
        price = _to_float(norm.get("close") or norm.get("price") or norm.get("last"))
        if price is None or price <= 0:
            continue
        open_px = _to_float(norm.get("open"))
        high_px = _to_float(norm.get("high"))
        low_px = _to_float(norm.get("low"))
        vol = _to_int(norm.get("volume"))
        now = datetime.now(timezone.utc)
        return QuoteTick(
            ticker=ticker,
            price=price,
            open_price=open_px,
            high_price=high_px,
            low_price=low_px,
            volume=vol,
            source_id="stooq_fallback",
            raw_uri=url,
            valid_time=now,
            transaction_time=now,
        )
    return None


def parse_yahoo_chart_quote(ticker: str, url: str, text: str) -> Optional[QuoteTick]:
    """
    EN: Parses Yahoo Finance v8 chart JSON payload into a QuoteTick instance.
    DE: Parst Yahoo-Finance-v8-Chart-JSON in eine QuoteTick-Instanz.
    """
    try:
        payload = json.loads(text)
    except Exception:
        return None

    if not isinstance(payload, dict):
        return None
    chart = payload.get("chart")
    if not isinstance(chart, dict):
        return None
    results = chart.get("result")
    if not isinstance(results, list) or not results:
        return None

    item = results[0] if isinstance(results[0], dict) else {}
    meta = item.get("meta") if isinstance(item.get("meta"), dict) else {}
    indicators = item.get("indicators") if isinstance(item.get("indicators"), dict) else {}
    quotes = indicators.get("quote") if isinstance(indicators.get("quote"), list) else []
    q0 = quotes[0] if quotes and isinstance(quotes[0], dict) else {}

    closes = q0.get("close") if isinstance(q0.get("close"), list) else []
    opens = q0.get("open") if isinstance(q0.get("open"), list) else []
    highs = q0.get("high") if isinstance(q0.get("high"), list) else []
    lows = q0.get("low") if isinstance(q0.get("low"), list) else []
    vols = q0.get("volume") if isinstance(q0.get("volume"), list) else []

    last_close: Optional[float] = None
    for c in reversed(closes):
        fc = _to_float(c)
        if fc is not None and fc > 0:
            last_close = fc
            break

    price = _to_float(meta.get("regularMarketPrice"))
    if price is None or price <= 0:
        price = last_close
    if price is None or price <= 0:
        return None

    open_px = _to_float(meta.get("regularMarketOpen"))
    if open_px is None and opens:
        for o in reversed(opens):
            fo = _to_float(o)
            if fo is not None and fo > 0:
                open_px = fo
                break

    high_px = _to_float(meta.get("regularMarketDayHigh"))
    if high_px is None and highs:
        valid_h = [_to_float(h) for h in highs]
        nums_h = [x for x in valid_h if x is not None and x > 0]
        if nums_h:
            high_px = max(nums_h)

    low_px = _to_float(meta.get("regularMarketDayLow"))
    if low_px is None and lows:
        valid_l = [_to_float(l) for l in lows]
        nums_l = [x for x in valid_l if x is not None and x > 0]
        if nums_l:
            low_px = min(nums_l)

    vol = _to_int(meta.get("regularMarketVolume"))
    if vol is None and vols:
        for v in reversed(vols):
            iv = _to_int(v)
            if iv is not None and iv >= 0:
                vol = iv
                break

    ts = _to_float(meta.get("regularMarketTime"))
    valid_dt = datetime.fromtimestamp(ts, tz=timezone.utc) if ts and ts > 0 else datetime.now(timezone.utc)
    tx_dt = datetime.now(timezone.utc)

    return QuoteTick(
        ticker=ticker,
        price=price,
        open_price=open_px,
        high_price=high_px,
        low_price=low_px,
        volume=vol,
        source_id="yahoo_chart_fallback",
        raw_uri=url,
        valid_time=valid_dt,
        transaction_time=tx_dt,
    )


def parse_fallback_quote_payload(ticker: str, url: str, text: str) -> Optional[QuoteTick]:
    """
    EN: Tries Stooq CSV and Yahoo Finance chart JSON parsers on fallback response text.
    DE: Versucht Stooq-CSV- und Yahoo-Finance-JSON-Parser auf den Fallback-Inhalt anzuwenden.
    """
    stripped = (text or "").lstrip()
    if stripped.startswith("{"):
        return parse_yahoo_chart_quote(ticker=ticker, url=url, text=stripped)
    tick = parse_stooq_csv_quote(ticker=ticker, url=url, text=stripped)
    if tick is not None:
        return tick
    return parse_yahoo_chart_quote(ticker=ticker, url=url, text=stripped)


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
