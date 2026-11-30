# File: src/wirtschaft_analyzer/feeds.py
# Version: 0.2.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Quote and RSS news collectors supporting Stooq CSV and Yahoo Chart JSON with diagnostics.
# DE: Kurs- und RSS-Nachrichten-Kollektoren für Stooq CSV und Yahoo Chart JSON mit Diagnose.

from __future__ import annotations

import csv
import io
import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import List, Optional, Tuple
import httpx

from wirtschaft_analyzer.models import FeedDiagnostic, NewsEvent, QuoteTick


DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json,text/csv,application/rss+xml,application/xml,text/xml,*/*;q=0.8",
}

POSITIVE_KEYWORDS = {
    "beat", "beats", "surge", "surges", "rally", "profit", "growth",
    "upgrade", "record", "strong", "gain", "gains", "expand",
    "gewinn", "wachstum", "rekord", "anstieg", "plus",
}

NEGATIVE_KEYWORDS = {
    "miss", "misses", "drop", "drops", "plunge", "loss", "losses",
    "downgrade", "cut", "cuts", "warning", "probe", "lawsuit",
    "verlust", "rueckgang", "absturz", "warnung", "minus",
}


def score_headline_sentiment(headline: str) -> float:
    """
    EN: Computes a deterministic lexical sentiment score in [-1.0, 1.0].
    DE: Berechnet einen deterministischen lexikalischen Sentiment-Wert in [-1.0, 1.0].
    """
    normalized = (
        headline.lower()
        .replace("ä", "ae")
        .replace("ö", "oe")
        .replace("ü", "ue")
        .replace("ß", "ss")
    )
    tokens = re.findall(r"[a-z]+", normalized)
    if not tokens:
        return 0.0
    pos = sum(1 for t in tokens if t in POSITIVE_KEYWORDS)
    neg = sum(1 for t in tokens if t in NEGATIVE_KEYWORDS)
    if pos == 0 and neg == 0:
        return 0.0
    raw = (pos - neg) / float(pos + neg)
    return round(max(-1.0, min(1.0, raw)), 4)


def parse_stooq_csv(
    csv_text: str,
    ticker: str,
    raw_uri: str,
    source_id: str = "stooq_csv",
) -> Optional[QuoteTick]:
    """
    EN: Parses Stooq CSV quote output (`Symbol,Date,Time,Open,High,Low,Close,Volume`).
    DE: Parst Stooq-CSV-Kursdaten (`Symbol,Date,Time,Open,High,Low,Close,Volume`).
    """
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    for row in reader:
        close_raw = (row.get("Close") or "").strip()
        if not close_raw or close_raw.upper() in ("N/D", "NAN"):
            continue
        try:
            price = float(close_raw)
        except ValueError:
            continue

        def _opt_float(key: str) -> Optional[float]:
            val = (row.get(key) or "").strip()
            if not val or val.upper() in ("N/D", "NAN"):
                return None
            try:
                return float(val)
            except ValueError:
                return None

        now_utc = datetime.now(timezone.utc)
        return QuoteTick(
            ticker=ticker,
            source_id=source_id,
            raw_uri=raw_uri,
            price=price,
            open_price=_opt_float("Open"),
            high_price=_opt_float("High"),
            low_price=_opt_float("Low"),
            volume=_opt_float("Volume"),
            valid_time=now_utc,
            transaction_time=now_utc,
        )
    return None


def parse_yahoo_chart_json(
    json_text: str,
    ticker: str,
    raw_uri: str,
    source_id: str = "yahoo_chart_json",
) -> Optional[QuoteTick]:
    """
    EN: Parses latest quote from Yahoo Finance v8 chart JSON payload.
    DE: Parst den aktuellen Kurs aus einem Yahoo-Finance-v8-Chart-JSON.
    """
    try:
        payload = json.loads(json_text)
        result_list = payload.get("chart", {}).get("result") or []
        if not result_list:
            return None
        meta = result_list[0].get("meta") or {}
        price = meta.get("regularMarketPrice")
        if price is None:
            return None
        price_f = float(price)

        ts_raw = meta.get("regularMarketTime")
        valid_dt = (
            datetime.fromtimestamp(int(ts_raw), tz=timezone.utc)
            if ts_raw is not None
            else datetime.now(timezone.utc)
        )
        now_utc = datetime.now(timezone.utc)
        vol_raw = meta.get("regularMarketVolume")
        vol_f = float(vol_raw) if vol_raw is not None else None

        return QuoteTick(
            ticker=ticker,
            source_id=source_id,
            raw_uri=raw_uri,
            price=price_f,
            open_price=float(meta["regularMarketOpen"]) if meta.get("regularMarketOpen") is not None else None,
            high_price=float(meta["regularMarketDayHigh"]) if meta.get("regularMarketDayHigh") is not None else None,
            low_price=float(meta["regularMarketDayLow"]) if meta.get("regularMarketDayLow") is not None else None,
            volume=vol_f,
            valid_time=valid_dt,
            transaction_time=now_utc,
        )
    except Exception:
        return None


def parse_rss_headlines(
    xml_text: str,
    source_id: str = "rss_feed",
    default_ticker: Optional[str] = None,
) -> List[NewsEvent]:
    """
    EN: Extracts headlines and links from an RSS/XML news feed.
    DE: Extrahiert Schlagzeilen und Links aus einem RSS/XML-Nachrichten-Feed.
    """
    events: List[NewsEvent] = []
    now_utc = datetime.now(timezone.utc)
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return events

    for item in root.findall(".//item"):
        title_el = item.find("title")
        link_el = item.find("link")
        headline = (title_el.text or "").strip() if title_el is not None else ""
        link = (link_el.text or "").strip() if link_el is not None else "rss://item"
        if not headline:
            continue
        events.append(
            NewsEvent(
                headline=headline,
                source_id=source_id,
                raw_uri=link,
                sentiment_score=score_headline_sentiment(headline),
                matched_ticker=default_ticker,
                valid_time=now_utc,
                transaction_time=now_utc,
            )
        )
    return events


async def fetch_quote_tick_with_diag(
    ticker: str,
    quote_url: str,
    client: Optional[httpx.AsyncClient] = None,
) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
    """
    EN: Fetches and parses a quote tick from JSON or CSV while returning structured diagnostics.
    DE: Ruft einen Kursticker (JSON oder CSV) ab und liefert strukturierte Diagnosedaten.
    """
    own_client = client is None
    http = client or httpx.AsyncClient(timeout=15.0, follow_redirects=True, headers=DEFAULT_HEADERS)
    try:
        resp = await http.get(quote_url)
        status = resp.status_code
        if status != 200:
            return None, FeedDiagnostic(
                ticker=ticker,
                feed_kind="quote",
                url=quote_url,
                ok=False,
                http_status=status,
                items_parsed=0,
                error=f"HTTP {status}",
            )

        body = resp.text.strip()
        tick = parse_yahoo_chart_json(body, ticker=ticker, raw_uri=quote_url)
        if tick is None:
            tick = parse_stooq_csv(body, ticker=ticker, raw_uri=quote_url)

        if tick is None:
            return None, FeedDiagnostic(
                ticker=ticker,
                feed_kind="quote",
                url=quote_url,
                ok=False,
                http_status=status,
                items_parsed=0,
                error="Unrecognized quote payload format or empty price",
            )

        return tick, FeedDiagnostic(
            ticker=ticker,
            feed_kind="quote",
            url=quote_url,
            ok=True,
            http_status=status,
            items_parsed=1,
        )
    except Exception as exc:
        return None, FeedDiagnostic(
            ticker=ticker,
            feed_kind="quote",
            url=quote_url,
            ok=False,
            items_parsed=0,
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        if own_client:
            await http.aclose()


async def fetch_news_events_with_diag(
    news_rss_url: str,
    ticker: Optional[str] = None,
    source_id: str = "rss_feed",
    client: Optional[httpx.AsyncClient] = None,
) -> Tuple[List[NewsEvent], FeedDiagnostic]:
    """
    EN: Fetches and parses an RSS news feed while returning structured diagnostics.
    DE: Ruft einen RSS-Feed ab und parst ihn inklusive strukturierter Diagnosedaten.
    """
    label = ticker or "MARKET"
    own_client = client is None
    http = client or httpx.AsyncClient(timeout=15.0, follow_redirects=True, headers=DEFAULT_HEADERS)
    try:
        resp = await http.get(news_rss_url)
        status = resp.status_code
        if status != 200:
            return [], FeedDiagnostic(
                ticker=label,
                feed_kind="news_rss",
                url=news_rss_url,
                ok=False,
                http_status=status,
                items_parsed=0,
                error=f"HTTP {status}",
            )
        events = parse_rss_headlines(resp.text, source_id=source_id, default_ticker=ticker)
        return events, FeedDiagnostic(
            ticker=label,
            feed_kind="news_rss",
            url=news_rss_url,
            ok=len(events) > 0,
            http_status=status,
            items_parsed=len(events),
            error=None if events else "Parsed 0 RSS items",
        )
    except Exception as exc:
        return [], FeedDiagnostic(
            ticker=label,
            feed_kind="news_rss",
            url=news_rss_url,
            ok=False,
            items_parsed=0,
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        if own_client:
            await http.aclose()
