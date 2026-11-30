# File: src/wirtschaft_analyzer/feeds.py
# Version: 0.1.1 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Deterministic quote and RSS news collectors with bilingual sentiment scoring.
# DE: Deterministische Kurs- und RSS-Nachrichten-Kollektoren mit zweisprachigem Sentiment-Scoring.

from __future__ import annotations

import csv
import io
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import List, Optional
import httpx

from wirtschaft_analyzer.models import NewsEvent, QuoteTick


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
    normalized = headline.lower().replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss")
    tokens = re.findall(r"[a-z]+", normalized)
    if not tokens:
        return 0.0
    pos = sum(1 for t in tokens if t in POSITIVE_KEYWORDS)
    neg = sum(1 for t in tokens if t in NEGATIVE_KEYWORDS)
    if pos == 0 and neg == 0:
        return 0.0
    raw = (pos - neg) / float(pos + neg)
    return round(max(-1.0, min(1.0, raw)), 4)


def parse_stooq_csv(csv_text: str, ticker: str, raw_uri: str, source_id: str = "stooq_csv") -> Optional[QuoteTick]:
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


def parse_rss_headlines(xml_text: str, source_id: str = "rss_feed", default_ticker: Optional[str] = None) -> List[NewsEvent]:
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


async def fetch_quote_tick(ticker: str, quote_url: str, client: Optional[httpx.AsyncClient] = None) -> Optional[QuoteTick]:
    """
    EN: Asynchronously fetches and parses a live quote tick.
    DE: Ruft einen aktuellen Kursticker asynchron ab und parst ihn.
    """
    own_client = client is None
    http = client or httpx.AsyncClient(timeout=15.0, follow_redirects=True)
    try:
        resp = await http.get(quote_url)
        resp.raise_for_status()
        return parse_stooq_csv(resp.text, ticker=ticker, raw_uri=quote_url)
    except Exception:
        return None
    finally:
        if own_client:
            await http.aclose()


async def fetch_news_events(
    news_rss_url: str,
    ticker: Optional[str] = None,
    source_id: str = "rss_feed",
    client: Optional[httpx.AsyncClient] = None,
) -> List[NewsEvent]:
    """
    EN: Asynchronously fetches and parses an RSS news feed.
    DE: Ruft einen RSS-Nachrichten-Feed asynchron ab und parst ihn.
    """
    own_client = client is None
    http = client or httpx.AsyncClient(timeout=15.0, follow_redirects=True)
    try:
        resp = await http.get(news_rss_url)
        resp.raise_for_status()
        return parse_rss_headlines(resp.text, source_id=source_id, default_ticker=ticker)
    except Exception:
        return []
    finally:
        if own_client:
            await http.aclose()
