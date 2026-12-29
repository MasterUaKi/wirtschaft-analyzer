# File: src/wirtschaft_analyzer/feeds.py
# Version: 0.6.2 | Release Date: 2026-12-29
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Quote and RSS/Atom news collectors supporting Stooq CSV and Yahoo Chart JSON
#     with real RSS pubDate/dc:date/Atom published parsing (fallback to now_utc, future skew
#     clamping), expanded EN/DE financial sentiment lexicon with intensifier-safe phrase and
#     negation handling, and structured FeedDiagnostic reporting.
# DE: Kurs- und RSS-/Atom-Nachrichten-Kollektoren fuer Stooq CSV und Yahoo Chart JSON
#     mit echtem RSS-pubDate-/dc:date-/Atom-published-Parsing (Fallback auf now_utc,
#     Zukunftskorrektur), erweitertem EN/DE-Finanz-Sentiment-Lexikon ohne mehrdeutige
#     stark*-Verstaerker sowie Phrasen-/Negationslogik und FeedDiagnostic-Ausgabe.

from __future__ import annotations

import csv
import email.utils
import io
import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import httpx

from wirtschaft_analyzer.models import FeedDiagnostic, NewsEvent, QuoteTick

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-29"

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json,text/csv,application/rss+xml,application/xml,text/xml,*/*;q=0.8",
}

POSITIVE_KEYWORDS = {
    # Legacy v0.2.0 terms preserved for full backward compatibility
    "beat", "beats", "surge", "surges", "rally", "profit", "growth",
    "upgrade", "record", "strong", "gain", "gains", "expand",
    "gewinn", "wachstum", "rekord", "anstieg", "plus",
    # Expanded EN financial inflections & terms
    "beating", "surged", "surging", "rallies", "rallied", "rallye",
    "soar", "soars", "soared", "soaring", "jump", "jumps", "jumped",
    "climb", "climbs", "climbed", "rise", "rises", "rose", "rising",
    "profits", "profitable", "growing", "grew",
    "upgrades", "upgraded", "outperform", "outperforms", "outperformed",
    "outperformer", "overweight", "bullish", "stronger", "gained",
    "expands", "expanding", "expansion",
    "boost", "boosts", "boosted", "rebound", "rebounds", "rebounded",
    "recover", "recovers", "recovered", "recovery",
    "buyback", "tops", "topped", "optimistic", "upbeat", "breakthrough",
    "boom", "booms", "booming", "accelerate", "accelerates", "accelerated",
    # Expanded DE financial terms & unambiguous compounds
    # Note: bare 'stark/starke/starker/starkes' intentionally excluded (intensifier in 'stark bergab').
    "steigt", "steigen", "gestiegen", "zulegt", "zulegen", "zugelegt",
    "uebertrifft", "uebertreffen", "uebertroffen",
    "erhoeht", "anhebt", "angehoben",
    "hochstufung", "kaufempfehlung", "uebergewichten",
    "erholt", "erholung", "gewinner", "aufwaerts", "aufwaertstrend", "kursplus",
    "positiv", "optimistisch",
    "rekordgewinn", "rekordumsatz", "rekordhoch",
    "gewinnanstieg", "gewinnsprung", "gewinnwachstum",
    "kursanstieg", "kurssprung", "kursgewinn",
    "umsatzwachstum", "umsatzanstieg", "umsatzplus",
    "prognoseanhebung", "dividendenerhoehung", "kurszielanhebung",
    "milliardengewinn", "aufwind", "befluegelt",
}

NEGATIVE_KEYWORDS = {
    # Legacy v0.2.0 terms preserved for full backward compatibility
    "miss", "misses", "drop", "drops", "plunge", "loss", "losses",
    "downgrade", "cut", "cuts", "warning", "probe", "lawsuit",
    "verlust", "rueckgang", "absturz", "warnung", "minus",
    # Expanded EN financial inflections & terms
    "missed", "dropped", "dropping", "plunges", "plunged", "plunging",
    "slump", "slumps", "slumped", "slumping",
    "tumble", "tumbles", "tumbled", "slide", "slides", "slid",
    "sink", "sinks", "sank", "fall", "falls", "fell", "falling",
    "decline", "declines", "declined", "declining", "selloff",
    "downgrades", "downgraded", "underperform", "underperforms", "underperformed",
    "underperformer", "underweight", "bearish", "weak", "weaker", "weakness", "cutting",
    "warn", "warns", "warned", "lawsuits", "sued",
    "fined", "fines", "penalty", "penalties", "investigation", "subpoena",
    "fraud", "recall", "recalls", "layoff", "layoffs", "tariff", "tariffs",
    "disappoint", "disappoints", "disappointed", "disappointing",
    "bankruptcy", "crash", "crashes", "crashed", "crisis", "deficit",
    "headwind", "headwinds",
    # Expanded DE financial terms & unambiguous compounds
    "faellt", "fallen", "gefallen", "sinkt", "gesunken",
    "rutscht", "abrutscht", "verliert", "verloren",
    "verfehlt", "verfehlen", "senkt", "gesenkt",
    "herabstufung", "verkaufsempfehlung", "untergewichten",
    "bergab", "abwaerts", "abwaertstrend", "verlierer",
    "talfahrt", "abverkauf", "ausverkauf", "ruecklaeufig",
    "enttaeuscht", "enttaeuschend", "enttaeuschung",
    "belastet", "druck", "schwach", "schwaecher", "schwaeche",
    "klage", "klagen", "klagewelle", "strafe", "bussgeld",
    "ermittlung", "ermittlungen", "skandal", "insolvenz", "pleite",
    "rueckruf", "rueckrufe", "abbau", "entlassungen", "stellenabbau",
    "krise", "gewinnwarnung", "gewinnrueckgang", "umsatzrueckgang",
    "absatzrueckgang", "kursverlust", "kursrutsch", "kurssturz",
    "kursrueckgang", "kurszielsenkung", "prognosesenkung",
    "dividendenkuerzung", "milliardenverlust", "jahrestief", "rekordtief",
    "verlustzone", "defizit", "einbruch", "bricht", "eingebrochen",
}

POSITIVE_PHRASES: Tuple[Tuple[str, ...], ...] = tuple(
    sorted(
        (
            tuple(p.split())
            for p in (
                "price target raised",
                "raises price target",
                "lifts price target",
                "hikes price target",
                "raises full year",
                "raises annual outlook",
                "all time high",
                "52 week high",
                "beats estimates",
                "beats expectations",
                "beats forecasts",
                "tops estimates",
                "tops expectations",
                "raises guidance",
                "lifts guidance",
                "raises outlook",
                "raises forecast",
                "boosts forecast",
                "boosts outlook",
                "dividend increase",
                "dividend hike",
                "raises dividend",
                "share buyback",
                "stock buyback",
                "buy rating",
                "strong demand",
                "record revenue",
                "record profit",
                "erhoeht prognose",
                "hebt prognose",
                "prognose angehoben",
                "ziel angehoben",
                "kursziel angehoben",
                "kursziel erhoeht",
                "besser als erwartet",
                "ueber erwartungen",
                "starkes wachstum",
                "starke zahlen",
                "starker gewinn",
                "starkes quartal",
                "starke nachfrage",
                "starkes ergebnis",
                "starkes plus",
                "stark gefragt",
                "legt zu",
                "legen zu",
                "im aufwaertstrend",
                "kurs zieht an",
            )
        ),
        key=len,
        reverse=True,
    )
)

NEGATIVE_PHRASES: Tuple[Tuple[str, ...], ...] = tuple(
    sorted(
        (
            tuple(p.split())
            for p in (
                "price target cut",
                "price target lowered",
                "cuts price target",
                "lowers price target",
                "trims price target",
                "all time low",
                "52 week low",
                "misses estimates",
                "misses expectations",
                "misses forecasts",
                "cuts guidance",
                "lowers guidance",
                "slashes guidance",
                "cuts outlook",
                "lowers outlook",
                "cuts forecast",
                "lowers forecast",
                "profit warning",
                "earnings warning",
                "dividend cut",
                "suspends dividend",
                "cuts dividend",
                "sell rating",
                "weak demand",
                "job cuts",
                "cuts jobs",
                "debt default",
                "regulatory fine",
                "antitrust probe",
                "sec investigation",
                "strong selloff",
                "strong decline",
                "strong drop",
                "strong loss",
                "strong losses",
                "strong headwinds",
                "strong selling",
                "strong pullback",
                "strong pressure",
                "heavy selling",
                "steep drop",
                "steep decline",
                "sharp drop",
                "sharp decline",
                "sharply lower",
                "falls sharply",
                "drops sharply",
                "sinks sharply",
                "senkt prognose",
                "prognose gesenkt",
                "prognose gekuerzt",
                "kursziel gesenkt",
                "schlechter als erwartet",
                "unter erwartungen",
                "streicht stellen",
                "baut stellen ab",
                "stark bergab",
                "geht bergab",
                "unter druck",
                "stark unter druck",
                "starker rueckgang",
                "starker verlust",
                "starke verluste",
                "starker einbruch",
                "stark gefallen",
                "stark gesunken",
                "stark belastet",
                "stark verloren",
                "stark ruecklaeufig",
                "auf talfahrt",
            )
        ),
        key=len,
        reverse=True,
    )
)

NEGATION_WORDS = {
    "no", "not", "never", "without",
    "kein", "keine", "keinen", "keiner", "nicht", "ohne",
}

_RSS_DATE_TAGS = ("pubdate", "published", "date", "updated")
_ATOM_DATE_TAGS = ("published", "updated", "date", "pubdate")
_MIN_VALID_YEAR = 1990

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "DEFAULT_HEADERS",
    "POSITIVE_KEYWORDS",
    "NEGATIVE_KEYWORDS",
    "POSITIVE_PHRASES",
    "NEGATIVE_PHRASES",
    "NEGATION_WORDS",
    "score_headline_sentiment",
    "parse_stooq_csv",
    "parse_yahoo_chart_json",
    "parse_rss_pubdate_to_utc",
    "parse_rss_headlines_with_stats",
    "parse_rss_headlines",
    "fetch_quote_tick_with_diag",
    "fetch_news_events_with_diag",
]


def _ensure_utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _local_tag_name(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _extract_child_text(parent: ET.Element, candidates: Tuple[str, ...]) -> Optional[str]:
    by_name: Dict[str, ET.Element] = {}
    for child in parent:
        name = _local_tag_name(child.tag).lower()
        if name not in by_name:
            by_name[name] = child
    for cand in candidates:
        el = by_name.get(cand)
        if el is None:
            continue
        txt = "".join(el.itertext()).strip()
        if txt:
            return txt
    return None


def _extract_entry_link(entry: ET.Element, *, is_atom: bool) -> str:
    fallback_href = ""
    for child in entry:
        if _local_tag_name(child.tag).lower() != "link":
            continue
        txt = (child.text or "").strip()
        if txt:
            return txt
        href = (child.attrib.get("href") or "").strip()
        if href:
            rel = (child.attrib.get("rel") or "").strip().lower()
            if not is_atom or rel in ("", "alternate"):
                return href
            if not fallback_href:
                fallback_href = href
    if fallback_href:
        return fallback_href
    guid_txt = _extract_child_text(entry, ("guid", "id"))
    return guid_txt or "rss://item"


def _parse_feed_datetime(
    raw_value: Optional[str],
    fallback_utc: datetime,
    *,
    clamp_future_to_now: bool = True,
) -> Tuple[datetime, str]:
    """
    EN: Parses RFC 2822 (RSS pubDate) or ISO-8601 (Atom/dc:date) timestamps into UTC.
        Returns (datetime_utc, status) where status is 'parsed', 'clamped_future', or 'fallback'.
    DE: Parst RFC-2822- (RSS-pubDate) oder ISO-8601-Zeitstempel (Atom/dc:date) nach UTC.
        Liefert (datetime_utc, status): 'parsed', 'clamped_future' oder 'fallback'.
    """
    if not raw_value:
        return fallback_utc, "fallback"
    cleaned = raw_value.strip()
    if not cleaned:
        return fallback_utc, "fallback"

    parsed: Optional[datetime] = None
    try:
        parsed = email.utils.parsedate_to_datetime(cleaned)
    except (TypeError, ValueError, IndexError, OverflowError):
        parsed = None

    if parsed is None:
        iso_candidate = cleaned
        if iso_candidate.endswith(("Z", "z")):
            iso_candidate = iso_candidate[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(iso_candidate)
        except ValueError:
            parsed = None

    if parsed is None:
        return fallback_utc, "fallback"

    dt_utc = parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    if dt_utc.year < _MIN_VALID_YEAR:
        return fallback_utc, "fallback"

    if clamp_future_to_now and dt_utc > fallback_utc:
        return fallback_utc, "clamped_future"
    return dt_utc, "parsed"


def parse_rss_pubdate_to_utc(
    raw_value: Optional[str],
    fallback_utc: Optional[datetime] = None,
    *,
    clamp_future_to_now: bool = True,
) -> datetime:
    """
    EN: Public helper converting an RSS pubDate or ISO-8601 feed timestamp string into UTC.
    DE: Oeffentlicher Helfer zur Umwandlung von RSS-pubDate oder ISO-8601-Zeitstempeln in UTC.
    """
    fb = _ensure_utc(fallback_utc) or datetime.now(timezone.utc)
    dt_utc, _status = _parse_feed_datetime(raw_value, fb, clamp_future_to_now=clamp_future_to_now)
    return dt_utc


def score_headline_sentiment(headline: str) -> float:
    """
    EN: Computes a deterministic lexical sentiment score in [-1.0, 1.0] supporting EN/DE
        financial inflections, unambiguous DE compounds, intensifier-safe multi-word phrases
        (e.g. 'profit warning', 'stark bergab', 'strong selloff'), and immediate negation.
    DE: Berechnet einen deterministischen lexikalischen Sentiment-Wert in [-1.0, 1.0] mit
        EN/DE-Wortformen, eindeutigen DE-Komposita, verstaerkersicheren Phrasen
        ('profit warning', 'stark bergab', 'strong selloff') und direkter Negation.
    """
    if not headline:
        return 0.0
    normalized = (
        headline.lower()
        .replace("ä", "ae")
        .replace("ö", "oe")
        .replace("ü", "ue")
        .replace("ß", "ss")
    )
    tokens = re.findall(r"[a-z0-9]+", normalized)
    if not tokens:
        return 0.0

    n_tokens = len(tokens)
    consumed = [False] * n_tokens
    pos = 0
    neg = 0

    def _apply_phrases(phrases: Tuple[Tuple[str, ...], ...], is_positive: bool) -> None:
        nonlocal pos, neg
        for phrase in phrases:
            plen = len(phrase)
            if plen > n_tokens:
                continue
            for idx in range(0, n_tokens - plen + 1):
                if any(consumed[idx : idx + plen]):
                    continue
                if tuple(tokens[idx : idx + plen]) != phrase:
                    continue
                negated = idx > 0 and tokens[idx - 1] in NEGATION_WORDS
                effective_pos = (not is_positive) if negated else is_positive
                if effective_pos:
                    pos += 1
                else:
                    neg += 1
                for j in range(idx, idx + plen):
                    consumed[j] = True

    # Phrases run first so e.g. 'profit warning', 'stark bergab', 'strong selloff'
    # are scored accurately instead of cancelling out or flipping sign.
    _apply_phrases(NEGATIVE_PHRASES, is_positive=False)
    _apply_phrases(POSITIVE_PHRASES, is_positive=True)

    for idx, tok in enumerate(tokens):
        if consumed[idx]:
            continue
        is_pos = tok in POSITIVE_KEYWORDS
        is_neg = tok in NEGATIVE_KEYWORDS
        if not is_pos and not is_neg:
            continue
        negated = idx > 0 and tokens[idx - 1] in NEGATION_WORDS
        if is_pos:
            if negated:
                neg += 1
            else:
                pos += 1
        elif is_neg:
            if negated:
                pos += 1
            else:
                neg += 1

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


def parse_rss_headlines_with_stats(
    xml_text: str,
    source_id: str = "rss_feed",
    default_ticker: Optional[str] = None,
    *,
    reference_time: Optional[datetime] = None,
    clamp_future_to_now: bool = True,
) -> Tuple[List[NewsEvent], Dict[str, Any]]:
    """
    EN: Extracts headlines, links, and real publication timestamps (RSS pubDate / dc:date /
        Atom published|updated) into NewsEvent objects (valid_time=pubDate, transaction_time=now_utc)
        along with timestamp and sentiment telemetry.
    DE: Extrahiert Schlagzeilen, Links und echte Veroeffentlichungszeiten (RSS pubDate / dc:date /
        Atom published|updated) als NewsEvent (valid_time=pubDate, transaction_time=now_utc)
        inklusive Zeitstempel- und Sentiment-Statistik.
    """
    events: List[NewsEvent] = []
    now_utc = _ensure_utc(reference_time) or datetime.now(timezone.utc)
    stats: Dict[str, Any] = {
        "feed_format": "unknown",
        "total_items": 0,
        "parsed_pubdate_count": 0,
        "clamped_future_count": 0,
        "fallback_now_count": 0,
        "zero_sentiment_count": 0,
        "positive_count": 0,
        "negative_count": 0,
        "oldest_valid_time": None,
        "newest_valid_time": None,
    }

    cleaned_xml = (xml_text or "").lstrip("\ufeff").strip()
    if not cleaned_xml:
        return events, stats
    try:
        root = ET.fromstring(cleaned_xml)
    except ET.ParseError:
        return events, stats

    rss_items = [el for el in root.iter() if _local_tag_name(el.tag).lower() == "item"]
    if rss_items:
        entries = rss_items
        is_atom = False
        stats["feed_format"] = "rss"
        date_tags = _RSS_DATE_TAGS
    else:
        entries = [el for el in root.iter() if _local_tag_name(el.tag).lower() == "entry"]
        is_atom = bool(entries)
        stats["feed_format"] = "atom" if is_atom else "unknown"
        date_tags = _ATOM_DATE_TAGS

    oldest_dt: Optional[datetime] = None
    newest_dt: Optional[datetime] = None

    for item in entries:
        headline = _extract_child_text(item, ("title",)) or ""
        if not headline:
            continue
        link = _extract_entry_link(item, is_atom=is_atom)
        raw_date = _extract_child_text(item, date_tags)
        valid_dt, dt_status = _parse_feed_datetime(
            raw_date,
            now_utc,
            clamp_future_to_now=clamp_future_to_now,
        )

        if dt_status == "parsed":
            stats["parsed_pubdate_count"] += 1
        elif dt_status == "clamped_future":
            stats["clamped_future_count"] += 1
        else:
            stats["fallback_now_count"] += 1

        if oldest_dt is None or valid_dt < oldest_dt:
            oldest_dt = valid_dt
        if newest_dt is None or valid_dt > newest_dt:
            newest_dt = valid_dt

        sent = score_headline_sentiment(headline)
        if sent == 0.0:
            stats["zero_sentiment_count"] += 1
        elif sent > 0.0:
            stats["positive_count"] += 1
        else:
            stats["negative_count"] += 1

        events.append(
            NewsEvent(
                headline=headline,
                source_id=source_id,
                raw_uri=link,
                sentiment_score=sent,
                matched_ticker=default_ticker,
                valid_time=valid_dt,
                transaction_time=now_utc,
            )
        )

    stats["total_items"] = len(events)
    stats["oldest_valid_time"] = oldest_dt.isoformat() if oldest_dt is not None else None
    stats["newest_valid_time"] = newest_dt.isoformat() if newest_dt is not None else None
    return events, stats


def parse_rss_headlines(
    xml_text: str,
    source_id: str = "rss_feed",
    default_ticker: Optional[str] = None,
    *,
    reference_time: Optional[datetime] = None,
    clamp_future_to_now: bool = True,
) -> List[NewsEvent]:
    """
    EN: Extracts headlines, links, and publication timestamps from an RSS/Atom XML feed.
    DE: Extrahiert Schlagzeilen, Links und Veroeffentlichungszeiten aus einem RSS-/Atom-Feed.
    """
    events, _stats = parse_rss_headlines_with_stats(
        xml_text,
        source_id=source_id,
        default_ticker=default_ticker,
        reference_time=reference_time,
        clamp_future_to_now=clamp_future_to_now,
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
    EN: Fetches and parses an RSS/Atom news feed while returning structured diagnostics.
    DE: Ruft einen RSS-/Atom-Feed ab und parst ihn inklusive strukturierter Diagnosedaten.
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
