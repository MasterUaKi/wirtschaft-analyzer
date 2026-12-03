# File: src/wirtschaft_analyzer/historical_news.py
# Version: 0.3.12 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Concurrent date-windowed historical RSS news collector supporting hourly, daily, monthly, and yearly depth.
# DE: Paralleler Zeitfenster-Sammler für historische RSS-Nachrichten (stündlich, täglich, monatlich, jährlich).

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import sqlite3
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
import httpx

from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config

POSITIVE_TOKENS = {
    "beat", "beats", "surge", "surges", "rally", "rallies", "growth", "profit", "upgrade", "upgraded",
    "record", "strong", "gain", "gains", "bullish", "outperform", "raise", "raises", "boom", "expansion",
    "gewinn", "wachstum", "anstieg", "rekord", "stark", "kaufempfehlung", "positiv", "steigt", "zulegen",
}

NEGATIVE_TOKENS = {
    "miss", "misses", "drop", "drops", "fall", "falls", "plunge", "plunges", "loss", "losses", "downgrade",
    "downgraded", "weak", "cut", "cuts", "warning", "lawsuit", "fine", "probe", "bearish", "underperform",
    "verlust", "rueckgang", "rückgang", "einbruch", "schwach", "warnung", "klage", "strafe", "faellt", "fällt",
}


@dataclass(frozen=True)
class HistoricalNewsItem:
    """
    EN: Single timestamped historical news headline stored with valid_time (`published_at`).
    DE: Einzelne historische Nachrichtenschlagzeile mit exaktem Ereigniszeitpunkt (`published_at`).
    """

    headline_hash: str
    ticker: str
    published_at: str  # ISO-8601 UTC
    title: str
    source_name: str
    link: str
    sentiment_score: float


def _resolve_network_workers(config_path: str | Path, explicit_workers: Optional[int]) -> int:
    if explicit_workers is not None:
        return max(1, int(explicit_workers))
    p = Path(config_path)
    if p.exists():
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            ex = raw.get("execution") if isinstance(raw, dict) and isinstance(raw.get("execution"), dict) else {}
            return max(1, int(ex.get("max_concurrent_network_requests") or ex.get("worker_threads") or 5))
        except Exception:
            pass
    return 5


def score_headline_sentiment(title: str) -> float:
    words = re.findall(r"[a-zA-ZäöüÄÖÜß]+", str(title or "").lower())
    if not words:
        return 0.0
    pos = sum(1 for w in words if w in POSITIVE_TOKENS)
    neg = sum(1 for w in words if w in NEGATIVE_TOKENS)
    if pos == 0 and neg == 0:
        return 0.0
    raw = (pos - neg) / max(1, pos + neg)
    return round(max(-1.0, min(1.0, raw)), 4)


def make_headline_hash(ticker: str, title: str, published_day: str) -> str:
    norm = re.sub(r"\s+", " ", str(title or "").strip().lower())
    payload = f"{ticker.upper()}|{published_day[:10]}|{norm}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:24]


def iter_date_windows(start_date: date, end_date: date, window_days: int = 7) -> List[Tuple[date, date]]:
    if end_date < start_date:
        return []
    step = max(1, int(window_days))
    windows: List[Tuple[date, date]] = []
    cur = start_date
    while cur <= end_date:
        win_end = min(end_date, cur + timedelta(days=step - 1))
        windows.append((cur, win_end))
        cur = win_end + timedelta(days=1)
    return windows


def parse_google_news_rss_items(
    ticker: str,
    xml_text: str,
    *,
    min_date: Optional[date] = None,
    max_date: Optional[date] = None,
    min_dt: Optional[datetime] = None,
    max_dt: Optional[datetime] = None,
) -> List[HistoricalNewsItem]:
    if not xml_text or "<item>" not in xml_text:
        return []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []

    t_up = ticker.upper()
    items_by_hash: Dict[str, HistoricalNewsItem] = {}
    for item_el in root.findall(".//item"):
        raw_title = (item_el.findtext("title") or "").strip()
        raw_pub = (item_el.findtext("pubDate") or "").strip()
        raw_link = (item_el.findtext("link") or "").strip()
        source_el = item_el.find("source")
        src_name = (source_el.text or "").strip() if source_el is not None and source_el.text else "GoogleNewsRSS"
        if not raw_title or not raw_pub:
            continue

        try:
            dt_pub = parsedate_to_datetime(raw_pub)
            if dt_pub.tzinfo is None:
                dt_pub = dt_pub.replace(tzinfo=timezone.utc)
            else:
                dt_pub = dt_pub.astimezone(timezone.utc)
        except Exception:
            continue

        pub_day = dt_pub.date()
        if min_date is not None and pub_day < min_date:
            continue
        if max_date is not None and pub_day > max_date:
            continue
        if min_dt is not None and dt_pub < min_dt:
            continue
        if max_dt is not None and dt_pub > max_dt:
            continue

        h_id = make_headline_hash(t_up, raw_title, pub_day.isoformat())
        items_by_hash[h_id] = HistoricalNewsItem(
            headline_hash=h_id,
            ticker=t_up,
            published_at=dt_pub.isoformat(),
            title=raw_title,
            source_name=src_name,
            link=raw_link,
            sentiment_score=score_headline_sentiment(raw_title),
        )

    return sorted(items_by_hash.values(), key=lambda x: x.published_at)


class HistoricalNewsCache:
    """
    EN: SQLite persistence for historical news headlines with strict `published_at <= as_of_dt` queries.
    DE: SQLite-Speicher für historische Schlagzeilen mit strikter `published_at <= as_of_dt`-Abfrage.
    """

    def __init__(self, db_path: Path | str = "data/historical_cache/news.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path))
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS historical_news (
                headline_hash TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                published_at TEXT NOT NULL,
                title TEXT NOT NULL,
                source_name TEXT NOT NULL DEFAULT 'GoogleNewsRSS',
                link TEXT NOT NULL DEFAULT '',
                sentiment_score REAL NOT NULL DEFAULT 0.0,
                cached_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_hist_news_ticker_pub ON historical_news(ticker, published_at);
            """
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def upsert_items(self, items: Sequence[HistoricalNewsItem]) -> int:
        if not items:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        rows = [
            (
                it.headline_hash,
                it.ticker.upper(),
                it.published_at,
                it.title,
                it.source_name,
                it.link,
                float(it.sentiment_score),
                now_iso,
            )
            for it in items
        ]
        self.conn.executemany(
            """
            INSERT INTO historical_news (
                headline_hash, ticker, published_at, title, source_name, link, sentiment_score, cached_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(headline_hash) DO UPDATE SET
                sentiment_score=excluded.sentiment_score,
                cached_at=excluded.cached_at
            """,
            rows,
        )
        self.conn.commit()
        return len(rows)

    def get_headlines_up_to(
        self,
        ticker: str,
        *,
        as_of_dt: datetime,
        lookback_days: int = 7,
        lookback_seconds: Optional[int] = None,
    ) -> List[HistoricalNewsItem]:
        end_utc = as_of_dt.astimezone(timezone.utc) if as_of_dt.tzinfo else as_of_dt.replace(tzinfo=timezone.utc)
        if lookback_seconds is not None:
            start_utc = end_utc - timedelta(seconds=max(60, int(lookback_seconds)))
        else:
            start_utc = end_utc - timedelta(days=max(1, int(lookback_days)))
        cur = self.conn.execute(
            """
            SELECT * FROM historical_news
            WHERE ticker = ? AND published_at >= ? AND published_at <= ?
            ORDER BY published_at ASC
            """,
            (ticker.upper(), start_utc.isoformat(), end_utc.isoformat()),
        )
        return [
            HistoricalNewsItem(
                headline_hash=str(r["headline_hash"]),
                ticker=str(r["ticker"]),
                published_at=str(r["published_at"]),
                title=str(r["title"]),
                source_name=str(r["source_name"]),
                link=str(r["link"]),
                sentiment_score=float(r["sentiment_score"]),
            )
            for r in cur.fetchall()
        ]

    def count_for_ticker(self, ticker: str) -> int:
        cur = self.conn.execute("SELECT COUNT(*) AS cnt FROM historical_news WHERE ticker = ?", (ticker.upper(),))
        row = cur.fetchone()
        return int(row["cnt"]) if row else 0


class HistoricalNewsCollector:
    """
    EN: Concurrently queries date-filtered Google News RSS endpoints across configured depth windows.
    DE: Fragt datumsgefilterte Google-News-RSS-Endpunkte parallel über konfigurierte Tiefenfenster ab.
    """

    def __init__(
        self,
        cache: HistoricalNewsCache,
        *,
        client: Optional[httpx.AsyncClient] = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.cache = cache
        self._external_client = client
        self.timeout_seconds = float(timeout_seconds)

    @staticmethod
    def build_google_news_window_url(
        query_term: str,
        *,
        window_start: date,
        window_end: date,
        is_german: bool = False,
    ) -> str:
        after_str = (window_start - timedelta(days=1)).isoformat()
        before_str = (window_end + timedelta(days=1)).isoformat()
        full_q = f"{query_term} after:{after_str} before:{before_str}"
        encoded_q = urllib.parse.quote_plus(full_q)
        if is_german:
            return f"https://news.google.com/rss/search?q={encoded_q}&hl=de&gl=DE&ceid=DE:de"
        return f"https://news.google.com/rss/search?q={encoded_q}&hl=en-US&gl=US&ceid=US:en"

    async def collect_ticker_news_history(
        self,
        ticker: str,
        *,
        query_term: str,
        start_date: date,
        end_date: date,
        window_days: int = 7,
        min_dt: Optional[datetime] = None,
        max_dt: Optional[datetime] = None,
        max_workers: int = 5,
        on_window_progress: Optional[Callable[[int, int], None]] = None,
    ) -> int:
        t_up = ticker.upper()
        is_de = t_up.endswith(".DE")
        windows = iter_date_windows(start_date, end_date, window_days=window_days)
        headers = {"User-Agent": "Mozilla/5.0 (compatible; WirtschaftAnalyzer/0.3.12)"}
        owns_client = self._external_client is None
        client = self._external_client or httpx.AsyncClient(timeout=self.timeout_seconds, headers=headers)

        sem = asyncio.Semaphore(max(1, int(max_workers)))
        total_wins = len(windows)
        done_wins = [0]
        total_upserted = [0]

        async def _fetch_window(w_start: date, w_end: date) -> None:
            url = self.build_google_news_window_url(
                query_term, window_start=w_start, window_end=w_end, is_german=is_de
            )
            items: List[HistoricalNewsItem] = []
            async with sem:
                try:
                    resp = await client.get(url)
                    if resp.status_code == 200:
                        items = parse_google_news_rss_items(
                            t_up, resp.text, min_date=w_start, max_date=w_end, min_dt=min_dt, max_dt=max_dt
                        )
                except Exception:
                    items = []
            if items:
                total_upserted[0] += self.cache.upsert_items(items)
            done_wins[0] += 1
            if on_window_progress is not None:
                on_window_progress(done_wins[0], total_wins)

        try:
            await asyncio.gather(*(_fetch_window(ws, we) for ws, we in windows))
        finally:
            if owns_client:
                await client.aclose()

        return total_upserted[0]

    async def collect_for_depth(
        self,
        ticker_queries: Dict[str, str],
        *,
        depth_spec: Optional[str | int | Dict[str, Any] | HistoricalDepthSpec] = None,
        config_path: str | Path = "config/strategy_and_retrospective.json",
        reference_time: Optional[datetime] = None,
        max_workers: Optional[int] = None,
        on_progress: Optional[Callable[[int, int, str, int, int], None]] = None,
    ) -> Dict[str, int]:
        win = load_historical_depth_config(
            config_path=config_path,
            depth_override=depth_spec,
            reference_time=reference_time,
        )
        workers = _resolve_network_workers(config_path, max_workers)
        use_exact_dt = win.spec.unit == "hour"
        summary: Dict[str, int] = {}
        items_list = list(ticker_queries.items())
        total_tickers = len(items_list)
        for t_idx, (ticker, q_term) in enumerate(items_list, start=1):
            t_up = ticker.upper()
            cnt = await self.collect_ticker_news_history(
                t_up,
                query_term=q_term,
                start_date=win.start_date,
                end_date=win.end_date,
                window_days=win.spec.news_window_days,
                min_dt=win.start_dt if use_exact_dt else None,
                max_dt=win.end_dt if use_exact_dt else None,
                max_workers=workers,
                on_window_progress=(
                    (lambda w_i, w_tot, ti=t_idx, tk=t_up: on_progress(ti, total_tickers, tk, w_i, w_tot))
                    if on_progress is not None
                    else None
                ),
            )
            summary[t_up] = cnt
        return summary
