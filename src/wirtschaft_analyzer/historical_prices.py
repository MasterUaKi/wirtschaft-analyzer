# File: src/wirtschaft_analyzer/historical_prices.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Historical daily OHLCV quote collector and SQLite cache (Stooq CSV + Yahoo Finance JSON fallback).
# DE: Historischer Tageskurs-Sammler (OHLCV) und SQLite-Cache (Stooq-CSV + Yahoo-Finance-JSON-Fallback).

from __future__ import annotations

import csv
import io
import json
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
import httpx


@dataclass(frozen=True)
class HistoricalPriceBar:
    """
    EN: Single daily OHLCV price bar for an equity ticker.
    DE: Einzelne tägliche OHLCV-Kurskerze für einen Aktientitel.
    """

    ticker: str
    bar_date: str  # YYYY-MM-DD
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float = 0.0
    source: str = "stooq_csv"


def to_stooq_symbol(ticker: str) -> str:
    cleaned = str(ticker or "").strip().lower()
    if "." in cleaned:
        return cleaned
    return f"{cleaned}.us"


def to_yahoo_symbol(ticker: str) -> str:
    cleaned = str(ticker or "").strip().upper()
    if cleaned.endswith(".US"):
        return cleaned[:-3]
    return cleaned


def parse_stooq_historical_csv(ticker: str, csv_text: str) -> List[HistoricalPriceBar]:
    """
    EN: Parses Stooq historical daily CSV (`Date,Open,High,Low,Close,Volume`) into sorted price bars.
    DE: Parst historische Stooq-Tagesdaten im CSV-Format in sortierte Kurskerzen.
    """
    bars: List[HistoricalPriceBar] = []
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    for row in reader:
        raw_date = str(row.get("Date") or row.get("Data") or "").strip()
        raw_close = str(row.get("Close") or row.get("Zamkniecie") or "").strip()
        if not raw_date or not raw_close or raw_close.lower() == "null":
            continue
        try:
            date.fromisoformat(raw_date[:10])
            close_val = float(raw_close)
            open_val = float(row.get("Open") or close_val)
            high_val = float(row.get("High") or close_val)
            low_val = float(row.get("Low") or close_val)
            vol_val = float(row.get("Volume") or 0.0)
        except (TypeError, ValueError):
            continue
        if close_val <= 0.0:
            continue
        bars.append(
            HistoricalPriceBar(
                ticker=ticker.upper(),
                bar_date=raw_date[:10],
                open_price=round(open_val, 6),
                high_price=round(high_val, 6),
                low_price=round(low_val, 6),
                close_price=round(close_val, 6),
                volume=round(vol_val, 2),
                source="stooq_csv",
            )
        )
    bars.sort(key=lambda b: b.bar_date)
    return bars


def parse_yahoo_historical_json(ticker: str, payload: Dict[str, Any]) -> List[HistoricalPriceBar]:
    """
    EN: Parses Yahoo Finance v8 chart JSON response (`interval=1d`) into sorted daily OHLCV bars.
    DE: Parst eine Yahoo-Finance-v8-Chart-JSON-Antwort (`interval=1d`) in sortierte OHLCV-Kerzen.
    """
    chart = payload.get("chart") if isinstance(payload, dict) else None
    results = chart.get("result") if isinstance(chart, dict) else None
    if not isinstance(results, list) or not results:
        return []

    first = results[0] if isinstance(results[0], dict) else {}
    timestamps = first.get("timestamp") or []
    indicators = first.get("indicators") if isinstance(first.get("indicators"), dict) else {}
    quotes_list = indicators.get("quote") if isinstance(indicators.get("quote"), list) else []
    quote = quotes_list[0] if quotes_list and isinstance(quotes_list[0], dict) else {}

    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    volumes = quote.get("volume") or []

    bars_by_date: Dict[str, HistoricalPriceBar] = {}
    for idx, ts in enumerate(timestamps):
        if ts is None or idx >= len(closes) or closes[idx] is None:
            continue
        try:
            dt_utc = datetime.fromtimestamp(int(ts), tz=timezone.utc)
            day_str = dt_utc.date().isoformat()
            c_val = float(closes[idx])
            if c_val <= 0.0:
                continue
            o_val = float(opens[idx]) if idx < len(opens) and opens[idx] is not None else c_val
            h_val = float(highs[idx]) if idx < len(highs) and highs[idx] is not None else c_val
            l_val = float(lows[idx]) if idx < len(lows) and lows[idx] is not None else c_val
            v_val = float(volumes[idx]) if idx < len(volumes) and volumes[idx] is not None else 0.0
        except (TypeError, ValueError, OSError):
            continue

        bars_by_date[day_str] = HistoricalPriceBar(
            ticker=ticker.upper(),
            bar_date=day_str,
            open_price=round(o_val, 6),
            high_price=round(h_val, 6),
            low_price=round(l_val, 6),
            close_price=round(c_val, 6),
            volume=round(v_val, 2),
            source="yahoo_chart_json",
        )

    return [bars_by_date[k] for k in sorted(bars_by_date.keys())]


class HistoricalPriceCache:
    """
    EN: SQLite-backed store for historical daily OHLCV bars enabling fast offline Bitemporal Replay.
    DE: SQLite-Speicher für historische Tageskurse zur schnellen Offline-Simulation (Bitemporal Replay).
    """

    def __init__(self, db_path: Path | str = "data/historical_cache/prices.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path))
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS daily_bars (
                ticker TEXT NOT NULL,
                bar_date TEXT NOT NULL,
                open_price REAL NOT NULL,
                high_price REAL NOT NULL,
                low_price REAL NOT NULL,
                close_price REAL NOT NULL,
                volume REAL NOT NULL DEFAULT 0.0,
                source TEXT NOT NULL DEFAULT 'stooq_csv',
                fetched_at TEXT NOT NULL,
                PRIMARY KEY (ticker, bar_date)
            );
            CREATE INDEX IF NOT EXISTS idx_daily_bars_date ON daily_bars(bar_date);
            """
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def upsert_bars(self, bars: Sequence[HistoricalPriceBar]) -> int:
        if not bars:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        rows = [
            (
                b.ticker.upper(),
                b.bar_date,
                float(b.open_price),
                float(b.high_price),
                float(b.low_price),
                float(b.close_price),
                float(b.volume),
                b.source,
                now_iso,
            )
            for b in bars
        ]
        self.conn.executemany(
            """
            INSERT INTO daily_bars (
                ticker, bar_date, open_price, high_price, low_price, close_price, volume, source, fetched_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ticker, bar_date) DO UPDATE SET
                open_price=excluded.open_price,
                high_price=excluded.high_price,
                low_price=excluded.low_price,
                close_price=excluded.close_price,
                volume=excluded.volume,
                source=excluded.source,
                fetched_at=excluded.fetched_at
            """,
            rows,
        )
        self.conn.commit()
        return len(rows)

    def get_bars(
        self,
        ticker: str,
        *,
        start_date: Optional[date | str] = None,
        end_date: Optional[date | str] = None,
    ) -> List[HistoricalPriceBar]:
        clauses = ["ticker = ?"]
        params: List[Any] = [ticker.upper()]
        if start_date is not None:
            s_str = start_date.isoformat() if isinstance(start_date, date) else str(start_date)[:10]
            clauses.append("bar_date >= ?")
            params.append(s_str)
        if end_date is not None:
            e_str = end_date.isoformat() if isinstance(end_date, date) else str(end_date)[:10]
            clauses.append("bar_date <= ?")
            params.append(e_str)

        sql = f"SELECT * FROM daily_bars WHERE {' AND '.join(clauses)} ORDER BY bar_date ASC"
        cur = self.conn.execute(sql, params)
        return [
            HistoricalPriceBar(
                ticker=str(r["ticker"]),
                bar_date=str(r["bar_date"]),
                open_price=float(r["open_price"]),
                high_price=float(r["high_price"]),
                low_price=float(r["low_price"]),
                close_price=float(r["close_price"]),
                volume=float(r["volume"]),
                source=str(r["source"]),
            )
            for r in cur.fetchall()
        ]

    def get_bar_on_or_before(self, ticker: str, as_of_date: date | str) -> Optional[HistoricalPriceBar]:
        """
        EN: Returns the latest available bar on or before `as_of_date` (strictly prevents look-ahead bias).
        DE: Liefert die letzte verfügbare Kerze am oder vor `as_of_date` (verhindert Look-Ahead-Bias).
        """
        d_str = as_of_date.isoformat() if isinstance(as_of_date, date) else str(as_of_date)[:10]
        cur = self.conn.execute(
            "SELECT * FROM daily_bars WHERE ticker = ? AND bar_date <= ? ORDER BY bar_date DESC LIMIT 1",
            (ticker.upper(), d_str),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return HistoricalPriceBar(
            ticker=str(row["ticker"]),
            bar_date=str(row["bar_date"]),
            open_price=float(row["open_price"]),
            high_price=float(row["high_price"]),
            low_price=float(row["low_price"]),
            close_price=float(row["close_price"]),
            volume=float(row["volume"]),
            source=str(row["source"]),
        )

    def list_trading_dates(
        self,
        tickers: Sequence[str],
        *,
        start_date: date | str,
        end_date: date | str,
    ) -> List[str]:
        if not tickers:
            return []
        s_str = start_date.isoformat() if isinstance(start_date, date) else str(start_date)[:10]
        e_str = end_date.isoformat() if isinstance(end_date, date) else str(end_date)[:10]
        norm_tickers = [t.upper() for t in tickers]
        placeholders = ",".join("?" for _ in norm_tickers)
        sql = (
            f"SELECT DISTINCT bar_date FROM daily_bars "
            f"WHERE ticker IN ({placeholders}) AND bar_date >= ? AND bar_date <= ? "
            f"ORDER BY bar_date ASC"
        )
        cur = self.conn.execute(sql, [*norm_tickers, s_str, e_str])
        return [str(r["bar_date"]) for r in cur.fetchall()]


class HistoricalPriceCollector:
    """
    EN: Downloads historical daily quotes from Stooq CSV (with Yahoo Finance JSON fallback)
        and populates HistoricalPriceCache.
    DE: Lädt historische Tageskurse von Stooq CSV (mit Yahoo-Finance-JSON-Fallback)
        und befüllt HistoricalPriceCache.
    """

    def __init__(
        self,
        cache: HistoricalPriceCache,
        *,
        client: Optional[httpx.AsyncClient] = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.cache = cache
        self._external_client = client
        self.timeout_seconds = float(timeout_seconds)

    async def fetch_ticker_history(
        self,
        ticker: str,
        *,
        start_date: date,
        end_date: date,
        force_refresh: bool = False,
    ) -> List[HistoricalPriceBar]:
        t_up = ticker.upper()
        if not force_refresh:
            cached = self.cache.get_bars(t_up, start_date=start_date, end_date=end_date)
            expected_days = max(1, (end_date - start_date).days)
            if len(cached) >= max(1, int(expected_days * 0.55)):
                return cached

        stooq_sym = to_stooq_symbol(t_up)
        d1 = start_date.strftime("%Y%m%d")
        d2 = end_date.strftime("%Y%m%d")
        stooq_url = f"https://stooq.com/q/d/l/?s={stooq_sym}&d1={d1}&d2={d2}&i=d"

        yahoo_sym = to_yahoo_symbol(t_up)
        p1 = int(datetime.combine(start_date, time.min, tzinfo=timezone.utc).timestamp())
        p2 = int(datetime.combine(end_date, time.max, tzinfo=timezone.utc).timestamp())
        yahoo_url = (
            f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_sym}"
            f"?period1={p1}&period2={p2}&interval=1d"
        )

        headers = {"User-Agent": "Mozilla/5.0 (compatible; WirtschaftAnalyzer/0.3.6)"}
        owns_client = self._external_client is None
        client = self._external_client or httpx.AsyncClient(timeout=self.timeout_seconds, headers=headers)

        bars: List[HistoricalPriceBar] = []
        try:
            try:
                resp = await client.get(stooq_url)
                if resp.status_code == 200 and "Date" in resp.text:
                    bars = parse_stooq_historical_csv(t_up, resp.text)
            except Exception:
                bars = []

            if not bars:
                try:
                    y_resp = await client.get(yahoo_url)
                    if y_resp.status_code == 200:
                        bars = parse_yahoo_historical_json(t_up, y_resp.json())
                except Exception:
                    bars = []
        finally:
            if owns_client:
                await client.aclose()

        if bars:
            self.cache.upsert_bars(bars)
        return self.cache.get_bars(t_up, start_date=start_date, end_date=end_date)

    async def sync_watchlist_history(
        self,
        tickers: Sequence[str],
        *,
        start_date: date,
        end_date: date,
        force_refresh: bool = False,
    ) -> Dict[str, int]:
        summary: Dict[str, int] = {}
        for ticker in tickers:
            bars = await self.fetch_ticker_history(
                ticker,
                start_date=start_date,
                end_date=end_date,
                force_refresh=force_refresh,
            )
            summary[ticker.upper()] = len(bars)
        return summary
