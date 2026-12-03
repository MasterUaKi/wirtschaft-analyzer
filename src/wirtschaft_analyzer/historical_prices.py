# File: src/wirtschaft_analyzer/historical_prices.py
# Version: 0.3.12 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Concurrent historical OHLCV quote collector and SQLite cache supporting hourly, daily, monthly, and yearly depth.
# DE: Paralleler historischer OHLCV-Kurs-Sammler und SQLite-Cache für stündliche, tägliche, monatliche und jährliche Tiefe.

from __future__ import annotations

import asyncio
import csv
import io
import json
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence
import httpx

from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config


@dataclass(frozen=True)
class HistoricalPriceBar:
    """
    EN: Single OHLCV price bar (daily YYYY-MM-DD or intraday ISO-8601 UTC timestamp).
    DE: Einzelne OHLCV-Kurskerze (täglich YYYY-MM-DD oder untertägiger ISO-8601-UTC-Zeitstempel).
    """

    ticker: str
    bar_date: str
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float = 0.0
    source: str = "stooq_csv"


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


def parse_yahoo_historical_json(
    ticker: str,
    payload: Dict[str, Any],
    *,
    intraday: bool = False,
) -> List[HistoricalPriceBar]:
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

    bars_by_key: Dict[str, HistoricalPriceBar] = {}
    for idx, ts in enumerate(timestamps):
        if ts is None or idx >= len(closes) or closes[idx] is None:
            continue
        try:
            dt_utc = datetime.fromtimestamp(int(ts), tz=timezone.utc)
            bar_key = dt_utc.isoformat() if intraday else dt_utc.date().isoformat()
            c_val = float(closes[idx])
            if c_val <= 0.0:
                continue
            o_val = float(opens[idx]) if idx < len(opens) and opens[idx] is not None else c_val
            h_val = float(highs[idx]) if idx < len(highs) and highs[idx] is not None else c_val
            l_val = float(lows[idx]) if idx < len(lows) and lows[idx] is not None else c_val
            v_val = float(volumes[idx]) if idx < len(volumes) and volumes[idx] is not None else 0.0
        except (TypeError, ValueError, OSError):
            continue

        bars_by_key[bar_key] = HistoricalPriceBar(
            ticker=ticker.upper(),
            bar_date=bar_key,
            open_price=round(o_val, 6),
            high_price=round(h_val, 6),
            low_price=round(l_val, 6),
            close_price=round(c_val, 6),
            volume=round(v_val, 2),
            source="yahoo_chart_json",
        )

    return [bars_by_key[k] for k in sorted(bars_by_key.keys())]


class HistoricalPriceCache:
    """
    EN: SQLite-backed store for historical OHLCV bars enabling fast offline Bitemporal Replay.
    DE: SQLite-Speicher für historische Kurskerzen zur schnellen Offline-Simulation (Bitemporal Replay).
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
        start_date: Optional[date | datetime | str] = None,
        end_date: Optional[date | datetime | str] = None,
    ) -> List[HistoricalPriceBar]:
        clauses = ["ticker = ?"]
        params: List[Any] = [ticker.upper()]
        if start_date is not None:
            s_str = start_date.isoformat() if isinstance(start_date, (date, datetime)) else str(start_date)
            clauses.append("bar_date >= ?")
            params.append(s_str)
        if end_date is not None:
            e_str = end_date.isoformat() if isinstance(end_date, (date, datetime)) else str(end_date)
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

    def get_bar_on_or_before(self, ticker: str, as_of_date: date | datetime | str) -> Optional[HistoricalPriceBar]:
        d_str = as_of_date.isoformat() if isinstance(as_of_date, (date, datetime)) else str(as_of_date)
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
        start_date: date | datetime | str,
        end_date: date | datetime | str,
    ) -> List[str]:
        if not tickers:
            return []
        s_str = start_date.isoformat() if isinstance(start_date, (date, datetime)) else str(start_date)
        e_str = end_date.isoformat() if isinstance(end_date, (date, datetime)) else str(end_date)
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
    EN: Concurrently downloads historical quotes from Stooq CSV or Yahoo Finance JSON across configured depth windows.
    DE: Lädt historische Kurse parallel von Stooq CSV oder Yahoo Finance JSON für konfigurierte Tiefenfenster.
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

    async def _download_remote_bars(
        self,
        ticker: str,
        *,
        start_date: date,
        end_date: date,
        interval: str,
        client: httpx.AsyncClient,
    ) -> List[HistoricalPriceBar]:
        t_up = ticker.upper()
        is_intraday = interval in {"1m", "2m", "5m", "15m", "30m", "60m", "1h"}
        stooq_sym = to_stooq_symbol(t_up)
        d1 = start_date.strftime("%Y%m%d")
        d2 = end_date.strftime("%Y%m%d")
        stooq_url = f"https://stooq.com/q/d/l/?s={stooq_sym}&d1={d1}&d2={d2}&i=d"

        yahoo_sym = to_yahoo_symbol(t_up)
        p1 = int(datetime.combine(start_date, time.min, tzinfo=timezone.utc).timestamp())
        p2 = int(datetime.combine(end_date, time.max, tzinfo=timezone.utc).timestamp())
        yahoo_url = (
            f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_sym}"
            f"?period1={p1}&period2={p2}&interval={interval}"
        )

        bars: List[HistoricalPriceBar] = []
        if not is_intraday:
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
                    bars = parse_yahoo_historical_json(t_up, y_resp.json(), intraday=is_intraday)
            except Exception:
                bars = []
        return bars

    async def fetch_ticker_history(
        self,
        ticker: str,
        *,
        start_date: date,
        end_date: date,
        interval: str = "1d",
        force_refresh: bool = False,
    ) -> List[HistoricalPriceBar]:
        t_up = ticker.upper()
        is_intraday = interval in {"1m", "2m", "5m", "15m", "30m", "60m", "1h"}

        if not force_refresh and not is_intraday:
            cached = self.cache.get_bars(t_up, start_date=start_date, end_date=end_date)
            expected_days = max(1, (end_date - start_date).days)
            if len(cached) >= max(1, int(expected_days * 0.55)):
                return cached

        headers = {"User-Agent": "Mozilla/5.0 (compatible; WirtschaftAnalyzer/0.3.12)"}
        owns_client = self._external_client is None
        client = self._external_client or httpx.AsyncClient(timeout=self.timeout_seconds, headers=headers)
        try:
            bars = await self._download_remote_bars(
                t_up, start_date=start_date, end_date=end_date, interval=interval, client=client
            )
        finally:
            if owns_client:
                await client.aclose()

        if bars:
            self.cache.upsert_bars(bars)
        if is_intraday:
            return bars
        return self.cache.get_bars(t_up, start_date=start_date, end_date=end_date)

    async def collect_for_depth(
        self,
        tickers: Sequence[str],
        *,
        depth_spec: Optional[str | int | Dict[str, Any] | HistoricalDepthSpec] = None,
        config_path: str | Path = "config/strategy_and_retrospective.json",
        reference_time: Optional[datetime] = None,
        force_refresh: Optional[bool] = None,
        max_workers: Optional[int] = None,
        on_progress: Optional[Callable[[int, int, str], None]] = None,
    ) -> Dict[str, int]:
        win = load_historical_depth_config(
            config_path=config_path,
            depth_override=depth_spec,
            reference_time=reference_time,
        )
        refresh = win.spec.force_refresh if force_refresh is None else bool(force_refresh)
        workers = _resolve_network_workers(config_path, max_workers)
        sem = asyncio.Semaphore(workers)
        total_tickers = len(tickers)
        completed = [0]
        summary: Dict[str, int] = {}

        headers = {"User-Agent": "Mozilla/5.0 (compatible; WirtschaftAnalyzer/0.3.12)"}
        owns_client = self._external_client is None
        client = self._external_client or httpx.AsyncClient(timeout=self.timeout_seconds, headers=headers)

        async def _worker(t_raw: str) -> None:
            t_up = t_raw.upper()
            is_intraday = win.spec.bar_interval in {"1m", "2m", "5m", "15m", "30m", "60m", "1h"}
            async with sem:
                if not refresh and not is_intraday:
                    cached = self.cache.get_bars(t_up, start_date=win.start_date, end_date=win.end_date)
                    expected_days = max(1, (win.end_date - win.start_date).days)
                    if len(cached) >= max(1, int(expected_days * 0.55)):
                        summary[t_up] = len(cached)
                        completed[0] += 1
                        if on_progress is not None:
                            on_progress(completed[0], total_tickers, t_up)
                        return

                bars = await self._download_remote_bars(
                    t_up,
                    start_date=win.start_date,
                    end_date=win.end_date,
                    interval=win.spec.bar_interval,
                    client=client,
                )
            if bars:
                self.cache.upsert_bars(bars)
            summary[t_up] = len(bars) if is_intraday else len(
                self.cache.get_bars(t_up, start_date=win.start_date, end_date=win.end_date)
            )
            completed[0] += 1
            if on_progress is not None:
                on_progress(completed[0], total_tickers, t_up)

        try:
            await asyncio.gather(*(_worker(t) for t in tickers))
        finally:
            if owns_client:
                await client.aclose()
        return summary
