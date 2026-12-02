# File: src/wirtschaft_analyzer/history_depth.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Configurable historical lookback depth parser & window resolver (hour, day, week, month, year).
# DE: Konfigurierbarer Parser und Zeitfenster-Resolver für historische Tiefe (Stunde, Tag, Woche, Monat, Jahr).

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

UNIT_ALIASES: Dict[str, str] = {
    "h": "hour",
    "hr": "hour",
    "hrs": "hour",
    "hour": "hour",
    "hours": "hour",
    "час": "hour",
    "часа": "hour",
    "часов": "hour",
    "stunde": "hour",
    "stunden": "hour",
    "d": "day",
    "day": "day",
    "days": "day",
    "день": "day",
    "дня": "day",
    "дней": "day",
    "tag": "day",
    "tage": "day",
    "w": "week",
    "wk": "week",
    "week": "week",
    "weeks": "week",
    "неделя": "week",
    "недели": "week",
    "недель": "week",
    "woche": "week",
    "wochen": "week",
    "m": "month",
    "mo": "month",
    "mon": "month",
    "month": "month",
    "months": "month",
    "месяц": "month",
    "месяца": "month",
    "месяцев": "month",
    "monat": "month",
    "monate": "month",
    "y": "year",
    "yr": "year",
    "yrs": "year",
    "year": "year",
    "years": "year",
    "год": "year",
    "года": "year",
    "лет": "year",
    "jahr": "year",
    "jahre": "year",
}

UNIT_SECONDS: Dict[str, int] = {
    "hour": 3600,
    "day": 86400,
    "week": 7 * 86400,
    "month": 30 * 86400,
    "year": 365 * 86400,
}


@dataclass(frozen=True)
class HistoricalDepthSpec:
    """
    EN: Parsed historical lookback configuration specifying duration, bar interval, and RSS window size.
    DE: Geparste Konfiguration der historischen Tiefe inklusive Kerzenintervall und RSS-Fenstergröße.
    """

    raw_spec: str
    value: int
    unit: str  # hour | day | week | month | year
    total_seconds: int
    bar_interval: str  # 5m | 1h | 1d
    news_window_days: int
    news_lookback_days: int
    force_refresh: bool = False


@dataclass(frozen=True)
class HistoricalWindow:
    """
    EN: Concrete UTC datetime and calendar date boundaries derived from HistoricalDepthSpec.
    DE: Konkrete UTC-Zeitstempel- und Datumsgrenzen abgeleitet aus HistoricalDepthSpec.
    """

    spec: HistoricalDepthSpec
    start_dt: datetime
    end_dt: datetime
    start_date: date
    end_date: date


def _build_spec(raw_label: str, value: int, unit: str, *, force_refresh: bool = False) -> HistoricalDepthSpec:
    qty = max(1, int(value))
    total_sec = qty * UNIT_SECONDS[unit]

    if unit == "hour":
        bar_interval = "5m" if qty <= 2 else "1h"
        news_window_days = 1
        news_lookback_days = max(1, (qty + 23) // 24)
    elif unit == "day":
        bar_interval = "1h" if qty <= 2 else "1d"
        news_window_days = 1 if qty <= 7 else 7
        news_lookback_days = qty
    elif unit == "week":
        bar_interval = "1d"
        news_window_days = 7
        news_lookback_days = qty * 7
    elif unit == "month":
        bar_interval = "1d"
        news_window_days = 7 if qty <= 3 else 14
        news_lookback_days = qty * 30
    else:  # year
        bar_interval = "1d"
        news_window_days = 14
        news_lookback_days = qty * 365

    return HistoricalDepthSpec(
        raw_spec=raw_label,
        value=qty,
        unit=unit,
        total_seconds=total_sec,
        bar_interval=bar_interval,
        news_window_days=news_window_days,
        news_lookback_days=news_lookback_days,
        force_refresh=force_refresh,
    )


def parse_historical_depth(spec: str | int | Dict[str, Any] | HistoricalDepthSpec) -> HistoricalDepthSpec:
    """
    EN: Parses flexible depth specifications such as '1h', '1d', '1mo', '1y', 'на час', 'на день',
        'на месяц', 'на год', or dict configs like {'value': 3, 'unit': 'month'}.
    DE: Parst flexible Tiefenangaben wie '1h', '1d', '1mo', '1y', 'на час', 'на день',
        'на месяц', 'на год' oder Dict-Konfigurationen wie {'value': 3, 'unit': 'month'}.
    """
    if isinstance(spec, HistoricalDepthSpec):
        return spec

    force_refresh = False
    if isinstance(spec, dict):
        force_refresh = bool(spec.get("force_refresh", False))
        if "value" in spec and "unit" in spec:
            unit_raw = str(spec["unit"]).strip().lower()
            norm_unit = UNIT_ALIASES.get(unit_raw)
            if norm_unit is None:
                raise ValueError(f"Unsupported historical depth unit: {spec['unit']!r}")
            qty = int(spec["value"])
            return _build_spec(f"{qty}_{norm_unit}", qty, norm_unit, force_refresh=force_refresh)
        spec = str(spec.get("depth") or "1mo")

    if isinstance(spec, int):
        return _build_spec(f"{spec}d", spec, "day", force_refresh=force_refresh)

    raw_str = str(spec or "1mo").strip()
    cleaned = re.sub(r"^(?:на|за|for|last|letzte[rn]?)\s+", "", raw_str.lower()).strip()

    match = re.match(r"^(\d+)\s*([a-zA-Zа-яА-ЯёЁäöüÄÖÜß]+)$", cleaned)
    if match:
        qty = int(match.group(1))
        unit_token = match.group(2).lower()
        norm_unit = UNIT_ALIASES.get(unit_token)
        if norm_unit is None:
            raise ValueError(f"Unsupported historical depth token: {raw_str!r}")
        return _build_spec(raw_str, qty, norm_unit, force_refresh=force_refresh)

    if cleaned in UNIT_ALIASES:
        return _build_spec(raw_str, 1, UNIT_ALIASES[cleaned], force_refresh=force_refresh)

    raise ValueError(
        f"Cannot parse historical depth {raw_str!r}. Expected forms like '1h', '1d', '1mo', '1y', 'на час', 'на месяц', 'на год'."
    )


def resolve_historical_window(
    spec: str | int | Dict[str, Any] | HistoricalDepthSpec,
    *,
    reference_time: Optional[datetime] = None,
    explicit_start_date: Optional[str | date] = None,
    explicit_end_date: Optional[str | date] = None,
) -> HistoricalWindow:
    """
    EN: Computes exact UTC start/end timestamps and calendar dates for a HistoricalDepthSpec.
    DE: Berechnet exakte UTC-Start-/Endzeitstempel und Kalenderdaten für eine HistoricalDepthSpec.
    """
    parsed = parse_historical_depth(spec)
    now_utc = (
        reference_time.astimezone(timezone.utc)
        if reference_time is not None and reference_time.tzinfo is not None
        else (reference_time.replace(tzinfo=timezone.utc) if reference_time is not None else datetime.now(timezone.utc))
    )

    if explicit_end_date:
        end_d = explicit_end_date if isinstance(explicit_end_date, date) else date.fromisoformat(str(explicit_end_date)[:10])
        end_dt = datetime(end_d.year, end_d.month, end_d.day, 23, 59, 59, tzinfo=timezone.utc)
    else:
        end_dt = now_utc
        end_d = end_dt.date()

    if explicit_start_date:
        start_d = (
            explicit_start_date
            if isinstance(explicit_start_date, date)
            else date.fromisoformat(str(explicit_start_date)[:10])
        )
        start_dt = datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=timezone.utc)
    else:
        start_dt = end_dt - timedelta(seconds=parsed.total_seconds)
        start_d = start_dt.date()

    return HistoricalWindow(
        spec=parsed,
        start_dt=start_dt,
        end_dt=end_dt,
        start_date=start_d,
        end_date=end_d,
    )


def load_historical_depth_config(
    config_path: str | Path = "config/strategy_and_retrospective.json",
    *,
    depth_override: Optional[str | int | Dict[str, Any]] = None,
    reference_time: Optional[datetime] = None,
) -> HistoricalWindow:
    """
    EN: Loads `historical_depth` from strategy JSON and resolves the active HistoricalWindow.
    DE: Lädt `historical_depth` aus der Strategie-JSON und berechnet das aktive HistoricalWindow.
    """
    cfg_file = Path(config_path)
    section: Dict[str, Any] = {}
    if cfg_file.exists():
        raw = json.loads(cfg_file.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and isinstance(raw.get("historical_depth"), dict):
            section = dict(raw["historical_depth"])

    chosen_spec: Any = depth_override if depth_override is not None else section
    parsed = parse_historical_depth(chosen_spec if chosen_spec else "1mo")
    if section.get("force_refresh") and not parsed.force_refresh:
        parsed = _build_spec(
            parsed.raw_spec,
            parsed.value,
            parsed.unit,
            force_refresh=bool(section.get("force_refresh", False)),
        )

    return resolve_historical_window(
        parsed,
        reference_time=reference_time,
        explicit_start_date=section.get("explicit_start_date") if depth_override is None else None,
        explicit_end_date=section.get("explicit_end_date") if depth_override is None else None,
    )
