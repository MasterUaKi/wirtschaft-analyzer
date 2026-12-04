# File: src/wirtschaft_analyzer/history_depth.py
# Version: 0.3.29 | Release Date: 2026-12-04
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Configurable historical lookback depth parser supporting '1h', '1d', '1mo', '4mo', and '1y'.
# DE: Konfigurierbarer Lookback-Tiefen-Parser fuer '1h', '1d', '1mo', '4mo' und '1y'.

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class HistoricalDepthSpec:
    raw_spec: str
    unit: str  # "hour" | "day"
    value: int
    bar_interval: str  # "5m" | "1d"

    @property
    def total_seconds(self) -> int:
        if self.unit == "hour":
            return self.value * 3600
        return self.value * 86400

    @property
    def lookback_days(self) -> int:
        if self.unit == "hour":
            return max(1, (self.total_seconds + 86399) // 86400)
        return self.value

    @property
    def news_window_days(self) -> int:
        days = self.lookback_days
        if days <= 1:
            return 1
        if days <= 30:
            return 7
        if days <= 125:
            return 14
        return 30


@dataclass(frozen=True)
class ResolvedHistoryWindow:
    spec: HistoricalDepthSpec
    start_dt: datetime
    end_dt: datetime
    start_date: date
    end_date: date


_PRESET_MAP: Dict[str, Tuple[str, int, str]] = {
    "1h": ("hour", 1, "5m"),
    "1hr": ("hour", 1, "5m"),
    "1hour": ("hour", 1, "5m"),
    "1d": ("day", 1, "1d"),
    "1day": ("day", 1, "1d"),
    "1w": ("day", 7, "1d"),
    "1wk": ("day", 7, "1d"),
    "1m": ("day", 30, "1d"),
    "1mo": ("day", 30, "1d"),
    "1mon": ("day", 30, "1d"),
    "1month": ("day", 30, "1d"),
    "4m": ("day", 122, "1d"),
    "4mo": ("day", 122, "1d"),
    "4mon": ("day", 122, "1d"),
    "4months": ("day", 122, "1d"),
    "4_months": ("day", 122, "1d"),
    "1y": ("day", 365, "1d"),
    "1yr": ("day", 365, "1d"),
    "1year": ("day", 365, "1d"),
    "1y_daily": ("day", 365, "1d"),
}


def parse_historical_depth_spec(raw: Any, *, default_depth: str = "4mo") -> HistoricalDepthSpec:
    if isinstance(raw, HistoricalDepthSpec):
        return raw

    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        days = max(1, int(raw))
        return HistoricalDepthSpec(raw_spec=f"{days}d", unit="day", value=days, bar_interval="1d")

    if isinstance(raw, dict):
        if "preset" in raw and raw["preset"]:
            return parse_historical_depth_spec(raw["preset"], default_depth=default_depth)
        if "hours" in raw and raw["hours"] is not None:
            hrs = max(1, int(raw["hours"]))
            return HistoricalDepthSpec(raw_spec=f"{hrs}h", unit="hour", value=hrs, bar_interval="5m")
        if "days" in raw and raw["days"] is not None:
            days = max(1, int(raw["days"]))
            return HistoricalDepthSpec(raw_spec=f"{days}d", unit="day", value=days, bar_interval="1d")
        if "months" in raw and raw["months"] is not None:
            months = max(1, int(raw["months"]))
            days = int(round(months * 30.4375))
            return HistoricalDepthSpec(raw_spec=f"{months}mo", unit="day", value=max(1, days), bar_interval="1d")

    text = str(raw or "").strip().lower()
    if not text:
        if default_depth and str(default_depth).strip().lower() not in {"", "4mo"}:
            return parse_historical_depth_spec(default_depth, default_depth="4mo")
        text = "4mo"

    normalized = re.sub(r"\s+", "", text)
    if normalized in _PRESET_MAP:
        unit, val, interval = _PRESET_MAP[normalized]
        canonical_raw = "4mo" if normalized in {"4m", "4mo", "4mon", "4months", "4_months"} else normalized
        return HistoricalDepthSpec(raw_spec=canonical_raw, unit=unit, value=val, bar_interval=interval)

    m = re.fullmatch(
        r"(\d+)(h|hr|hrs|hour|hours|d|day|days|w|wk|wks|week|weeks|mo|mon|mos|month|months|y|yr|yrs|year|years)",
        normalized,
    )
    if m:
        num = max(1, int(m.group(1)))
        suf = m.group(2)
        if suf.startswith("h"):
            return HistoricalDepthSpec(raw_spec=f"{num}h", unit="hour", value=num, bar_interval="5m")
        if suf.startswith("d"):
            return HistoricalDepthSpec(raw_spec=f"{num}d", unit="day", value=num, bar_interval="1d")
        if suf.startswith("w"):
            return HistoricalDepthSpec(raw_spec=f"{num * 7}d", unit="day", value=num * 7, bar_interval="1d")
        if suf.startswith("m"):
            days = int(round(num * 30.4375))
            return HistoricalDepthSpec(raw_spec=f"{num}mo", unit="day", value=max(1, days), bar_interval="1d")
        if suf.startswith("y"):
            return HistoricalDepthSpec(raw_spec=f"{num * 365}d", unit="day", value=num * 365, bar_interval="1d")

    if text.isdigit():
        days = max(1, int(text))
        return HistoricalDepthSpec(raw_spec=f"{days}d", unit="day", value=days, bar_interval="1d")

    raise ValueError(
        f"Unsupported historical depth specification: {raw!r}. Expected presets like '1h', '1d', '1mo', '4mo', '1y'."
    )


def resolve_history_window(
    spec: HistoricalDepthSpec,
    *,
    reference_time: Optional[datetime] = None,
    explicit_start_date: Optional[str] = None,
    explicit_end_date: Optional[str] = None,
) -> ResolvedHistoryWindow:
    end_dt = reference_time or datetime.now(timezone.utc)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=timezone.utc)
    else:
        end_dt = end_dt.astimezone(timezone.utc)

    if explicit_end_date and str(explicit_end_date).strip():
        raw_end = str(explicit_end_date).strip()
        if len(raw_end) == 10:
            end_dt = datetime.combine(date.fromisoformat(raw_end), datetime.max.time().replace(microsecond=0), tzinfo=timezone.utc)
        else:
            parsed_end = datetime.fromisoformat(raw_end)
            end_dt = parsed_end.astimezone(timezone.utc) if parsed_end.tzinfo else parsed_end.replace(tzinfo=timezone.utc)

    if explicit_start_date and str(explicit_start_date).strip():
        raw_start = str(explicit_start_date).strip()
        if len(raw_start) == 10:
            start_dt = datetime.combine(date.fromisoformat(raw_start), datetime.min.time(), tzinfo=timezone.utc)
        else:
            parsed_start = datetime.fromisoformat(raw_start)
            start_dt = parsed_start.astimezone(timezone.utc) if parsed_start.tzinfo else parsed_start.replace(tzinfo=timezone.utc)
    else:
        start_dt = end_dt - timedelta(seconds=spec.total_seconds)

    if start_dt > end_dt:
        start_dt, end_dt = end_dt, start_dt

    return ResolvedHistoryWindow(
        spec=spec,
        start_dt=start_dt,
        end_dt=end_dt,
        start_date=start_dt.date(),
        end_date=end_dt.date(),
    )


def load_historical_depth_config(
    config_path: Path | str = "config/strategy_and_retrospective.json",
    *,
    depth_override: Any = None,
    reference_time: Optional[datetime] = None,
    explicit_start_date: Optional[str] = None,
    explicit_end_date: Optional[str] = None,
) -> ResolvedHistoryWindow:
    cfg_raw: Dict[str, Any] = {}
    p = Path(config_path)
    if p.exists():
        try:
            loaded = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg_raw = loaded
        except Exception:
            cfg_raw = {}

    sec = cfg_raw.get("historical_depth") if isinstance(cfg_raw.get("historical_depth"), dict) else {}
    cfg_depth = sec.get("depth", "4mo")
    cfg_start = explicit_start_date if explicit_start_date is not None else sec.get("explicit_start_date")
    cfg_end = explicit_end_date if explicit_end_date is not None else sec.get("explicit_end_date")

    chosen_raw = depth_override if (depth_override is not None and str(depth_override).strip() != "") else cfg_depth
    spec = parse_historical_depth_spec(chosen_raw, default_depth=str(cfg_depth or "4mo"))
    return resolve_history_window(
        spec,
        reference_time=reference_time,
        explicit_start_date=str(cfg_start) if cfg_start else None,
        explicit_end_date=str(cfg_end) if cfg_end else None,
    )


def list_supported_depth_presets(config_path: Path | str = "config/strategy_and_retrospective.json") -> List[str]:
    p = Path(config_path)
    if p.exists():
        try:
            loaded = json.loads(p.read_text(encoding="utf-8"))
            sec = loaded.get("historical_depth") if isinstance(loaded, dict) else {}
            presets = sec.get("supported_presets") if isinstance(sec, dict) else None
            if isinstance(presets, list) and presets:
                return [str(x) for x in presets]
        except Exception:
            pass
    return ["1h", "1d", "1mo", "4mo", "1y"]
