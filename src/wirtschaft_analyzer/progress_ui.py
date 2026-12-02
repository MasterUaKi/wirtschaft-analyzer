# File: src/wirtschaft_analyzer/progress_ui.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Real-time terminal progress tracker with elapsed time, adaptive ETA, and async heartbeat for daily runs.
# DE: Echtzeit-Fortschrittsanzeige mit verstrichener Zeit, adaptiver Restzeit (ETA) und Heartbeat für Tagesläufe.

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Callable, Dict, List, Optional, TextIO

DEFAULT_STAGE_ESTIMATES_SEC: Dict[str, float] = {
    "collect": 8.0,
    "reconcile": 10.0,
    "hypotheses": 35.0,
    "reports": 1.5,
}


def format_duration(seconds: float) -> str:
    """
    EN: Formats seconds into compact human-readable duration (e.g. 14.2s or 1m 12s).
    DE: Formatiert Sekunden kompakt (z. B. 14.2s oder 1m 12s).
    """
    sec = max(0.0, float(seconds))
    if sec < 60.0:
        return f"{sec:.1f}s"
    mins = int(sec // 60)
    rem = int(round(sec % 60))
    return f"{mins}m {rem:02d}s"


def render_progress_bar(fraction: float, width: int = 16) -> str:
    clamped = max(0.0, min(1.0, float(fraction)))
    filled = int(round(clamped * width))
    pct = int(round(clamped * 100))
    return f"[{'#' * filled}{'-' * (width - filled)}] {pct:3d}%"


class StageProgressTracker:
    """
    EN: Displays concise live progress across pipeline stages with elapsed time, adaptive ETA,
        and periodic heartbeat updates during long LLM calls.
    DE: Zeigt kompakten Live-Fortschritt über Pipeline-Phasen mit verstrichener Zeit, adaptiver ETA
        und periodischem Heartbeat während langer LLM-Aufrufe.
    """

    def __init__(
        self,
        *,
        stage_keys: List[str],
        timings_path: Optional[Path | str] = None,
        stream: Optional[TextIO] = None,
        heartbeat_interval: float = 2.5,
    ) -> None:
        self.stage_keys = list(stage_keys)
        self.timings_path = Path(timings_path) if timings_path is not None else None
        self.stream = stream if stream is not None else sys.stderr
        self.heartbeat_interval = max(0.5, float(heartbeat_interval))
        self.estimates: Dict[str, float] = self._load_estimates()
        self.actual_durations: Dict[str, float] = {}

        self._run_started_at: float = time.monotonic()
        self._stage_started_at: float = self._run_started_at
        self._current_idx: int = 0
        self._current_key: str = ""
        self._current_label: str = ""
        self._status_fn: Optional[Callable[[], str]] = None
        self._heartbeat_task: Optional[asyncio.Task[None]] = None
        self._is_tty: bool = bool(getattr(self.stream, "isatty", lambda: False)())
        self._last_line_len: int = 0

    def _load_estimates(self) -> Dict[str, float]:
        est = dict(DEFAULT_STAGE_ESTIMATES_SEC)
        if self.timings_path is not None and self.timings_path.exists():
            try:
                raw = json.loads(self.timings_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if isinstance(v, (int, float)) and v > 0.1:
                            est[str(k)] = float(v)
            except Exception:
                pass
        return est

    def save_estimates(self) -> None:
        if self.timings_path is None or not self.actual_durations:
            return
        merged = dict(self.estimates)
        for k, actual in self.actual_durations.items():
            prev = merged.get(k, actual)
            merged[k] = round((0.4 * prev) + (0.6 * actual), 2)
        try:
            self.timings_path.parent.mkdir(parents=True, exist_ok=True)
            self.timings_path.write_text(json.dumps(merged, indent=2), encoding="utf-8")
        except Exception:
            pass

    def estimate_remaining_seconds(self) -> float:
        now = time.monotonic()
        stage_elapsed = max(0.0, now - self._stage_started_at)
        cur_est = self.estimates.get(self._current_key, 10.0)
        rem_current = max(1.0, cur_est - stage_elapsed) if stage_elapsed < cur_est else max(2.0, cur_est * 0.25)

        rem_future = 0.0
        for idx in range(self._current_idx + 1, len(self.stage_keys)):
            rem_future += self.estimates.get(self.stage_keys[idx], 5.0)
        return rem_current + rem_future

    def overall_fraction(self) -> float:
        total_est = sum(self.estimates.get(k, 5.0) for k in self.stage_keys)
        if total_est <= 0.0:
            return 0.0
        completed_est = sum(self.estimates.get(self.stage_keys[i], 5.0) for i in range(self._current_idx))
        cur_est = self.estimates.get(self._current_key, 5.0)
        stage_elapsed = max(0.0, time.monotonic() - self._stage_started_at)
        in_stage = min(cur_est * 0.92, stage_elapsed)
        return min(0.99, (completed_est + in_stage) / total_est)

    def _emit_line(self, text: str, *, final: bool = False) -> None:
        if self._is_tty:
            padded = text.ljust(self._last_line_len)
            self._last_line_len = len(text) if not final else 0
            end_char = "\n" if final else "\r"
            self.stream.write(f"{padded}{end_char}")
        else:
            self.stream.write(f"{text}\n")
        self.stream.flush()

    def _format_live_line(self) -> str:
        elapsed = time.monotonic() - self._run_started_at
        eta = self.estimate_remaining_seconds()
        bar = render_progress_bar(self.overall_fraction())
        total_steps = max(1, len(self.stage_keys))
        step_num = min(total_steps, self._current_idx + 1)
        extra = ""
        if self._status_fn is not None:
            try:
                note = self._status_fn().strip()
                if note:
                    extra = f" | {note}"
            except Exception:
                pass
        return (
            f"[{step_num}/{total_steps}] {bar} | {self._current_label} | "
            f"прошло: {format_duration(elapsed)} | осталось: ~{format_duration(eta)}{extra}"
        )

    async def _heartbeat_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval)
                self._emit_line(self._format_live_line(), final=False)
        except asyncio.CancelledError:
            pass

    def start_stage(
        self,
        stage_key: str,
        label: str,
        *,
        status_fn: Optional[Callable[[], str]] = None,
    ) -> None:
        self.stop_heartbeat()
        self._current_key = stage_key
        self._current_label = label
        self._status_fn = status_fn
        self._stage_started_at = time.monotonic()
        if stage_key in self.stage_keys:
            self._current_idx = self.stage_keys.index(stage_key)
        self._emit_line(self._format_live_line(), final=False)
        try:
            loop = asyncio.get_running_loop()
            self._heartbeat_task = loop.create_task(self._heartbeat_loop())
        except RuntimeError:
            self._heartbeat_task = None

    def stop_heartbeat(self) -> None:
        if self._heartbeat_task is not None and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
        self._heartbeat_task = None

    def complete_stage(self, summary: str = "") -> None:
        self.stop_heartbeat()
        stage_dur = max(0.01, time.monotonic() - self._stage_started_at)
        if self._current_key:
            self.actual_durations[self._current_key] = round(stage_dur, 2)
        total_elapsed = time.monotonic() - self._run_started_at
        total_steps = max(1, len(self.stage_keys))
        step_num = min(total_steps, self._current_idx + 1)
        done_frac = step_num / total_steps
        bar = render_progress_bar(done_frac)
        suffix = f" ({summary})" if summary else ""
        self._emit_line(
            f"[{step_num}/{total_steps}] {bar} | OK: {self._current_label}{suffix} | "
            f"этап: {format_duration(stage_dur)} | всего: {format_duration(total_elapsed)}",
            final=True,
        )

    def finish_all(self) -> None:
        self.stop_heartbeat()
        self.save_estimates()
