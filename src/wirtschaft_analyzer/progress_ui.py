# File: src/wirtschaft_analyzer/progress_ui.py
# Version: 0.3.14 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Thread-based live multi-worker terminal dashboard (EN/DE) with per-worker bars, elapsed timer, and ETA.
# DE: Thread-basiertes Multi-Worker-Terminal-Dashboard (EN/DE) mit Worker-Balken, Laufzeit und ETA.

from __future__ import annotations

import json
import shutil
import sys
import threading
import time
from pathlib import Path
from typing import Callable, Dict, List, Optional, TextIO

DEFAULT_STAGE_ESTIMATES_SEC: Dict[str, float] = {
    "collect": 20.0,
    "reconcile": 5.0,
    "hypotheses": 35.0,
    "prices": 10.0,
    "news": 15.0,
    "replay": 25.0,
    "cache_prep": 15.0,
    "grid_sweep": 45.0,
    "ranking": 1.0,
    "reports": 1.0,
}

SPINNER_FRAMES: tuple[str, ...] = ("|", "/", "-", "\\")


def format_duration(seconds: float) -> str:
    """
    EN: Formats seconds into compact duration (e.g. 14.2s or 1m 12s).
    DE: Formatiert Sekunden kompakt (z. B. 14.2s oder 1m 12s).
    """
    sec = max(0.0, float(seconds))
    if sec < 60.0:
        return f"{sec:.1f}s"
    mins = int(sec // 60)
    rem = int(round(sec % 60))
    return f"{mins}m {rem:02d}s"


def render_progress_bar(fraction: float, width: int = 12) -> str:
    clamped = max(0.0, min(1.0, float(fraction)))
    filled = int(round(clamped * width))
    pct = int(round(clamped * 100))
    return f"[{'#' * filled}{'-' * (width - filled)}] {pct:3d}%"


class StageProgressTracker:
    """
    EN: Runs an independent daemon thread refreshing a single-line or multi-worker live console block
        every 0.4s in English/German with spinner, per-worker percentages, and real-rate ETA.
    DE: Startet einen Daemon-Thread, der alle 0.4s einen ein- oder mehrzeiligen Konsolenblock auf
        Englisch/Deutsch mit Spinner, Worker-Prozenten und Echtzeit-ETA aktualisiert.
    """

    def __init__(
        self,
        *,
        stage_keys: List[str],
        timings_path: Optional[Path | str] = None,
        stream: Optional[TextIO] = None,
        heartbeat_interval: float = 0.4,
        max_width: Optional[int] = None,
    ) -> None:
        self.stage_keys = list(stage_keys)
        self.timings_path = Path(timings_path) if timings_path is not None else None
        self.stream = stream if stream is not None else sys.stderr
        self.heartbeat_interval = max(0.2, float(heartbeat_interval))
        self.max_width = max_width
        self.estimates: Dict[str, float] = self._load_estimates()
        self.actual_durations: Dict[str, float] = {}

        self._run_started_at: float = time.monotonic()
        self._stage_started_at: float = self._run_started_at
        self._current_idx: int = 0
        self._current_key: str = ""
        self._current_label: str = ""
        self._status_fn: Optional[Callable[[], str]] = None
        self._progress_fraction_fn: Optional[Callable[[], float]] = None
        self._worker_lines_fn: Optional[Callable[[], List[str]]] = None

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._spinner_idx: int = 0
        self._is_tty: bool = bool(getattr(self.stream, "isatty", lambda: False)())
        self._rendered_lines_count: int = 0

    def _terminal_cols(self) -> int:
        if self.max_width is not None:
            return max(40, int(self.max_width))
        try:
            cols = shutil.get_terminal_size(fallback=(118, 24)).columns
            return max(60, int(cols) - 2)
        except Exception:
            return 116

    def _clamp_line(self, text: str) -> str:
        limit = self._terminal_cols()
        if len(text) <= limit:
            return text
        return text[: max(10, limit - 3)] + "..."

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
            merged[k] = round((0.35 * prev) + (0.65 * actual), 2)
        try:
            self.timings_path.parent.mkdir(parents=True, exist_ok=True)
            self.timings_path.write_text(json.dumps(merged, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _current_stage_fraction(self) -> Optional[float]:
        if self._progress_fraction_fn is None:
            return None
        try:
            val = float(self._progress_fraction_fn())
            return max(0.0, min(1.0, val))
        except Exception:
            return None

    def estimate_remaining_seconds(self) -> float:
        now = time.monotonic()
        stage_elapsed = max(0.0, now - self._stage_started_at)
        sub_frac = self._current_stage_fraction()

        if sub_frac is not None and sub_frac >= 0.01 and stage_elapsed >= 0.4:
            rem_current = max(0.3, stage_elapsed * (1.0 - sub_frac) / sub_frac)
        else:
            cur_est = self.estimates.get(self._current_key, 10.0)
            if stage_elapsed < cur_est:
                rem_current = max(1.0, cur_est - stage_elapsed)
            else:
                overrun = stage_elapsed - cur_est
                rem_current = max(2.0, min(90.0, 4.0 + overrun * 0.25))

        rem_future = 0.0
        for idx in range(self._current_idx + 1, len(self.stage_keys)):
            rem_future += self.estimates.get(self.stage_keys[idx], 5.0)
        return rem_current + rem_future

    def overall_fraction(self) -> float:
        total_steps = max(1, len(self.stage_keys))
        sub_frac = self._current_stage_fraction()
        if sub_frac is not None:
            return min(0.99, (self._current_idx + sub_frac) / total_steps)

        total_est = sum(self.estimates.get(k, 5.0) for k in self.stage_keys)
        if total_est <= 0.0:
            return 0.0
        completed_est = sum(self.estimates.get(self.stage_keys[i], 5.0) for i in range(self._current_idx))
        cur_est = self.estimates.get(self._current_key, 5.0)
        stage_elapsed = max(0.0, time.monotonic() - self._stage_started_at)
        in_stage = min(cur_est * 0.92, stage_elapsed)
        return min(0.99, (completed_est + in_stage) / total_est)

    def _emit_frame_locked(self, lines: List[str], *, final: bool = False) -> None:
        if not lines:
            return
        if self._is_tty:
            if self._rendered_lines_count > 1:
                self.stream.write(f"\x1b[{self._rendered_lines_count - 1}A")
            self.stream.write("\r\x1b[J")
            clamped = [self._clamp_line(ln) for ln in lines]
            body = "\n".join(clamped)
            if final:
                self.stream.write(f"{body}\n")
                self._rendered_lines_count = 0
            else:
                self.stream.write(body)
                self._rendered_lines_count = len(clamped)
        else:
            for ln in lines:
                self.stream.write(f"{ln}\n")
        self.stream.flush()

    def _build_live_lines(self) -> List[str]:
        elapsed = time.monotonic() - self._run_started_at
        eta = self.estimate_remaining_seconds()
        bar = render_progress_bar(self.overall_fraction())
        total_steps = max(1, len(self.stage_keys))
        step_num = min(total_steps, self._current_idx + 1)
        spin = SPINNER_FRAMES[self._spinner_idx % len(SPINNER_FRAMES)]
        self._spinner_idx += 1

        extra = ""
        if self._status_fn is not None:
            try:
                note = self._status_fn().strip()
                if note:
                    extra = f" | {note}"
            except Exception:
                pass

        header = (
            f"{spin} [{step_num}/{total_steps}] {bar} {self._current_label}{extra} | "
            f"Elapsed/Vergangen: {format_duration(elapsed)} | ETA/Rest: ~{format_duration(eta)}"
        )
        lines = [header]
        if self._worker_lines_fn is not None:
            try:
                w_lines = self._worker_lines_fn()
                if w_lines:
                    lines.extend(w_lines)
            except Exception:
                pass
        return lines

    def _thread_loop(self) -> None:
        while not self._stop_event.wait(self.heartbeat_interval):
            with self._lock:
                if self._stop_event.is_set() or not self._current_key:
                    continue
                self._emit_frame_locked(self._build_live_lines(), final=False)

    def start_stage(
        self,
        stage_key: str,
        label: str,
        *,
        status_fn: Optional[Callable[[], str]] = None,
        progress_fraction_fn: Optional[Callable[[], float]] = None,
        worker_lines_fn: Optional[Callable[[], List[str]]] = None,
    ) -> None:
        self.stop_heartbeat()
        with self._lock:
            self._current_key = stage_key
            self._current_label = label
            self._status_fn = status_fn
            self._progress_fraction_fn = progress_fraction_fn
            self._worker_lines_fn = worker_lines_fn
            self._stage_started_at = time.monotonic()
            if stage_key in self.stage_keys:
                self._current_idx = self.stage_keys.index(stage_key)
            self._emit_frame_locked(self._build_live_lines(), final=False)

        self._stop_event.clear()
        self._thread = threading.Thread(target=self._thread_loop, name="progress-ui-monitor", daemon=True)
        self._thread.start()

    def stop_heartbeat(self) -> None:
        self._stop_event.set()
        thr = self._thread
        if thr is not None and thr.is_alive() and thr is not threading.current_thread():
            thr.join(timeout=0.3)
        self._thread = None

    def complete_stage(self, summary: str = "") -> None:
        self.stop_heartbeat()
        with self._lock:
            stage_dur = max(0.01, time.monotonic() - self._stage_started_at)
            if self._current_key:
                self.actual_durations[self._current_key] = round(stage_dur, 2)
            total_elapsed = time.monotonic() - self._run_started_at
            total_steps = max(1, len(self.stage_keys))
            step_num = min(total_steps, self._current_idx + 1)
            bar = render_progress_bar(step_num / total_steps)
            suffix = f" ({summary})" if summary else ""
            done_line = (
                f"[{step_num}/{total_steps}] {bar} OK: {self._current_label}{suffix} | "
                f"{format_duration(stage_dur)} (total/gesamt: {format_duration(total_elapsed)})"
            )
            self._emit_frame_locked([done_line], final=True)
            self._current_key = ""
            self._progress_fraction_fn = None
            self._worker_lines_fn = None

    def finish_all(self) -> None:
        self.stop_heartbeat()
        self.save_estimates()
