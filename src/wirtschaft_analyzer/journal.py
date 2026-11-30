# File: src/wirtschaft_analyzer/journal.py
# Version: 0.3.1 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Persistent SQLite audit journal recording forecast decisions, BUY/SELL/HOLD signals, snapshots, and outcomes.
# DE: Persistentes SQLite-Audit-Journal zur Protokollierung von Prognosen, BUY/SELL/HOLD-Signalen und Ergebnissen.

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


def _parse_dt(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


class DecisionJournalStore:
    """
    EN: Stores immutable decision snapshots and analytical BUY/SELL/HOLD signals at forecast creation time,
        then attaches post-horizon verification outcomes for retrospective evaluation.
    DE: Speichert unveränderliche Entscheidungs-Snapshots und BUY/SELL/HOLD-Signale zum Prognosezeitpunkt
        und verknüpft nachfolgende Verifikationsergebnisse für die retrospektive Auswertung.
    """

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS decision_records (
                    decision_id TEXT PRIMARY KEY,
                    hypothesis_id TEXT UNIQUE NOT NULL,
                    ticker TEXT NOT NULL,
                    canonical_id TEXT NOT NULL,
                    decided_at TEXT NOT NULL,
                    horizon_seconds INTEGER NOT NULL,
                    target_time TEXT NOT NULL,
                    decision_mode TEXT NOT NULL,
                    model_or_rule_id TEXT NOT NULL,
                    baseline_price REAL NOT NULL,
                    predicted_direction TEXT NOT NULL,
                    predicted_delta_pct REAL NOT NULL,
                    predicted_price REAL NOT NULL,
                    raw_probability REAL NOT NULL,
                    calibrated_probability REAL NOT NULL,
                    calibration_bias_applied REAL NOT NULL,
                    action_signal TEXT NOT NULL DEFAULT 'HOLD',
                    signal_reason TEXT NOT NULL DEFAULT '',
                    matched_headlines_count INTEGER NOT NULL,
                    avg_sentiment_score REAL,
                    used_fallback_quote INTEGER NOT NULL DEFAULT 0,
                    used_fallback_news INTEGER NOT NULL DEFAULT 0,
                    evidence_snapshot_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING'
                );

                CREATE TABLE IF NOT EXISTS decision_outcomes (
                    decision_id TEXT PRIMARY KEY,
                    verified_at TEXT NOT NULL,
                    actual_price REAL NOT NULL,
                    actual_direction TEXT NOT NULL,
                    actual_delta_pct REAL NOT NULL,
                    signal_return_pct REAL NOT NULL DEFAULT 0.0,
                    direction_correct INTEGER NOT NULL,
                    brier_score REAL NOT NULL,
                    absolute_error REAL NOT NULL,
                    root_cause TEXT NOT NULL,
                    healing_action TEXT NOT NULL,
                    diagnostic_notes TEXT,
                    FOREIGN KEY (decision_id) REFERENCES decision_records(decision_id)
                );

                CREATE INDEX IF NOT EXISTS idx_decisions_period
                    ON decision_records(decided_at, ticker);
                CREATE INDEX IF NOT EXISTS idx_decisions_mode
                    ON decision_records(decision_mode, status);
                CREATE INDEX IF NOT EXISTS idx_decisions_signal
                    ON decision_records(action_signal, status);
                CREATE INDEX IF NOT EXISTS idx_outcomes_cause
                    ON decision_outcomes(root_cause, direction_correct);
                """
            )
            self._ensure_columns()

    def _ensure_columns(self) -> None:
        rec_cols = {
            str(r["name"])
            for r in self._conn.execute("PRAGMA table_info(decision_records)").fetchall()
        }
        if "action_signal" not in rec_cols:
            self._conn.execute("ALTER TABLE decision_records ADD COLUMN action_signal TEXT NOT NULL DEFAULT 'HOLD'")
        if "signal_reason" not in rec_cols:
            self._conn.execute("ALTER TABLE decision_records ADD COLUMN signal_reason TEXT NOT NULL DEFAULT ''")

        out_cols = {
            str(r["name"])
            for r in self._conn.execute("PRAGMA table_info(decision_outcomes)").fetchall()
        }
        if "signal_return_pct" not in out_cols:
            self._conn.execute("ALTER TABLE decision_outcomes ADD COLUMN signal_return_pct REAL NOT NULL DEFAULT 0.0")

    def record_decision(
        self,
        *,
        hypothesis_id: str,
        ticker: str,
        canonical_id: str,
        horizon_seconds: int,
        decision_mode: str,
        model_or_rule_id: str,
        baseline_price: float,
        predicted_direction: str,
        predicted_delta_pct: float,
        raw_probability: float,
        calibrated_probability: float,
        action_signal: str = "HOLD",
        signal_reason: str = "",
        calibration_bias_applied: float = 0.0,
        matched_headlines_count: int = 0,
        avg_sentiment_score: Optional[float] = None,
        used_fallback_quote: bool = False,
        used_fallback_news: bool = False,
        evidence_snapshot: Optional[Dict[str, Any]] = None,
        decided_at: Optional[datetime] = None,
    ) -> str:
        """
        EN: Records a new forecast decision entry if hypothesis_id has not yet been logged.
        DE: Protokolliert eine neue Prognoseentscheidung, sofern hypothesis_id noch nicht erfasst wurde.
        """
        existing = self._conn.execute(
            "SELECT decision_id FROM decision_records WHERE hypothesis_id = ?",
            (hypothesis_id,),
        ).fetchone()
        if existing is not None:
            return str(existing["decision_id"])

        dec_dt = _parse_dt(decided_at) or datetime.now(timezone.utc)
        tgt_dt = dec_dt + timedelta(seconds=max(1, int(horizon_seconds)))
        decision_id = f"dec_{uuid.uuid4().hex[:16]}"
        base_px = float(baseline_price)
        delta_pct = float(predicted_delta_pct)
        pred_px = base_px * (1.0 + delta_pct / 100.0) if base_px > 0 else 0.0

        with self._conn:
            self._conn.execute(
                """
                INSERT INTO decision_records (
                    decision_id, hypothesis_id, ticker, canonical_id,
                    decided_at, horizon_seconds, target_time,
                    decision_mode, model_or_rule_id, baseline_price,
                    predicted_direction, predicted_delta_pct, predicted_price,
                    raw_probability, calibrated_probability, calibration_bias_applied,
                    action_signal, signal_reason,
                    matched_headlines_count, avg_sentiment_score,
                    used_fallback_quote, used_fallback_news,
                    evidence_snapshot_json, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')
                """,
                (
                    decision_id,
                    hypothesis_id,
                    ticker,
                    canonical_id,
                    dec_dt.isoformat(),
                    int(horizon_seconds),
                    tgt_dt.isoformat(),
                    decision_mode,
                    model_or_rule_id,
                    base_px,
                    str(predicted_direction).upper(),
                    delta_pct,
                    pred_px,
                    float(raw_probability),
                    float(calibrated_probability),
                    float(calibration_bias_applied),
                    str(action_signal or "HOLD").upper(),
                    str(signal_reason or ""),
                    int(matched_headlines_count),
                    float(avg_sentiment_score) if avg_sentiment_score is not None else None,
                    1 if used_fallback_quote else 0,
                    1 if used_fallback_news else 0,
                    json.dumps(evidence_snapshot or {}, ensure_ascii=False, default=str),
                ),
            )
        return decision_id

    def record_outcome(
        self,
        *,
        hypothesis_id: str,
        actual_price: float,
        actual_direction: Optional[str] = None,
        actual_delta_pct: Optional[float] = None,
        direction_correct: Optional[bool] = None,
        brier_score: Optional[float] = None,
        absolute_error: Optional[float] = None,
        root_cause: str = "NONE",
        healing_action: str = "NO_ACTION",
        diagnostic_notes: Optional[str] = None,
        verified_at: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        EN: Attaches a verified outcome to the decision matching hypothesis_id and computes signal return.
        DE: Verknüpft das Verifikationsergebnis mit der Entscheidung zur hypothesis_id und berechnet den Signal-Return.
        """
        row = self._conn.execute(
            "SELECT * FROM decision_records WHERE hypothesis_id = ?",
            (hypothesis_id,),
        ).fetchone()
        if row is None:
            return None

        decision_id = str(row["decision_id"])
        base_px = float(row["baseline_price"] or 0.0)
        act_px = float(actual_price)
        computed_delta = (
            float(actual_delta_pct)
            if actual_delta_pct is not None
            else (((act_px - base_px) / base_px) * 100.0 if base_px > 0 else 0.0)
        )

        if actual_direction:
            act_dir = str(actual_direction).upper()
        else:
            if computed_delta > 0.15:
                act_dir = "UP"
            elif computed_delta < -0.15:
                act_dir = "DOWN"
            else:
                act_dir = "FLAT"

        pred_dir = str(row["predicted_direction"]).upper()
        is_correct = (
            bool(direction_correct)
            if direction_correct is not None
            else (pred_dir == act_dir)
        )
        y_bin = 1.0 if is_correct else 0.0
        cal_prob = float(row["calibrated_probability"])
        computed_brier = (
            float(brier_score)
            if brier_score is not None
            else ((cal_prob - y_bin) ** 2)
        )
        pred_px = float(row["predicted_price"] or base_px)
        computed_abs_err = (
            float(absolute_error)
            if absolute_error is not None
            else abs(pred_px - act_px)
        )

        signal_code = str(row["action_signal"] or "HOLD").upper()
        if signal_code == "BUY":
            signal_return = computed_delta
        elif signal_code == "SELL":
            signal_return = -computed_delta
        else:
            signal_return = 0.0

        ver_dt = _parse_dt(verified_at) or datetime.now(timezone.utc)

        with self._conn:
            self._conn.execute(
                """
                INSERT INTO decision_outcomes (
                    decision_id, verified_at, actual_price, actual_direction,
                    actual_delta_pct, signal_return_pct, direction_correct,
                    brier_score, absolute_error, root_cause, healing_action, diagnostic_notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    verified_at = excluded.verified_at,
                    actual_price = excluded.actual_price,
                    actual_direction = excluded.actual_direction,
                    actual_delta_pct = excluded.actual_delta_pct,
                    signal_return_pct = excluded.signal_return_pct,
                    direction_correct = excluded.direction_correct,
                    brier_score = excluded.brier_score,
                    absolute_error = excluded.absolute_error,
                    root_cause = excluded.root_cause,
                    healing_action = excluded.healing_action,
                    diagnostic_notes = excluded.diagnostic_notes
                """,
                (
                    decision_id,
                    ver_dt.isoformat(),
                    act_px,
                    act_dir,
                    computed_delta,
                    round(signal_return, 4),
                    1 if is_correct else 0,
                    computed_brier,
                    computed_abs_err,
                    str(root_cause or "NONE"),
                    str(healing_action or "NO_ACTION"),
                    diagnostic_notes,
                ),
            )
            self._conn.execute(
                "UPDATE decision_records SET status = 'VERIFIED' WHERE decision_id = ?",
                (decision_id,),
            )
        return decision_id

    def list_decisions_with_outcomes(
        self,
        *,
        start_dt: Optional[datetime] = None,
        end_dt: Optional[datetime] = None,
        ticker: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        EN: Returns joined decision and outcome rows filtered by optional date window and ticker.
        DE: Liefert verknüpfte Entscheidungs- und Ergebnisdatensätze für Zeitraum und optionalen Ticker.
        """
        sql = """
            SELECT
                r.*,
                o.verified_at,
                o.actual_price,
                o.actual_direction,
                o.actual_delta_pct,
                o.signal_return_pct,
                o.direction_correct,
                o.brier_score,
                o.absolute_error,
                o.root_cause,
                o.healing_action,
                o.diagnostic_notes
            FROM decision_records r
            LEFT JOIN decision_outcomes o ON o.decision_id = r.decision_id
            WHERE 1=1
        """
        params: List[Any] = []
        if ticker:
            sql += " AND r.ticker = ?"
            params.append(ticker)
        rows = self._conn.execute(sql + " ORDER BY r.decided_at ASC", params).fetchall()

        start_norm = _parse_dt(start_dt)
        end_norm = _parse_dt(end_dt)
        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            dec_dt = _parse_dt(item.get("decided_at"))
            if start_norm and dec_dt and dec_dt < start_norm:
                continue
            if end_norm and dec_dt and dec_dt > end_norm:
                continue
            try:
                item["evidence_snapshot"] = json.loads(item.get("evidence_snapshot_json") or "{}")
            except Exception:
                item["evidence_snapshot"] = {}
            result.append(item)
        return result

    def close(self) -> None:
        self._conn.close()
