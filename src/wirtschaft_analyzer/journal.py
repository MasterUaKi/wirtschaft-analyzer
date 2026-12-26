# File: src/wirtschaft_analyzer/journal.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Persistent SQLite audit journal with v0.6.2 same-day deduplication, PENDING upsert guard,
#     VERIFIED protection, UTC normalization, and partial unique index (>= 2026-12-03).
# DE: Persistentes SQLite-Audit-Journal mit v0.6.2-Tages-Deduplizierung, PENDING-Upsert-Schutz,
#     VERIFIED-Absicherung, UTC-Normalisierung und partiellem Unique-Index (>= 2026-12-03).

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .v062_patch_kit import (
    SameDayVerifiedConflictError,
    cleanup_same_day_duplicates as _kit_cleanup_same_day_duplicates,
    ensure_day_ticker_unique_index as _kit_ensure_day_ticker_unique_index,
    extract_utc_day,
    find_same_day_duplicates as _kit_find_same_day_duplicates,
    upsert_decision_record_by_day_ticker,
)

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"
DEFAULT_PARTIAL_INDEX_SINCE = "2026-12-03"
PARTIAL_DAY_TICKER_INDEX_NAME = "idx_decision_records_day_ticker_v062"

__all__ = [
    "DecisionJournalStore",
    "SameDayVerifiedConflictError",
    "VERSION",
    "RELEASE_DATE",
    "DEFAULT_PARTIAL_INDEX_SINCE",
    "PARTIAL_DAY_TICKER_INDEX_NAME",
]


def _parse_dt(value: Any) -> Optional[datetime]:
    """
    EN: Parses datetime/date/timestamp/ISO string into a timezone-aware UTC datetime.
    DE: Parst datetime/date/Timestamp/ISO-String in ein zeitzonenbewusstes UTC-datetime.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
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
        except ValueError:
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    return None


def _validate_iso_day(value: str | date) -> str:
    if isinstance(value, date):
        return value.isoformat()
    raw = str(value).strip()
    if len(raw) < 10:
        raise ValueError(f"Expected ISO date YYYY-MM-DD, got {value!r}")
    return date.fromisoformat(raw[:10]).isoformat()


def _validate_index_name(name: str) -> str:
    cleaned = str(name).strip()
    if not cleaned or not all(ch.isalnum() or ch == "_" for ch in cleaned):
        raise ValueError(f"Unsafe SQLite index name: {name!r}")
    return cleaned


class DecisionJournalStore:
    """
    EN: Stores decision snapshots and analytical BUY/SELL/HOLD signals with v0.6.2 same-day
        PENDING upsert protection and immutable VERIFIED outcomes for retrospective evaluation.
    DE: Speichert Entscheidungs-Snapshots und BUY/SELL/HOLD-Signale mit v0.6.2-Upsert-Schutz
        fuer offene PENDING-Zeilen und geschuetzten VERIFIED-Ergebnissen fuer die Auswertung.
    """

    def __init__(
        self,
        db_path: Path | str,
        *,
        deduplicate_same_day: bool = True,
        overwrite_pending_same_day: bool = True,
        protect_verified_rows: bool = True,
        enforce_day_ticker_unique_index: bool = False,
        partial_unique_index_since: str = DEFAULT_PARTIAL_INDEX_SINCE,
    ) -> None:
        self.db_path = Path(db_path)
        self._is_memory = str(db_path).strip() == ":memory:"
        if not self._is_memory:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.deduplicate_same_day = bool(deduplicate_same_day)
        self.overwrite_pending_same_day = bool(overwrite_pending_same_day)
        self.protect_verified_rows = bool(protect_verified_rows)
        self.enforce_day_ticker_unique_index = bool(enforce_day_ticker_unique_index)
        self.partial_unique_index_since = _validate_iso_day(partial_unique_index_since)

        self.last_record_action: Optional[str] = None
        self.partial_index_status: Dict[str, Any] = {}
        self.full_index_status: Dict[str, Any] = {}

        self._conn = sqlite3.connect(str(db_path if self._is_memory else self.db_path), check_same_thread=False)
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

        self.partial_index_status = self.ensure_partial_day_ticker_unique_index(
            since_date=self.partial_unique_index_since,
            index_name=PARTIAL_DAY_TICKER_INDEX_NAME,
        )
        if self.enforce_day_ticker_unique_index:
            self.full_index_status = self.ensure_day_ticker_unique_index(dry_run=False)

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

    def find_same_day_duplicates(self) -> List[Dict[str, Any]]:
        """
        EN: Returns all (UTC day, UPPER(ticker)) groups containing more than one record.
        DE: Liefert alle (UTC-Tag, UPPER(ticker))-Gruppen mit mehr als einem Datensatz.
        """
        return _kit_find_same_day_duplicates(self._conn)

    def ensure_day_ticker_unique_index(
        self,
        *,
        index_name: str = "idx_decision_records_day_ticker",
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """
        EN: Ensures a full-table unique index on (UTC day, UPPER(ticker)) when zero duplicates exist.
        DE: Legt einen vollstaendigen Unique-Index auf (UTC-Tag, UPPER(ticker)) an, falls keine Duplikate vorliegen.
        """
        safe_name = _validate_index_name(index_name)
        return _kit_ensure_day_ticker_unique_index(self._conn, index_name=safe_name, dry_run=dry_run)

    def ensure_partial_day_ticker_unique_index(
        self,
        *,
        since_date: Optional[str] = None,
        index_name: str = PARTIAL_DAY_TICKER_INDEX_NAME,
    ) -> Dict[str, Any]:
        """
        EN: Ensures a partial unique index on (UTC day, UPPER(ticker)) from since_date onward,
            leaving legacy verified records prior to since_date untouched.
        DE: Legt einen partiellen Unique-Index auf (UTC-Tag, UPPER(ticker)) ab since_date an,
            sodass verifizierte Alt-Daten vor since_date unveraendert bleiben.
        """
        safe_name = _validate_index_name(index_name)
        cutoff = _validate_iso_day(since_date or self.partial_unique_index_since)
        dup_groups = self._conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT 1
                FROM decision_records
                WHERE substr(decided_at, 1, 10) >= ?
                GROUP BY substr(decided_at, 1, 10), UPPER(ticker)
                HAVING COUNT(*) > 1
            )
            """,
            (cutoff,),
        ).fetchone()[0]
        if int(dup_groups or 0) > 0:
            return {
                "status": "blocked_by_duplicates",
                "index_name": safe_name,
                "since_date": cutoff,
                "duplicate_groups": int(dup_groups),
            }

        # EN: SQLite partial index WHERE clauses forbid bound parameters; cutoff is ISO-validated above.
        # DE: SQLite erlaubt in partiellen Index-WHERE-Klauseln keine Platzhalter; cutoff ist ISO-validiert.
        with self._conn:
            self._conn.execute(
                f"""
                CREATE UNIQUE INDEX IF NOT EXISTS "{safe_name}"
                ON decision_records (substr(decided_at, 1, 10), UPPER(ticker))
                WHERE substr(decided_at, 1, 10) >= '{cutoff}'
                """
            )
        return {
            "status": "created_or_exists",
            "index_name": safe_name,
            "since_date": cutoff,
            "duplicate_groups": 0,
        }

    def cleanup_same_day_duplicates(
        self,
        *,
        keep: str = "latest",
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        """
        EN: Removes unverified same-day duplicate rows while preserving VERIFIED rows and outcomes.
        DE: Entfernt unverifizierte Tages-Duplikate und behaelt VERIFIED-Zeilen sowie Outcomes bei.
        """
        if self._is_memory:
            raise ValueError("cleanup_same_day_duplicates requires a file-backed SQLite database")
        return _kit_cleanup_same_day_duplicates(self.db_path, keep=keep, dry_run=dry_run)

    def backup_database(self, tag: str = "bak_v062") -> Path:
        """
        EN: Creates a WAL-safe online SQLite backup alongside db_path using the active connection.
        DE: Erstellt ein WAL-sicheres Online-SQLite-Backup neben db_path ueber die aktive Verbindung.
        """
        if self._is_memory:
            raise ValueError("backup_database requires a file-backed SQLite database")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        bak_path = self.db_path.parent / f"{self.db_path.name}.{tag}_{stamp}.sqlite"
        dst = sqlite3.connect(str(bak_path))
        try:
            self._conn.backup(dst)
        finally:
            dst.close()
        return bak_path

    def count_records_for_day(
        self,
        day: str | date,
        *,
        ticker: Optional[str] = None,
        status: Optional[str] = None,
    ) -> int:
        """
        EN: Counts decision records for a given UTC day with optional ticker and status filters.
        DE: Zaehlt Entscheidungsdatensaetze fuer einen UTC-Tag mit optionalem Ticker-/Status-Filter.
        """
        iso_day = _validate_iso_day(day)
        sql = "SELECT COUNT(*) FROM decision_records WHERE substr(decided_at, 1, 10) = ?"
        params: List[Any] = [iso_day]
        if ticker:
            sql += " AND UPPER(ticker) = UPPER(?)"
            params.append(str(ticker).strip())
        if status:
            sql += " AND UPPER(status) = UPPER(?)"
            params.append(str(status).strip())
        row = self._conn.execute(sql, params).fetchone()
        return int(row[0]) if row else 0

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
        allow_overwrite_verified: Optional[bool] = None,
    ) -> str:
        """
        EN: Records a forecast decision. Existing hypothesis_id stays idempotent; when
            deduplicate_same_day is enabled, a new decision for the same (UTC day, ticker)
            replaces an unverified PENDING row and refuses to overwrite VERIFIED records.
        DE: Protokolliert eine Prognoseentscheidung. Vorhandene hypothesis_id bleibt idempotent;
            bei aktiviertem deduplicate_same_day ersetzt ein neuer Eintrag fuer denselben
            (UTC-Tag, Ticker) offene PENDING-Zeilen und schuetzt VERIFIED-Eintraege.
        """
        existing = self._conn.execute(
            "SELECT decision_id FROM decision_records WHERE hypothesis_id = ?",
            (hypothesis_id,),
        ).fetchone()
        if existing is not None:
            self.last_record_action = "skipped_existing_hypothesis"
            return str(existing["decision_id"])

        dec_dt = _parse_dt(decided_at) or datetime.now(timezone.utc)
        tgt_dt = dec_dt + timedelta(seconds=max(1, int(horizon_seconds)))
        decision_id = f"dec_{uuid.uuid4().hex[:16]}"
        ticker_norm = str(ticker).strip().upper()
        base_px = float(baseline_price)
        delta_pct = float(predicted_delta_pct)
        pred_px = base_px * (1.0 + delta_pct / 100.0) if base_px > 0 else 0.0
        evidence_json = json.dumps(evidence_snapshot or {}, ensure_ascii=False, default=str)

        record_payload: Dict[str, Any] = {
            "decision_id": decision_id,
            "hypothesis_id": hypothesis_id,
            "ticker": ticker_norm,
            "canonical_id": canonical_id,
            "decided_at": dec_dt.isoformat(),
            "horizon_seconds": int(horizon_seconds),
            "target_time": tgt_dt.isoformat(),
            "decision_mode": decision_mode,
            "model_or_rule_id": model_or_rule_id,
            "baseline_price": base_px,
            "predicted_direction": str(predicted_direction).upper(),
            "predicted_delta_pct": delta_pct,
            "predicted_price": pred_px,
            "raw_probability": float(raw_probability),
            "calibrated_probability": float(calibrated_probability),
            "calibration_bias_applied": float(calibration_bias_applied),
            "action_signal": str(action_signal or "HOLD").upper(),
            "signal_reason": str(signal_reason or ""),
            "matched_headlines_count": int(matched_headlines_count),
            "avg_sentiment_score": float(avg_sentiment_score) if avg_sentiment_score is not None else None,
            "used_fallback_quote": 1 if used_fallback_quote else 0,
            "used_fallback_news": 1 if used_fallback_news else 0,
            "evidence_snapshot_json": evidence_json,
            "status": "PENDING",
        }

        if self.deduplicate_same_day:
            if not self.overwrite_pending_same_day:
                day_str = extract_utc_day(dec_dt)
                same_day_row = self._conn.execute(
                    """
                    SELECT decision_id
                    FROM decision_records
                    WHERE substr(decided_at, 1, 10) = ? AND UPPER(ticker) = ?
                    ORDER BY decided_at DESC, rowid DESC
                    LIMIT 1
                    """,
                    (day_str, ticker_norm),
                ).fetchone()
                if same_day_row is not None:
                    self.last_record_action = "skipped_same_day_pending"
                    return str(same_day_row["decision_id"])

            allow_ov = (
                (not self.protect_verified_rows)
                if allow_overwrite_verified is None
                else bool(allow_overwrite_verified)
            )
            action, saved_id = upsert_decision_record_by_day_ticker(
                self._conn,
                record_payload,
                allow_overwrite_verified=allow_ov,
            )
            self.last_record_action = action
            return saved_id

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
                    record_payload["decision_id"],
                    record_payload["hypothesis_id"],
                    record_payload["ticker"],
                    record_payload["canonical_id"],
                    record_payload["decided_at"],
                    record_payload["horizon_seconds"],
                    record_payload["target_time"],
                    record_payload["decision_mode"],
                    record_payload["model_or_rule_id"],
                    record_payload["baseline_price"],
                    record_payload["predicted_direction"],
                    record_payload["predicted_delta_pct"],
                    record_payload["predicted_price"],
                    record_payload["raw_probability"],
                    record_payload["calibrated_probability"],
                    record_payload["calibration_bias_applied"],
                    record_payload["action_signal"],
                    record_payload["signal_reason"],
                    record_payload["matched_headlines_count"],
                    record_payload["avg_sentiment_score"],
                    record_payload["used_fallback_quote"],
                    record_payload["used_fallback_news"],
                    record_payload["evidence_snapshot_json"],
                ),
            )
        self.last_record_action = "inserted"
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
        DE: Verknuepft das Verifikationsergebnis mit der Entscheidung zur hypothesis_id und berechnet den Signal-Return.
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
        DE: Liefert verknuepfte Entscheidungs- und Ergebnisdatensaetze fuer Zeitraum und optionalen Ticker.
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
            sql += " AND UPPER(r.ticker) = UPPER(?)"
            params.append(str(ticker).strip())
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
