# File: src/wirtschaft_analyzer/v062_patch_kit.py
# Version: 0.6.2 | Release Date: 2026-12-21
# Author: Oleh Riabtsev (MasterUaKi)
# EN: Self-contained v0.6.2 upgrade kit (same-day journal dedup, 24-48h news
#     time-decay, 4% stop-loss / 10-day max-hold risk controls, ticker index).
# DE: Eigenstaendiges v0.6.2-Upgrade-Paket (Tages-Deduplizierung, 24-48h
#     News-Time-Decay, 4%-Stop-Loss / 10-Tage-Max-Hold, Ticker-News-Index).

from __future__ import annotations

from bisect import bisect_left, bisect_right, insort
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-21"


# =============================================================================
# 1. SAME-DAY DEDUPLICATION & UPSERT GUARD FOR DecisionJournalStore
# =============================================================================

class SameDayVerifiedConflictError(RuntimeError):
    """Raised when an operation tries to overwrite a VERIFIED decision row."""


def _table_exists(con: sqlite3.Connection, table_name: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None


def _table_columns(con: sqlite3.Connection, table_name: str) -> List[str]:
    return [r[1] for r in con.execute(f'PRAGMA table_info("{table_name}")').fetchall()]


def _parse_iso_utc(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    raw = str(value).strip()
    if not raw:
        return None
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def extract_utc_day(decided_at: Any) -> str:
    """Normalizes decided_at to YYYY-MM-DD in UTC (matching SQLite index)."""
    parsed = _parse_iso_utc(decided_at)
    if parsed is not None:
        return parsed.date().isoformat()
    raw = str(decided_at or "").strip()
    if len(raw) >= 10:
        return raw[:10]
    raise ValueError(f"Cannot extract UTC date from decided_at={decided_at!r}")


def backup_sqlite_online(db_path: Path, tag: str = "bak_v062") -> Path:
    """Creates a WAL-safe online SQLite backup alongside db_path."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    bak_path = db_path.parent / f"{db_path.name}.{tag}_{stamp}.sqlite"
    src = sqlite3.connect(str(db_path))
    dst = sqlite3.connect(str(bak_path))
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    return bak_path


def find_same_day_duplicates(con: sqlite3.Connection) -> List[Dict[str, Any]]:
    """Returns all (day, ticker) groups with more than one row."""
    rows = con.execute(
        """
        SELECT substr(decided_at, 1, 10) AS day,
               UPPER(ticker) AS ticker,
               COUNT(*) AS cnt
        FROM decision_records
        GROUP BY substr(decided_at, 1, 10), UPPER(ticker)
        HAVING COUNT(*) > 1
        ORDER BY day DESC, ticker ASC
        """
    ).fetchall()
    return [{"day": str(r[0]), "ticker": str(r[1]), "count": int(r[2])} for r in rows]


def _count_linked_outcomes(con: sqlite3.Connection, decision_ids: Sequence[str]) -> int:
    if not decision_ids or not _table_exists(con, "decision_outcomes"):
        return 0
    ph = ",".join("?" for _ in decision_ids)
    row = con.execute(
        f"SELECT COUNT(*) FROM decision_outcomes WHERE decision_id IN ({ph})",
        tuple(decision_ids),
    ).fetchone()
    return int(row[0]) if row else 0


def _run_dml_atomic(con: sqlite3.Connection, action: Callable[[], Any]) -> Any:
    """Runs DML atomically whether or not a transaction is already open."""
    if con.in_transaction:
        sp = "wa_v062_sp"
        con.execute(f"SAVEPOINT {sp}")
        try:
            res = action()
            con.execute(f"RELEASE SAVEPOINT {sp}")
            return res
        except Exception:
            con.execute(f"ROLLBACK TO SAVEPOINT {sp}")
            con.execute(f"RELEASE SAVEPOINT {sp}")
            raise
    with con:
        return action()


def upsert_decision_record_by_day_ticker(
    con: sqlite3.Connection,
    record: Mapping[str, Any],
    *,
    allow_overwrite_verified: bool = False,
) -> Tuple[str, str]:
    """
    Guarantees at most one PENDING decision per (UTC day, UPPER(ticker)).
    Raises SameDayVerifiedConflictError if an existing row is VERIFIED or
    already linked in decision_outcomes (unless allow_overwrite_verified=True).

    Returns (action, decision_id) where action is 'inserted' or 'replaced'.
    """
    for req_key in ("decision_id", "ticker", "decided_at"):
        if not record.get(req_key):
            raise ValueError(f"Missing required field {req_key!r} for upsert")

    cols = set(_table_columns(con, "decision_records"))
    payload: Dict[str, Any] = {}
    for k, v in record.items():
        if k not in cols:
            continue
        if isinstance(v, (dict, list)) and k.endswith("_json"):
            payload[k] = json.dumps(v, ensure_ascii=False)
        elif isinstance(v, bool):
            payload[k] = int(v)
        else:
            payload[k] = v

    parsed_dt = _parse_iso_utc(payload["decided_at"])
    if parsed_dt is not None:
        payload["decided_at"] = parsed_dt.isoformat()
    day = extract_utc_day(payload["decided_at"])
    ticker_up = str(payload["ticker"]).strip().upper()
    payload["ticker"] = ticker_up
    new_decision_id = str(payload["decision_id"])

    existing = con.execute(
        """
        SELECT decision_id, status
        FROM decision_records
        WHERE substr(decided_at, 1, 10) = ? AND UPPER(ticker) = ?
        """,
        (day, ticker_up),
    ).fetchall()

    existing_ids = [str(r[0]) for r in existing]
    verified_ids = [str(r[0]) for r in existing if str(r[1] or "").upper() == "VERIFIED"]
    linked_outcomes = _count_linked_outcomes(con, existing_ids)

    if (verified_ids or linked_outcomes > 0) and not allow_overwrite_verified:
        raise SameDayVerifiedConflictError(
            f"Refusing to overwrite protected row(s) for ({day}, {ticker_up}): "
            f"verified={verified_ids}, linked_outcomes={linked_outcomes}"
        )

    def _do_write() -> Tuple[str, str]:
        if existing_ids:
            ph = ",".join("?" for _ in existing_ids)
            if allow_overwrite_verified and _table_exists(con, "decision_outcomes"):
                con.execute(
                    f"DELETE FROM decision_outcomes WHERE decision_id IN ({ph})",
                    tuple(existing_ids),
                )
            con.execute(
                f"DELETE FROM decision_records WHERE decision_id IN ({ph})",
                tuple(existing_ids),
            )
            action = "replaced"
        else:
            action = "inserted"

        col_names = list(payload.keys())
        col_sql = ", ".join(f'"{c}"' for c in col_names)
        ph_sql = ", ".join("?" for _ in col_names)
        con.execute(
            f"INSERT INTO decision_records ({col_sql}) VALUES ({ph_sql})",
            tuple(payload[c] for c in col_names),
        )
        return action, new_decision_id

    return _run_dml_atomic(con, _do_write)


def cleanup_same_day_duplicates(
    db_path: Path,
    *,
    keep: str = "latest",
    dry_run: bool = True,
) -> Dict[str, Any]:
    """
    Removes duplicate unverified rows per (UTC day, ticker) across the DB.
    VERIFIED rows and rows referenced in decision_outcomes are always kept.
    Creates a WAL-safe backup before modifying the database.
    """
    if keep not in ("latest", "earliest"):
        raise ValueError("keep must be 'latest' or 'earliest'")

    con = sqlite3.connect(str(db_path))
    con.row_factory = sqlite3.Row
    try:
        dups = find_same_day_duplicates(con)
        to_delete: List[Dict[str, Any]] = []
        protected_groups: List[Dict[str, Any]] = []
        has_outcomes = _table_exists(con, "decision_outcomes")

        for grp in dups:
            rows = con.execute(
                """
                SELECT rowid AS _rid, decision_id, ticker, decided_at, status, action_signal
                FROM decision_records
                WHERE substr(decided_at, 1, 10) = ? AND UPPER(ticker) = ?
                ORDER BY decided_at ASC, rowid ASC
                """,
                (grp["day"], grp["ticker"]),
            ).fetchall()

            outcome_ids: Set[str] = set()
            if has_outcomes:
                all_ids = tuple(str(r["decision_id"]) for r in rows)
                ph = ",".join("?" for _ in all_ids)
                for orow in con.execute(
                    f"SELECT decision_id FROM decision_outcomes WHERE decision_id IN ({ph})",
                    all_ids,
                ).fetchall():
                    outcome_ids.add(str(orow[0]))

            protected = [
                r for r in rows
                if str(r["status"] or "").upper() == "VERIFIED" or str(r["decision_id"]) in outcome_ids
            ]
            unprotected = [
                r for r in rows
                if str(r["status"] or "").upper() != "VERIFIED" and str(r["decision_id"]) not in outcome_ids
            ]

            if protected:
                if len(protected) > 1:
                    protected_groups.append(
                        {"day": grp["day"], "ticker": grp["ticker"], "verified_count": len(protected)}
                    )
                for r in unprotected:
                    to_delete.append(
                        {
                            "decision_id": str(r["decision_id"]),
                            "day": grp["day"],
                            "ticker": grp["ticker"],
                            "decided_at": str(r["decided_at"]),
                            "reason": "unverified_duplicate_alongside_verified",
                        }
                    )
            else:
                keeper = unprotected[-1] if keep == "latest" else unprotected[0]
                for r in unprotected:
                    if str(r["decision_id"]) != str(keeper["decision_id"]):
                        to_delete.append(
                            {
                                "decision_id": str(r["decision_id"]),
                                "day": grp["day"],
                                "ticker": grp["ticker"],
                                "decided_at": str(r["decided_at"]),
                                "reason": f"duplicate_dropped_keep_{keep}",
                            }
                        )

        backup_file: Optional[str] = None
        deleted_count = 0
        if not dry_run and to_delete:
            backup_file = str(backup_sqlite_online(db_path, tag="bak_dedup_v062"))
            del_ids = tuple(item["decision_id"] for item in to_delete)
            with con:
                ph = ",".join("?" for _ in del_ids)
                cur = con.execute(
                    f"DELETE FROM decision_records WHERE decision_id IN ({ph})",
                    del_ids,
                )
                deleted_count = int(cur.rowcount or 0)

        remaining_dups = find_same_day_duplicates(con)
        return {
            "version": VERSION,
            "dry_run": dry_run,
            "duplicate_groups_found": len(dups),
            "planned_deletes": len(to_delete),
            "deleted_count": deleted_count,
            "backup_path": backup_file,
            "protected_verified_groups": protected_groups,
            "remaining_duplicate_groups": len(remaining_dups),
            "delete_preview": to_delete[:50],
        }
    finally:
        con.close()


def ensure_day_ticker_unique_index(
    con: sqlite3.Connection,
    *,
    index_name: str = "idx_decision_records_day_ticker",
    dry_run: bool = True,
) -> Dict[str, Any]:
    """
    Creates a unique SQLite expression index on (UTC date, UPPER(ticker))
    only after verifying zero existing duplicate pairs remain.
    """
    dups = find_same_day_duplicates(con)
    if dups:
        return {
            "status": "blocked_by_duplicates",
            "index_name": index_name,
            "duplicate_groups": len(dups),
            "sample": dups[:10],
        }
    if dry_run:
        return {
            "status": "ready_to_create",
            "index_name": index_name,
            "duplicate_groups": 0,
        }
    with con:
        con.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS "{index_name}"
            ON decision_records (substr(decided_at, 1, 10), UPPER(ticker))
            """
        )
    return {
        "status": "created_or_exists",
        "index_name": index_name,
        "duplicate_groups": 0,
    }


# =============================================================================
# 2. NEWS FRESHNESS TIME-DECAY (24-48H WITH WEEKEND FALLBACK)
# =============================================================================

@dataclass(frozen=True)
class NewsDecayConfig:
    half_life_hours: float = 24.0
    max_age_hours: float = 48.0
    min_fresh_items_before_fallback: int = 3
    fallback_max_age_hours: float = 96.0
    min_weight: float = 0.0
    unknown_timestamp_weight: float = 0.0
    future_skew_tolerance_minutes: float = 15.0

    def __post_init__(self) -> None:
        if self.half_life_hours <= 0.0:
            raise ValueError("half_life_hours must be positive")
        if self.max_age_hours <= 0.0:
            raise ValueError("max_age_hours must be positive")
        if self.fallback_max_age_hours < self.max_age_hours:
            raise ValueError("fallback_max_age_hours must be >= max_age_hours")
        if not (0.0 <= self.min_weight <= 1.0):
            raise ValueError("min_weight must be in [0.0, 1.0]")


def compute_news_decay_weight(
    published_at: Any,
    as_of: Any,
    config: NewsDecayConfig = NewsDecayConfig(),
    *,
    cutoff_hours_override: Optional[float] = None,
) -> float:
    """
    Computes exponential freshness weight: 0.5 ** (age_hours / half_life_hours).
    Returns 0.0 for items older than cutoff_hours or far in the future.
    """
    as_of_dt = _parse_iso_utc(as_of)
    if as_of_dt is None:
        raise ValueError(f"Invalid as_of timestamp: {as_of!r}")
    pub_dt = _parse_iso_utc(published_at)
    if pub_dt is None:
        return config.unknown_timestamp_weight

    age_hours = (as_of_dt - pub_dt).total_seconds() / 3600.0
    if age_hours < -(config.future_skew_tolerance_minutes / 60.0):
        return 0.0
    if age_hours < 0.0:
        age_hours = 0.0

    cutoff = cutoff_hours_override if cutoff_hours_override is not None else config.max_age_hours
    if age_hours > cutoff:
        return 0.0

    weight = math.pow(0.5, age_hours / config.half_life_hours)
    return max(config.min_weight, min(1.0, weight))


def _read_item_field(item: Any, key: str, fallbacks: Sequence[str] = ()) -> Any:
    if isinstance(item, Mapping):
        if key in item and item[key] is not None:
            return item[key]
        for fk in fallbacks:
            if fk in item and item[fk] is not None:
                return item[fk]
        for nested in ("metadata", "payload", "attributes"):
            sub = item.get(nested)
            if isinstance(sub, Mapping):
                if key in sub and sub[key] is not None:
                    return sub[key]
                for fk in fallbacks:
                    if fk in sub and sub[fk] is not None:
                        return sub[fk]
        return None
    val = getattr(item, key, None)
    if val is not None:
        return val
    for fk in fallbacks:
        val = getattr(item, fk, None)
        if val is not None:
            return val
    return None


def compute_time_decayed_sentiment(
    items: Sequence[Any],
    as_of: Any,
    config: NewsDecayConfig = NewsDecayConfig(),
    *,
    score_key: str = "sentiment_score",
    ts_key: str = "published_at",
) -> Dict[str, Any]:
    """
    Aggregates headline sentiment using 24-48h exponential decay.
    If fewer than min_fresh_items_before_fallback items remain inside
    max_age_hours (e.g. Monday morning after weekend), automatically widens
    the cutoff to fallback_max_age_hours while preserving exponential decay.
    """
    ts_fallbacks = ("event_time", "valid_from", "timestamp", "observed_at", "created_at")
    score_fallbacks = ("sentiment", "score", "polarity")

    parsed_items: List[Tuple[Any, float, Any]] = []
    skipped_no_score = 0
    for item in items:
        raw_score = _read_item_field(item, score_key, score_fallbacks)
        if raw_score is None:
            skipped_no_score += 1
            continue
        try:
            score = float(raw_score)
        except (TypeError, ValueError):
            skipped_no_score += 1
            continue
        if not math.isfinite(score):
            skipped_no_score += 1
            continue
        ts_val = _read_item_field(item, ts_key, ts_fallbacks)
        parsed_items.append((item, score, ts_val))

    def _score_pass(cutoff_h: float) -> Tuple[List[Dict[str, Any]], float, float, float]:
        scored: List[Dict[str, Any]] = []
        w_sum = 0.0
        w_sq_sum = 0.0
        ws_sum = 0.0
        for item, score, ts_val in parsed_items:
            w = compute_news_decay_weight(
                ts_val, as_of, config, cutoff_hours_override=cutoff_h
            )
            if w <= 0.0:
                continue
            w_sum += w
            w_sq_sum += w * w
            ws_sum += w * score
            scored.append({"item": item, "score": score, "weight": w, "timestamp": ts_val})
        return scored, w_sum, w_sq_sum, ws_sum

    cutoff_used = config.max_age_hours
    used_weekend_fallback = False
    scored, w_sum, w_sq_sum, ws_sum = _score_pass(cutoff_used)

    if (
        len(scored) < config.min_fresh_items_before_fallback
        and config.fallback_max_age_hours > config.max_age_hours
    ):
        fb_scored, fb_w_sum, fb_w_sq_sum, fb_ws_sum = _score_pass(config.fallback_max_age_hours)
        if len(fb_scored) > len(scored):
            scored, w_sum, w_sq_sum, ws_sum = fb_scored, fb_w_sum, fb_w_sq_sum, fb_ws_sum
            cutoff_used = config.fallback_max_age_hours
            used_weekend_fallback = True

    unweighted = (
        sum(s for _, s, _ in parsed_items) / len(parsed_items)
        if parsed_items
        else 0.0
    )
    weighted = (ws_sum / w_sum) if w_sum > 0.0 else 0.0
    ess = (w_sum * w_sum / w_sq_sum) if w_sq_sum > 0.0 else 0.0
    dropped_stale = max(0, len(parsed_items) - len(scored))

    return {
        "weighted_sentiment": round(weighted, 6),
        "unweighted_sentiment": round(unweighted, 6),
        "effective_sample_size": round(ess, 4),
        "total_items": len(items),
        "scored_candidates": len(parsed_items),
        "active_items": len(scored),
        "dropped_stale_items": dropped_stale,
        "skipped_no_score": skipped_no_score,
        "cutoff_hours_used": cutoff_used,
        "used_weekend_fallback": used_weekend_fallback,
        "weight_sum": round(w_sum, 6),
        "scored_items": scored,
    }


# =============================================================================
# 3. RISK CONTROLS: stop_loss_pct=4.0 & max_hold_days=10 + CASH-POOL SIMULATOR
# =============================================================================

@dataclass(frozen=True)
class RiskPolicyConfig:
    stop_loss_pct: float = 4.0
    max_hold_days: int = 10
    use_trading_days: bool = False
    exit_on_bearish_signal: bool = True
    max_single_position_share: float = 0.35
    allow_short: bool = False
    fee_per_order_eur: float = 0.0
    spread_bps_per_side: float = 0.0
    min_buy_order_eur: float = 0.0
    block_same_day_reentry: bool = True

    def __post_init__(self) -> None:
        if self.stop_loss_pct < 0.0:
            raise ValueError("stop_loss_pct must be >= 0.0")
        if self.max_hold_days < 0:
            raise ValueError("max_hold_days must be >= 0")
        if not (0.0 < self.max_single_position_share <= 1.0):
            raise ValueError("max_single_position_share must be in (0.0, 1.0]")
        if self.fee_per_order_eur < 0.0 or self.spread_bps_per_side < 0.0:
            raise ValueError("fees and spread must be >= 0.0")
        if self.min_buy_order_eur < 0.0:
            raise ValueError("min_buy_order_eur must be >= 0.0")


@dataclass
class PositionLot:
    ticker: str
    shares: float
    cost_basis_eur: float
    entry_date: date
    last_price: float
    trading_days_held: int = 0

    @property
    def avg_entry_price(self) -> float:
        if self.shares <= 0.0:
            return 0.0
        return self.cost_basis_eur / self.shares

    @property
    def market_value_eur(self) -> float:
        return self.shares * self.last_price


def evaluate_position_exit(
    avg_entry_price: float,
    current_price: float,
    entry_date: date,
    as_of_date: date,
    bearish_signal: bool,
    policy: RiskPolicyConfig = RiskPolicyConfig(),
    *,
    trading_days_held: Optional[int] = None,
) -> Optional[str]:
    """
    Evaluates exit triggers in strict priority order:
      1. 'stop_loss'     (drawdown <= -stop_loss_pct)
      2. 'max_hold_days' (held >= max_hold_days)
      3. 'bearish_flip'  (exit_on_bearish_signal and bearish_signal)
    Returns exit reason string or None to keep holding.
    """
    if policy.stop_loss_pct > 0.0 and avg_entry_price > 0.0 and current_price > 0.0:
        drawdown_pct = ((current_price - avg_entry_price) / avg_entry_price) * 100.0
        if drawdown_pct <= -abs(policy.stop_loss_pct) + 1e-12:
            return "stop_loss"

    if policy.max_hold_days > 0:
        if policy.use_trading_days and trading_days_held is not None:
            held = max(0, int(trading_days_held))
        else:
            held = max(0, (as_of_date - entry_date).days)
        if held >= policy.max_hold_days:
            return "max_hold_days"

    if policy.exit_on_bearish_signal and bearish_signal:
        return "bearish_flip"

    return None


def _parse_signal_entry(raw: Any) -> Tuple[str, str]:
    """Normalizes a signal entry (string or dict) to (ACTION, DIRECTION)."""
    if isinstance(raw, Mapping):
        act = str(raw.get("signal") or raw.get("action_signal") or "HOLD").upper()
        direction = str(raw.get("direction") or raw.get("predicted_direction") or "").upper()
        return act, direction
    token = str(raw or "HOLD").upper()
    if token in ("BUY", "UP"):
        return "BUY", "UP"
    if token in ("SELL", "DOWN"):
        return "SELL", "DOWN"
    return "HOLD", ""


def simulate_cash_pool_v062(
    *,
    trading_dates: Sequence[date],
    daily_prices: Mapping[date, Mapping[str, float]],
    daily_signals: Mapping[date, Mapping[str, Any]],
    daily_contribution_eur: float = 17.0,
    policy: RiskPolicyConfig = RiskPolicyConfig(),
) -> Dict[str, Any]:
    """
    Spot cash-pool portfolio simulator for v0.6.2 with stop-loss, max-hold-days,
    bearish-flip exits, 35% position cap, optional fees/spread and min order size.

    Note: Top-ups accumulate cost_basis_eur/shares while keeping entry_date
    anchored to the initial lot opening date so additions cannot reset max_hold_days.
    """
    if policy.allow_short:
        raise NotImplementedError("simulate_cash_pool_v062 supports spot long-only mode (allow_short=False)")

    spread_frac = policy.spread_bps_per_side / 10000.0
    fee = policy.fee_per_order_eur

    principal_eur = 0.0
    free_cash_eur = 0.0
    open_lots: Dict[str, PositionLot] = {}
    realized_pnl_by_ticker: Dict[str, float] = {}
    exit_log: List[Dict[str, Any]] = []

    executed_buys = 0
    executed_sells = 0
    bearish_flip_exits = 0
    stop_loss_exits = 0
    max_hold_exits = 0
    total_sell_proceeds_reinvested = 0.0
    total_fees_eur = 0.0
    total_spread_cost_eur = 0.0

    for cur_date in sorted(trading_dates):
        principal_eur += daily_contribution_eur
        free_cash_eur += daily_contribution_eur

        prices_today = {
            str(k).upper(): float(v)
            for k, v in (daily_prices.get(cur_date) or {}).items()
            if v is not None and float(v) > 0.0
        }
        sigs_today = {
            str(k).upper(): _parse_signal_entry(v)
            for k, v in (daily_signals.get(cur_date) or {}).items()
        }

        # 1. Advance holding age and mark open positions to market
        for tk, lot in open_lots.items():
            lot.trading_days_held += 1
            if tk in prices_today:
                lot.last_price = prices_today[tk]

        # 2. Evaluate exits (stop_loss -> max_hold_days -> bearish_flip)
        exited_today: Set[str] = set()
        for tk in sorted(list(open_lots.keys())):
            lot = open_lots[tk]
            act, direction = sigs_today.get(tk, ("HOLD", ""))
            bearish = act == "SELL" or direction == "DOWN"
            reason = evaluate_position_exit(
                avg_entry_price=lot.avg_entry_price,
                current_price=lot.last_price,
                entry_date=lot.entry_date,
                as_of_date=cur_date,
                bearish_signal=bearish,
                policy=policy,
                trading_days_held=lot.trading_days_held,
            )
            if reason is None:
                continue

            gross_mtm = lot.shares * lot.last_price
            sell_spread = gross_mtm * spread_frac
            gross_proceeds = gross_mtm - sell_spread
            order_fee = min(fee, gross_proceeds)
            net_proceeds = max(0.0, gross_proceeds - order_fee)

            pnl = net_proceeds - lot.cost_basis_eur
            realized_pnl_by_ticker[tk] = realized_pnl_by_ticker.get(tk, 0.0) + pnl
            free_cash_eur += net_proceeds
            total_sell_proceeds_reinvested += net_proceeds
            total_fees_eur += order_fee
            total_spread_cost_eur += sell_spread
            executed_sells += 1

            if reason == "stop_loss":
                stop_loss_exits += 1
            elif reason == "max_hold_days":
                max_hold_exits += 1
            elif reason == "bearish_flip":
                bearish_flip_exits += 1

            exit_log.append(
                {
                    "date": cur_date.isoformat(),
                    "ticker": tk,
                    "reason": reason,
                    "held_calendar_days": (cur_date - lot.entry_date).days,
                    "held_trading_days": lot.trading_days_held,
                    "avg_entry_price": round(lot.avg_entry_price, 6),
                    "exit_price": round(lot.last_price, 6),
                    "net_proceeds_eur": round(net_proceeds, 2),
                    "realized_pnl_eur": round(pnl, 4),
                }
            )
            del open_lots[tk]
            exited_today.add(tk)

        # 3. Allocate free cash across eligible BUY signals with 35% cap
        eligible_buys: List[str] = []
        for tk, (act, _dir) in sigs_today.items():
            if act != "BUY":
                continue
            if policy.block_same_day_reentry and tk in exited_today:
                continue
            if tk not in prices_today:
                continue
            eligible_buys.append(tk)

        if eligible_buys and free_cash_eur > 1e-6:
            invested_now = sum(l.market_value_eur for l in open_lots.values())
            equity_for_cap = free_cash_eur + invested_now
            cap_eur = policy.max_single_position_share * equity_for_cap
            min_thresh = max(policy.min_buy_order_eur, fee + 0.01)

            pending_buys = list(eligible_buys)
            while pending_buys and free_cash_eur >= min_thresh:
                equal_share = free_cash_eur / len(pending_buys)
                if equal_share < min_thresh:
                    # Batch remaining cash into first eligible ticker with enough room
                    placed_batch = False
                    for tk in pending_buys:
                        lot = open_lots.get(tk)
                        cur_val = lot.market_value_eur if lot else 0.0
                        room = max(0.0, cap_eur - cur_val)
                        alloc = min(room, free_cash_eur)
                        if alloc >= min_thresh:
                            _execute_spot_buy(
                                open_lots=open_lots,
                                ticker=tk,
                                price=prices_today[tk],
                                budget_eur=alloc,
                                cur_date=cur_date,
                                fee=fee,
                                spread_frac=spread_frac,
                            )
                            buy_spread = (alloc - fee) - ((alloc - fee) / (1.0 + spread_frac))
                            free_cash_eur -= alloc
                            total_fees_eur += fee
                            total_spread_cost_eur += buy_spread
                            executed_buys += 1
                            placed_batch = True
                            break
                    if not placed_batch:
                        break
                    pending_buys = [
                        tk for tk in pending_buys
                        if (open_lots[tk].market_value_eur if tk in open_lots else 0.0) + 1e-6 < cap_eur
                    ]
                    continue

                next_pending: List[str] = []
                progressed = False
                for tk in pending_buys:
                    lot = open_lots.get(tk)
                    cur_val = lot.market_value_eur if lot else 0.0
                    room = max(0.0, cap_eur - cur_val)
                    alloc = min(equal_share, room, free_cash_eur)
                    if alloc < min_thresh:
                        continue
                    _execute_spot_buy(
                        open_lots=open_lots,
                        ticker=tk,
                        price=prices_today[tk],
                        budget_eur=alloc,
                        cur_date=cur_date,
                        fee=fee,
                        spread_frac=spread_frac,
                    )
                    buy_spread = (alloc - fee) - ((alloc - fee) / (1.0 + spread_frac))
                    free_cash_eur -= alloc
                    total_fees_eur += fee
                    total_spread_cost_eur += buy_spread
                    executed_buys += 1
                    progressed = True
                    if open_lots[tk].market_value_eur + 1e-6 < cap_eur:
                        next_pending.append(tk)
                if not progressed:
                    break
                pending_buys = next_pending

    invested_equity = sum(l.market_value_eur for l in open_lots.values())
    current_equity = free_cash_eur + invested_equity
    strategy_pnl = current_equity - principal_eur
    roi_pct = (strategy_pnl / principal_eur * 100.0) if principal_eur > 0.0 else 0.0
    util_pct = (invested_equity / current_equity * 100.0) if current_equity > 0.0 else 0.0

    per_ticker_pnl: Dict[str, float] = {k: round(v, 4) for k, v in realized_pnl_by_ticker.items()}
    for tk, lot in open_lots.items():
        unrealized = lot.market_value_eur - lot.cost_basis_eur
        per_ticker_pnl[tk] = round(per_ticker_pnl.get(tk, 0.0) + unrealized, 4)

    return {
        "version": VERSION,
        "allocation_mode": "spot_cash_pool_reinvest",
        "stop_loss_pct": policy.stop_loss_pct,
        "max_hold_days": policy.max_hold_days,
        "exit_on_bearish_signal": policy.exit_on_bearish_signal,
        "max_single_position_share": policy.max_single_position_share,
        "fee_per_order_eur": policy.fee_per_order_eur,
        "spread_bps_per_side": policy.spread_bps_per_side,
        "min_buy_order_eur": policy.min_buy_order_eur,
        "principal_eur": round(principal_eur, 2),
        "free_cash_eur": round(free_cash_eur, 2),
        "invested_equity_eur": round(invested_equity, 2),
        "current_equity_eur": round(current_equity, 2),
        "strategy_pnl_eur": round(strategy_pnl, 2),
        "roi_pct": round(roi_pct, 2),
        "capital_utilization_pct": round(util_pct, 1),
        "executed_buys": executed_buys,
        "executed_sells": executed_sells,
        "bearish_flip_exits": bearish_flip_exits,
        "stop_loss_exits": stop_loss_exits,
        "max_hold_exits": max_hold_exits,
        "total_fees_eur": round(total_fees_eur, 2),
        "total_spread_cost_eur": round(total_spread_cost_eur, 2),
        "total_sell_proceeds_reinvested_eur": round(total_sell_proceeds_reinvested, 2),
        "open_positions_eur": {tk: round(lot.market_value_eur, 2) for tk, lot in sorted(open_lots.items())},
        "per_ticker_pnl_eur": dict(sorted(per_ticker_pnl.items())),
        "exit_log": exit_log,
    }


def _execute_spot_buy(
    *,
    open_lots: Dict[str, PositionLot],
    ticker: str,
    price: float,
    budget_eur: float,
    cur_date: date,
    fee: float,
    spread_frac: float,
) -> None:
    net_for_asset = max(0.0, budget_eur - fee)
    effective_buy_price = price * (1.0 + spread_frac)
    shares_bought = net_for_asset / effective_buy_price
    if ticker in open_lots:
        lot = open_lots[ticker]
        lot.shares += shares_bought
        lot.cost_basis_eur += budget_eur
        lot.last_price = price
    else:
        open_lots[ticker] = PositionLot(
            ticker=ticker,
            shares=shares_bought,
            cost_basis_eur=budget_eur,
            entry_date=cur_date,
            last_price=price,
            trading_days_held=0,
        )


# =============================================================================
# 4. INVERTED TICKER NEWS INDEX (REPLACING O(N) list_nodes() FULL SCANS)
# =============================================================================

def _extract_node_id(node: Any) -> Optional[str]:
    val = _read_item_field(node, "node_id", ("id", "event_id", "uid"))
    return str(val) if val is not None and str(val) != "" else None


def _extract_tickers(node: Any) -> Tuple[str, ...]:
    found: Set[str] = set()
    for key in ("ticker", "symbol"):
        raw = _read_item_field(node, key)
        if raw:
            for part in str(raw).split(","):
                tok = part.strip().upper()
                if tok:
                    found.add(tok)
    for key in ("tickers", "symbols"):
        raw = _read_item_field(node, key)
        if isinstance(raw, (list, tuple, set)):
            for elem in raw:
                tok = str(elem).strip().upper()
                if tok:
                    found.add(tok)
        elif isinstance(raw, str) and raw.strip():
            for part in raw.split(","):
                tok = part.strip().upper()
                if tok:
                    found.add(tok)
    return tuple(sorted(found))


def _extract_epoch_seconds(node: Any) -> float:
    raw = _read_item_field(
        node,
        "published_at",
        ("event_time", "valid_from", "timestamp", "observed_at", "created_at"),
    )
    dt = _parse_iso_utc(raw)
    return dt.timestamp() if dt is not None else 0.0


def _remove_sorted_pair(
    ts_list: List[float], id_list: List[str], ts_val: float, node_id: str
) -> bool:
    pos = bisect_left(ts_list, ts_val)
    while pos < len(ts_list) and ts_list[pos] == ts_val:
        if id_list[pos] == node_id:
            del ts_list[pos]
            del id_list[pos]
            return True
        pos += 1
    return False


@dataclass
class TickerNewsIndex:
    """
    Incremental inverted index mapping UPPER(ticker) -> timestamp-sorted node IDs.
    Turns repeated per-day O(N) list_nodes() scans into O(log K + M) range queries.
    """

    _nodes_by_id: Dict[str, Any] = field(default_factory=dict)
    _tickers_by_id: Dict[str, Tuple[str, ...]] = field(default_factory=dict)
    _ts_by_id: Dict[str, float] = field(default_factory=dict)
    _sorted_ts: Dict[str, List[float]] = field(default_factory=dict)
    _sorted_ids: Dict[str, List[str]] = field(default_factory=dict)
    _unindexed_ids: Set[str] = field(default_factory=set)
    _queries_served: int = 0
    _rebuilds: int = 0

    def clear(self) -> None:
        self._nodes_by_id.clear()
        self._tickers_by_id.clear()
        self._ts_by_id.clear()
        self._sorted_ts.clear()
        self._sorted_ids.clear()
        self._unindexed_ids.clear()

    def rebuild(self, nodes: Iterable[Any]) -> None:
        self.clear()
        for node in nodes:
            self.index_node(node)
        self._rebuilds += 1

    def remove_node(self, node_id: str) -> bool:
        nid = str(node_id)
        if nid not in self._nodes_by_id:
            return False
        old_ts = self._ts_by_id.pop(nid, 0.0)
        old_tickers = self._tickers_by_id.pop(nid, ())
        for tk in old_tickers:
            ts_list = self._sorted_ts.get(tk)
            id_list = self._sorted_ids.get(tk)
            if ts_list is not None and id_list is not None:
                _remove_sorted_pair(ts_list, id_list, old_ts, nid)
                if not ts_list:
                    del self._sorted_ts[tk]
                    del self._sorted_ids[tk]
        self._unindexed_ids.discard(nid)
        del self._nodes_by_id[nid]
        return True

    def index_node(self, node: Any) -> Optional[str]:
        nid = _extract_node_id(node)
        if nid is None:
            return None
        if nid in self._nodes_by_id:
            self.remove_node(nid)

        ts_val = _extract_epoch_seconds(node)
        tickers = _extract_tickers(node)
        self._nodes_by_id[nid] = node
        self._ts_by_id[nid] = ts_val
        self._tickers_by_id[nid] = tickers

        if not tickers:
            self._unindexed_ids.add(nid)
            return nid

        for tk in tickers:
            ts_list = self._sorted_ts.setdefault(tk, [])
            id_list = self._sorted_ids.setdefault(tk, [])
            pos = bisect_right(ts_list, ts_val)
            ts_list.insert(pos, ts_val)
            id_list.insert(pos, nid)
        return nid

    def query_ticker(
        self,
        ticker: str,
        *,
        start_time: Any = None,
        end_time: Any = None,
    ) -> List[Any]:
        self._queries_served += 1
        tk = str(ticker).strip().upper()
        ts_list = self._sorted_ts.get(tk)
        if not ts_list:
            return []
        id_list = self._sorted_ids[tk]
        lo = 0
        hi = len(ts_list)
        if start_time is not None:
            st = _parse_iso_utc(start_time)
            if st is not None:
                lo = bisect_left(ts_list, st.timestamp())
        if end_time is not None:
            et = _parse_iso_utc(end_time)
            if et is not None:
                hi = bisect_right(ts_list, et.timestamp())
        if lo >= hi:
            return []
        return [self._nodes_by_id[nid] for nid in id_list[lo:hi] if nid in self._nodes_by_id]

    def query_ticker_with_decay(
        self,
        ticker: str,
        as_of: Any,
        decay_config: NewsDecayConfig = NewsDecayConfig(),
        *,
        score_key: str = "sentiment_score",
        ts_key: str = "published_at",
    ) -> Dict[str, Any]:
        as_of_dt = _parse_iso_utc(as_of)
        if as_of_dt is None:
            raise ValueError(f"Invalid as_of timestamp: {as_of!r}")
        lookback_h = max(decay_config.max_age_hours, decay_config.fallback_max_age_hours)
        start_ep = as_of_dt.timestamp() - (lookback_h * 3600.0)
        start_dt = datetime.fromtimestamp(start_ep, tz=timezone.utc)
        candidates = self.query_ticker(ticker, start_time=start_dt, end_time=as_of_dt)
        return compute_time_decayed_sentiment(
            candidates, as_of_dt, decay_config, score_key=score_key, ts_key=ts_key
        )

    def stats(self) -> Dict[str, Any]:
        return {
            "version": VERSION,
            "indexed_nodes": len(self._nodes_by_id),
            "ticker_keys": len(self._sorted_ts),
            "unindexed_nodes": len(self._unindexed_ids),
            "queries_served": self._queries_served,
            "rebuilds": self._rebuilds,
        }


def install_temporal_graph_news_index(graph_cls: Optional[type] = None) -> bool:
    """
    Patches TemporalEventGraph with an incremental TickerNewsIndex plus a
    mutation-invalidated list_nodes() compatibility cache.
    Returns True if newly installed or already active, False if class missing.
    """
    if graph_cls is None:
        try:
            from pycognition.temporal.graph import TemporalEventGraph as graph_cls  # type: ignore
        except ImportError:
            return False

    if getattr(graph_cls, "_wa_v062_indexed", False):
        return True

    orig_list_nodes = graph_cls.list_nodes  # type: ignore[attr-defined]

    def _ensure_index(self: Any) -> TickerNewsIndex:
        idx = getattr(self, "_wa_v062_news_index", None)
        if idx is None or getattr(self, "_wa_v062_dirty", True):
            if idx is None:
                idx = TickerNewsIndex()
                self._wa_v062_news_index = idx
            raw_nodes = orig_list_nodes(self)
            self._wa_v062_list_cache = raw_nodes
            idx.rebuild(raw_nodes)
            self._wa_v062_dirty = False
        return idx

    def _cached_list_nodes(self: Any) -> Any:
        cache = getattr(self, "_wa_v062_list_cache", None)
        if cache is not None:
            return cache
        res = orig_list_nodes(self)
        self._wa_v062_list_cache = res
        return res

    def _query_news_by_ticker(
        self: Any,
        ticker: str,
        start_time: Any = None,
        end_time: Any = None,
    ) -> List[Any]:
        return _ensure_index(self).query_ticker(
            ticker, start_time=start_time, end_time=end_time
        )

    def _news_index_stats(self: Any) -> Dict[str, Any]:
        return _ensure_index(self).stats()

    graph_cls.list_nodes = _cached_list_nodes  # type: ignore[attr-defined]
    graph_cls.query_news_by_ticker = _query_news_by_ticker  # type: ignore[attr-defined]
    graph_cls.news_index_stats = _news_index_stats  # type: ignore[attr-defined]

    node_mutators = ("add_node", "update_node", "upsert_node", "save_node")
    delete_mutators = ("delete_node", "remove_node")
    other_mutators = (
        "ingest_observation",
        "add_observation",
        "upsert_observation",
        "record_observation",
        "save_observation",
    )

    for name in node_mutators:
        orig_fn = getattr(graph_cls, name, None)
        if not callable(orig_fn):
            continue

        def _make_node_wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            def _wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
                res = fn(self, *args, **kwargs)
                self._wa_v062_list_cache = None
                idx = getattr(self, "_wa_v062_news_index", None)
                if idx is not None and not getattr(self, "_wa_v062_dirty", False):
                    candidate = res if _extract_node_id(res) else (args[0] if args else kwargs.get("node"))
                    if candidate is not None and idx.index_node(candidate) is not None:
                        return res
                    self._wa_v062_dirty = True
                return res
            return _wrapped

        setattr(graph_cls, name, _make_node_wrap(orig_fn))

    for name in delete_mutators:
        orig_fn = getattr(graph_cls, name, None)
        if not callable(orig_fn):
            continue

        def _make_del_wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            def _wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
                res = fn(self, *args, **kwargs)
                self._wa_v062_list_cache = None
                idx = getattr(self, "_wa_v062_news_index", None)
                if idx is not None and not getattr(self, "_wa_v062_dirty", False):
                    raw_id = args[0] if args else kwargs.get("node_id")
                    nid = raw_id if isinstance(raw_id, str) else _extract_node_id(raw_id)
                    if nid is not None:
                        idx.remove_node(nid)
                        return res
                    self._wa_v062_dirty = True
                return res
            return _wrapped

        setattr(graph_cls, name, _make_del_wrap(orig_fn))

    for name in other_mutators:
        orig_fn = getattr(graph_cls, name, None)
        if not callable(orig_fn):
            continue

        def _make_dirty_wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            def _wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
                res = fn(self, *args, **kwargs)
                self._wa_v062_list_cache = None
                self._wa_v062_dirty = True
                return res
            return _wrapped

        setattr(graph_cls, name, _make_dirty_wrap(orig_fn))

    graph_cls._wa_v062_indexed = True  # type: ignore[attr-defined]
    return True
