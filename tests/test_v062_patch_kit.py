# File: tests/test_v062_patch_kit.py
# Version: 0.6.2 | Release Date: 2026-12-21
# Author: Oleh Riabtsev (MasterUaKi)
# EN: Unit test suite verifying all v0.6.2 patch kit features.
# DE: Modultest-Suite zur Pruefung aller Funktionen des v0.6.2-Patch-Kits.

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import pytest

from wirtschaft_analyzer.v062_patch_kit import (
    NewsDecayConfig,
    RiskPolicyConfig,
    SameDayVerifiedConflictError,
    TickerNewsIndex,
    cleanup_same_day_duplicates,
    compute_news_decay_weight,
    compute_time_decayed_sentiment,
    ensure_day_ticker_unique_index,
    evaluate_position_exit,
    find_same_day_duplicates,
    install_temporal_graph_news_index,
    simulate_cash_pool_v062,
    upsert_decision_record_by_day_ticker,
)


def _create_journal_db(db_path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(str(db_path))
    con.execute(
        """
        CREATE TABLE decision_records (
            decision_id TEXT PRIMARY KEY,
            hypothesis_id TEXT,
            ticker TEXT,
            canonical_id TEXT,
            decided_at TEXT,
            horizon_seconds INTEGER,
            target_time TEXT,
            decision_mode TEXT,
            model_or_rule_id TEXT,
            baseline_price REAL,
            predicted_direction TEXT,
            predicted_delta_pct REAL,
            predicted_price REAL,
            raw_probability REAL,
            calibrated_probability REAL,
            calibration_bias_applied REAL,
            action_signal TEXT,
            signal_reason TEXT,
            matched_headlines_count INTEGER,
            avg_sentiment_score REAL,
            used_fallback_quote INTEGER,
            used_fallback_news INTEGER,
            evidence_snapshot_json TEXT,
            status TEXT
        )
        """
    )
    con.execute(
        """
        CREATE TABLE decision_outcomes (
            decision_id TEXT PRIMARY KEY,
            verified_at TEXT,
            actual_price REAL,
            actual_direction TEXT,
            actual_delta_pct REAL,
            signal_return_pct REAL,
            direction_correct INTEGER,
            brier_score REAL,
            absolute_error REAL,
            root_cause TEXT,
            healing_action TEXT,
            diagnostic_notes TEXT
        )
        """
    )
    con.commit()
    return con


def test_same_day_upsert_and_dedup_guard(tmp_path: Path) -> None:
    db_path = tmp_path / "decision_journal.db"
    con = _create_journal_db(db_path)
    try:
        # Insert two PENDING rows for same day & ticker via raw SQL to simulate legacy Run-1/Run-2 mixing
        con.execute(
            "INSERT INTO decision_records (decision_id, hypothesis_id, ticker, decided_at, action_signal, status) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("dec_1", "hyp_1", "SIE.DE", "2026-12-21T06:20:00+00:00", "HOLD", "PENDING"),
        )
        con.execute(
            "INSERT INTO decision_records (decision_id, hypothesis_id, ticker, decided_at, action_signal, status) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("dec_2", "hyp_2", "sie.de", "2026-12-21T06:21:00+00:00", "BUY", "PENDING"),
        )
        con.commit()
        assert find_same_day_duplicates(con) == [{"day": "2026-12-21", "ticker": "SIE.DE", "count": 2}]
        assert ensure_day_ticker_unique_index(con, dry_run=False)["status"] == "blocked_by_duplicates"
    finally:
        con.close()

    dry = cleanup_same_day_duplicates(db_path, keep="latest", dry_run=True)
    assert dry["planned_deletes"] == 1 and dry["deleted_count"] == 0

    applied = cleanup_same_day_duplicates(db_path, keep="latest", dry_run=False)
    assert applied["deleted_count"] == 1
    assert applied["remaining_duplicate_groups"] == 0
    assert applied["backup_path"] is not None and Path(applied["backup_path"]).exists()

    con = sqlite3.connect(str(db_path))
    try:
        assert ensure_day_ticker_unique_index(con, dry_run=False)["status"] == "created_or_exists"
        # Replace PENDING row with newer same-day signal
        action, new_id = upsert_decision_record_by_day_ticker(
            con,
            {
                "decision_id": "dec_3",
                "hypothesis_id": "hyp_3",
                "ticker": "SIE.DE",
                "decided_at": "2026-12-21T07:00:00+00:00",
                "action_signal": "SELL",
                "evidence_snapshot_json": {"note": "updated"},
                "status": "PENDING",
            },
        )
        assert action == "replaced" and new_id == "dec_3"
        cnt = con.execute("SELECT COUNT(*) FROM decision_records WHERE ticker = 'SIE.DE'").fetchone()[0]
        assert cnt == 1

        # Protect VERIFIED rows from overwrite
        con.execute("UPDATE decision_records SET status = 'VERIFIED' WHERE decision_id = 'dec_3'")
        con.commit()
        with pytest.raises(SameDayVerifiedConflictError):
            upsert_decision_record_by_day_ticker(
                con,
                {
                    "decision_id": "dec_4",
                    "ticker": "SIE.DE",
                    "decided_at": "2026-12-21T08:00:00+00:00",
                    "action_signal": "BUY",
                    "status": "PENDING",
                },
            )
    finally:
        con.close()


def test_news_time_decay_24_48h_and_weekend_fallback() -> None:
    as_of = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)
    cfg = NewsDecayConfig(half_life_hours=24.0, max_age_hours=48.0, min_fresh_items_before_fallback=3)

    assert compute_news_decay_weight(as_of, as_of, cfg) == pytest.approx(1.0)
    assert compute_news_decay_weight(as_of - timedelta(hours=24), as_of, cfg) == pytest.approx(0.5)
    assert compute_news_decay_weight(as_of - timedelta(hours=48), as_of, cfg) == pytest.approx(0.25)
    assert compute_news_decay_weight(as_of - timedelta(hours=49), as_of, cfg) == 0.0

    items = [
        {"published_at": (as_of - timedelta(hours=0)).isoformat(), "sentiment_score": 1.0},
        {"published_at": (as_of - timedelta(hours=24)).isoformat(), "sentiment_score": 1.0},
        {"published_at": (as_of - timedelta(hours=48)).isoformat(), "sentiment_score": -1.0},
        {"published_at": (as_of - timedelta(hours=72)).isoformat(), "sentiment_score": -1.0},
    ]
    res = compute_time_decayed_sentiment(items, as_of, cfg)
    assert res["dropped_stale_items"] == 1
    assert res["used_weekend_fallback"] is False
    assert res["unweighted_sentiment"] == pytest.approx(0.0)
    assert res["weighted_sentiment"] == pytest.approx(1.25 / 1.75, rel=1e-4)

    # Fewer than 3 fresh items -> weekend fallback widens cutoff to 96h
    monday_items = [
        {"published_at": (as_of - timedelta(hours=2)).isoformat(), "sentiment_score": 0.8},
        {"published_at": (as_of - timedelta(hours=60)).isoformat(), "sentiment_score": -0.5},
        {"published_at": (as_of - timedelta(hours=66)).isoformat(), "sentiment_score": -0.5},
    ]
    fb = compute_time_decayed_sentiment(monday_items, as_of, cfg)
    assert fb["used_weekend_fallback"] is True
    assert fb["cutoff_hours_used"] == 96.0
    assert fb["active_items"] == 3
    assert fb["weighted_sentiment"] > 0.0  # Fresh Monday news dominates old Friday headlines


def test_stop_loss_4pct_and_max_hold_10_days() -> None:
    pol = RiskPolicyConfig(stop_loss_pct=4.0, max_hold_days=10)
    d0 = date(2026, 12, 1)

    assert evaluate_position_exit(100.0, 96.01, d0, d0 + timedelta(days=1), False, pol) is None
    assert evaluate_position_exit(100.0, 96.00, d0, d0 + timedelta(days=1), False, pol) == "stop_loss"
    assert evaluate_position_exit(100.0, 102.0, d0, d0 + timedelta(days=9), False, pol) is None
    assert evaluate_position_exit(100.0, 102.0, d0, d0 + timedelta(days=10), False, pol) == "max_hold_days"
    assert evaluate_position_exit(100.0, 95.0, d0, d0 + timedelta(days=12), True, pol) == "stop_loss"

    dates = [date(2026, 12, i) for i in range(1, 13)]
    prices = {
        d: {"AAA.DE": 95.9 if d == date(2026, 12, 3) else (96.01 if d == date(2026, 12, 2) else 100.0), "BBB.DE": 100.0}
        for d in dates
    }
    signals = {
        d: {
            "AAA.DE": "BUY" if d <= date(2026, 12, 3) else "HOLD",
            "BBB.DE": "BUY" if d in (date(2026, 12, 1), date(2026, 12, 5)) else "HOLD",
        }
        for d in dates
    }
    exec_policy = RiskPolicyConfig(
        stop_loss_pct=4.0,
        max_hold_days=10,
        fee_per_order_eur=0.75,
        spread_bps_per_side=10.0,
        min_buy_order_eur=50.0,
    )

    # Case 1: With 100 EUR/day and 35% cap (35 EUR < min_buy_order_eur=50 EUR),
    # Day 1 skips buying; AAA.DE enters on Day 2 at 96.01 (net avg ~97.15),
    # so Day 3 (95.9, ~-1.28%) rightly stays below the -4% stop-loss threshold.
    sim_capped = simulate_cash_pool_v062(
        trading_dates=dates,
        daily_prices=prices,
        daily_signals=signals,
        daily_contribution_eur=100.0,
        policy=exec_policy,
    )
    assert sim_capped["stop_loss_exits"] == 0

    # Case 2: With 200 EUR/day (35% cap = 70 EUR >= 50 EUR), both enter on Day 1 at 100.0
    # (net avg_entry ~101.18 including fee+spread). On Day 2 (96.01, ~-5.11% net),
    # stop-loss triggers and blocks same-day BUY reentry; AAA.DE re-enters on Day 3.
    # BBB.DE top-up on Day 5 preserves entry_date=2026-12-01 and exits on Day 11 (max_hold_days).
    sim = simulate_cash_pool_v062(
        trading_dates=dates,
        daily_prices=prices,
        daily_signals=signals,
        daily_contribution_eur=200.0,
        policy=exec_policy,
    )
    assert sim["stop_loss_exits"] == 1
    assert sim["max_hold_exits"] == 1
    assert sim["executed_buys"] == 4
    assert sim["executed_sells"] == 2
    assert sim["exit_log"][0]["ticker"] == "AAA.DE"
    assert sim["exit_log"][0]["date"] == "2026-12-02"
    assert sim["exit_log"][0]["reason"] == "stop_loss"
    assert sim["exit_log"][1]["ticker"] == "BBB.DE"
    assert sim["exit_log"][1]["date"] == "2026-12-11"
    assert sim["exit_log"][1]["reason"] == "max_hold_days"
    assert abs((sim["invested_equity_eur"] + sim["free_cash_eur"]) - sim["current_equity_eur"]) < 0.02
    assert abs(sum(sim["per_ticker_pnl_eur"].values()) - sim["strategy_pnl_eur"]) < 0.05


def test_inverted_ticker_news_index_and_graph_patch() -> None:
    base = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    raw_nodes = []
    for i in range(300):
        tk = f"T{i % 10}.DE"
        raw_nodes.append(
            {
                "node_id": f"n_{i}",
                "ticker": tk,
                "published_at": (base + timedelta(hours=i)).isoformat(),
                "sentiment_score": 0.5 if i % 2 == 0 else -0.5,
            }
        )

    idx = TickerNewsIndex()
    idx.rebuild(raw_nodes)
    start = base + timedelta(hours=50)
    end = base + timedelta(hours=180)
    fast = idx.query_ticker("t3.de", start_time=start, end_time=end)
    expected = [
        n for n in raw_nodes
        if n["ticker"] == "T3.DE" and start <= datetime.fromisoformat(n["published_at"]) <= end
    ]
    assert [n["node_id"] for n in fast] == [n["node_id"] for n in expected]

    # Test update and delete consistency
    idx.index_node({"node_id": "n_3", "ticker": "T9.DE", "published_at": base.isoformat(), "sentiment_score": 1.0})
    assert all(n["node_id"] != "n_3" for n in idx.query_ticker("T3.DE"))
    assert any(n["node_id"] == "n_3" for n in idx.query_ticker("T9.DE"))
    assert idx.remove_node("n_3") is True
    assert idx.stats()["indexed_nodes"] == 299

    # Test TemporalEventGraph-like wrapper installation
    class FakeGraph:
        def __init__(self) -> None:
            self._items = list(raw_nodes)

        def list_nodes(self):
            return list(self._items)

        def add_node(self, node):
            self._items.append(node)
            return node

        def delete_node(self, node_id):
            self._items = [x for x in self._items if x["node_id"] != node_id]

    assert install_temporal_graph_news_index(FakeGraph) is True
    g = FakeGraph()
    assert len(g.query_news_by_ticker("T0.DE")) == 30
    g.add_node({"node_id": "n_new", "ticker": "T0.DE", "published_at": (base + timedelta(days=20)).isoformat()})
    assert len(g.query_news_by_ticker("T0.DE")) == 31
    g.delete_node("n_new")
    assert len(g.query_news_by_ticker("T0.DE")) == 30
