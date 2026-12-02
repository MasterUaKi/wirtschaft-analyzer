# File: tests/test_token_tracker.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Compact pytest suite for TokenEconomicsTracker, load_token_pricing_config, and DeepSeekUsageInterceptor.
# DE: Kompakte Pytest-Suite für TokenEconomicsTracker, load_token_pricing_config und DeepSeekUsageInterceptor.

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
import pytest

from wirtschaft_analyzer.journal import DecisionJournalStore
from wirtschaft_analyzer.token_tracker import (
    DeepSeekUsageInterceptor,
    ModelPricing,
    TokenEconomicsTracker,
    load_token_pricing_config,
)


def test_load_token_pricing_config_from_json_and_fallback(tmp_path: Path) -> None:
    """
    EN: Verifies token_pricing loading from strategy JSON and fallback defaults when file is missing.
    DE: Prüft das Laden von token_pricing aus der Strategie-JSON sowie Standardwerte bei fehlender Datei.
    """
    cfg_path = tmp_path / "strategy_pricing.json"
    cfg_path.write_text(
        json.dumps(
            {
                "version": "0.3.6",
                "token_pricing": {
                    "eur_per_usd": 0.90,
                    "current_model": {
                        "model_name": "deepseek-reasoner",
                        "input_per_1m_usd": 0.55,
                        "output_per_1m_usd": 2.19,
                    },
                    "expensive_openai_model": {
                        "model_name": "openai-o1-pro",
                        "input_per_1m_usd": 150.0,
                        "output_per_1m_usd": 600.0,
                    },
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    loaded = load_token_pricing_config(config_path=cfg_path)
    assert loaded.eur_per_usd == pytest.approx(0.90)
    assert loaded.current_model.model_name == "deepseek-reasoner"
    assert loaded.current_model.input_per_1m_usd == pytest.approx(0.55)
    assert loaded.current_model.output_per_1m_usd == pytest.approx(2.19)
    assert loaded.expensive_openai_model.model_name == "openai-o1-pro"
    assert loaded.expensive_openai_model.input_per_1m_usd == pytest.approx(150.0)
    assert loaded.expensive_openai_model.output_per_1m_usd == pytest.approx(600.0)

    fallback = load_token_pricing_config(config_path=tmp_path / "nonexistent.json")
    assert fallback.current_model.model_name == "deepseek-chat"
    assert fallback.expensive_openai_model.output_per_1m_usd == pytest.approx(600.0)


def test_token_tracker_cumulative_spent_and_savings_math(tmp_path: Path) -> None:
    """
    EN: Verifies cumulative token accounting, System 1 + System 2 savings, and cost comparison
        between current model and most expensive OpenAI model.
    DE: Prüft kumulative Token-Erfassung, System-1/2-Einsparungen und Kostenvergleich zwischen
        aktuellem Modell und teuerstem OpenAI-Modell.
    """
    tracker = TokenEconomicsTracker(tmp_path / "token_ledger.db")

    tracker.record_run(
        run_date="2026-11-30",
        model_name="deepseek-chat",
        decisions_total=10,
        sys1_decisions=7,
        sys2_decisions=3,
        ingested_news_count=700,
        prompt_tokens=2000,
        completion_tokens=400,
    )
    tracker.record_run(
        run_date="2026-12-01",
        model_name="deepseek-chat",
        decisions_total=10,
        sys1_decisions=8,
        sys2_decisions=2,
        ingested_news_count=800,
        prompt_tokens=1500,
        completion_tokens=300,
    )

    report = tracker.build_cumulative_report(
        current_pricing=ModelPricing("deepseek-chat", input_per_1m_usd=0.27, output_per_1m_usd=1.10),
        expensive_openai_pricing=ModelPricing("openai-o1-pro", input_per_1m_usd=150.0, output_per_1m_usd=600.0),
        eur_per_usd=0.92,
    )

    spent = report["spent_since_start"]
    saved_cur = report["saved_with_sys1_sys2_current_model"]
    saved_oai = report["saved_with_most_expensive_openai"]

    assert report["runs_recorded"] == 2
    assert spent["prompt_tokens_spent"] == 3500
    assert spent["completion_tokens_spent"] == 700
    assert spent["total_tokens_spent"] == 4200
    assert spent["money_spent_usd"] == pytest.approx((3500 / 1e6) * 0.27 + (700 / 1e6) * 1.10)

    assert saved_cur["tokens_saved_total"] > 0
    assert saved_cur["tokens_saved_by_system1"] > 0
    assert saved_cur["money_saved_usd"] > spent["money_spent_usd"]
    assert saved_oai["money_saved_usd"] > saved_cur["money_saved_usd"]
    assert saved_oai["money_saved_eur"] == pytest.approx(saved_oai["money_saved_usd"] * 0.92, rel=1e-3)

    tracker.close()


def test_token_tracker_backfills_from_existing_decision_journal(tmp_path: Path) -> None:
    """
    EN: Verifies historical decisions in decision_journal.db are backfilled once when token_ledger.db is new.
    DE: Prüft, dass historische Entscheidungen aus decision_journal.db einmalig in token_ledger.db übernommen werden.
    """
    j_path = tmp_path / "decision_journal.db"
    journal = DecisionJournalStore(j_path)
    journal.record_decision(
        hypothesis_id="hyp_hist_1",
        ticker="SAP.DE",
        canonical_id="ent_sap",
        horizon_seconds=86400,
        decision_mode="system1_symbolic",
        model_or_rule_id="sentiment_momentum_rule",
        baseline_price=210.0,
        predicted_direction="UP",
        predicted_delta_pct=0.8,
        raw_probability=0.62,
        calibrated_probability=0.62,
        action_signal="BUY",
        signal_reason="confirmed",
        matched_headlines_count=12,
        decided_at=datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc),
    )
    journal.record_decision(
        hypothesis_id="hyp_hist_2",
        ticker="NVDA.US",
        canonical_id="ent_nvda",
        horizon_seconds=86400,
        decision_mode="system2_semantic",
        model_or_rule_id="deepseek_semantic",
        baseline_price=138.0,
        predicted_direction="DOWN",
        predicted_delta_pct=-1.1,
        raw_probability=0.65,
        calibrated_probability=0.65,
        action_signal="SELL",
        signal_reason="confirmed",
        matched_headlines_count=25,
        decided_at=datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc),
    )
    journal.close()

    tracker = TokenEconomicsTracker(tmp_path / "token_ledger.db")
    inserted = tracker.backfill_from_journal_if_empty(j_path)
    assert inserted == 2
    assert tracker.backfill_from_journal_if_empty(j_path) == 0

    rep = tracker.build_cumulative_report()
    assert rep["runs_recorded"] == 2
    assert rep["first_run_date"] == "2026-11-30"
    assert rep["last_run_date"] == "2026-12-01"
    assert rep["spent_since_start"]["total_tokens_spent"] > 0
    tracker.close()


@pytest.mark.asyncio
async def test_deepseek_usage_interceptor_captures_api_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    EN: Verifies DeepSeekUsageInterceptor extracts exact prompt_tokens and completion_tokens from mocked responses.
    DE: Prüft, dass DeepSeekUsageInterceptor exakte Prompt- und Completion-Tokens aus gemockten Antworten erfasst.
    """

    async def fake_send(self: httpx.AsyncClient, request: httpx.Request, **kwargs: Any) -> httpx.Response:
        body = {
            "choices": [{"message": {"content": "{}"}}],
            "usage": {"prompt_tokens": 512, "completion_tokens": 128, "total_tokens": 640},
        }
        return httpx.Response(status_code=200, json=body, request=request)

    monkeypatch.setattr(httpx.AsyncClient, "send", fake_send)

    with DeepSeekUsageInterceptor() as hook:
        async with httpx.AsyncClient() as client:
            await client.post("https://api.deepseek.com/v1/chat/completions", json={"messages": []})

    assert hook.api_calls == 1
    assert hook.prompt_tokens == 512
    assert hook.completion_tokens == 128
