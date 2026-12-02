# File: src/wirtschaft_analyzer/token_tracker.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Cumulative token & cost ledger tracking spent tokens and System 1/2 savings (current model vs. OpenAI flagship).
# DE: Kumulatives Token- & Kostenbuch für verbrauchte Tokens und System-1/2-Einsparungen (aktuelles Modell vs. OpenAI).

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import httpx

from wirtschaft_analyzer.journal import DecisionJournalStore

DEFAULT_CURRENT_MODEL = "deepseek-chat"
DEFAULT_CURRENT_INPUT_PER_1M_USD = 0.27
DEFAULT_CURRENT_OUTPUT_PER_1M_USD = 1.10

DEFAULT_EXPENSIVE_OPENAI_MODEL = "openai-o1-pro"
DEFAULT_EXPENSIVE_INPUT_PER_1M_USD = 150.00
DEFAULT_EXPENSIVE_OUTPUT_PER_1M_USD = 600.00

DEFAULT_EUR_PER_USD = 0.92
AVG_SYS2_PROMPT_TOKENS_PER_CALL = 680
AVG_SYS2_COMPLETION_TOKENS_PER_CALL = 140
NAIVE_LLM_BASE_PROMPT_TOKENS_PER_STOCK = 3600
NAIVE_LLM_COMPLETION_TOKENS_PER_STOCK = 450
TOKENS_PER_UNFILTERED_HEADLINE = 28


@dataclass
class ModelPricing:
    """
    EN: Per-million-token USD pricing for input and output tokens.
    DE: USD-Preise pro Million Eingabe- und Ausgabe-Tokens.
    """

    model_name: str
    input_per_1m_usd: float
    output_per_1m_usd: float

    def cost_usd(self, prompt_tokens: int, completion_tokens: int) -> float:
        in_cost = (max(0, int(prompt_tokens)) / 1_000_000.0) * float(self.input_per_1m_usd)
        out_cost = (max(0, int(completion_tokens)) / 1_000_000.0) * float(self.output_per_1m_usd)
        return in_cost + out_cost


@dataclass
class TokenPricingConfig:
    """
    EN: Loaded token pricing settings for the active model, OpenAI reference model, and FX rate.
    DE: Geladene Token-Preiseinstellungen für aktuelles Modell, OpenAI-Referenzmodell und Wechselkurs.
    """

    eur_per_usd: float
    current_model: ModelPricing
    expensive_openai_model: ModelPricing
    source_path: Optional[str] = None


def load_token_pricing_config(
    config_path: Optional[Path | str] = None,
    raw_config: Optional[Dict[str, Any]] = None,
) -> TokenPricingConfig:
    """
    EN: Reads the `token_pricing` section from strategy JSON config with safe built-in defaults.
    DE: Liest den Abschnitt `token_pricing` aus der Strategie-JSON-Konfiguration mit sicheren Standardwerten.
    """
    raw: Dict[str, Any] = {}
    resolved_source: Optional[str] = None
    if isinstance(raw_config, dict):
        raw = raw_config
    elif config_path is not None:
        cfg_file = Path(config_path)
        if cfg_file.exists():
            raw = json.loads(cfg_file.read_text(encoding="utf-8"))
            resolved_source = str(cfg_file)

    tp = raw.get("token_pricing") if isinstance(raw.get("token_pricing"), dict) else {}
    cur_raw = tp.get("current_model") if isinstance(tp.get("current_model"), dict) else {}
    exp_raw = tp.get("expensive_openai_model") if isinstance(tp.get("expensive_openai_model"), dict) else {}

    eur_per_usd = float(tp.get("eur_per_usd", DEFAULT_EUR_PER_USD))
    current_pricing = ModelPricing(
        model_name=str(cur_raw.get("model_name") or DEFAULT_CURRENT_MODEL),
        input_per_1m_usd=float(cur_raw.get("input_per_1m_usd", DEFAULT_CURRENT_INPUT_PER_1M_USD)),
        output_per_1m_usd=float(cur_raw.get("output_per_1m_usd", DEFAULT_CURRENT_OUTPUT_PER_1M_USD)),
    )
    expensive_pricing = ModelPricing(
        model_name=str(exp_raw.get("model_name") or DEFAULT_EXPENSIVE_OPENAI_MODEL),
        input_per_1m_usd=float(exp_raw.get("input_per_1m_usd", DEFAULT_EXPENSIVE_INPUT_PER_1M_USD)),
        output_per_1m_usd=float(exp_raw.get("output_per_1m_usd", DEFAULT_EXPENSIVE_OUTPUT_PER_1M_USD)),
    )
    return TokenPricingConfig(
        eur_per_usd=eur_per_usd,
        current_model=current_pricing,
        expensive_openai_model=expensive_pricing,
        source_path=resolved_source,
    )


class DeepSeekUsageInterceptor:
    """
    EN: Context manager capturing exact prompt/completion token usage from LLM HTTP responses.
    DE: Kontextmanager zur Erfassung exakter Prompt-/Completion-Tokens aus LLM-HTTP-Antworten.
    """

    def __init__(self) -> None:
        self.prompt_tokens: int = 0
        self.completion_tokens: int = 0
        self.api_calls: int = 0
        self._orig_send: Any = None

    def __enter__(self) -> "DeepSeekUsageInterceptor":
        orig_send = httpx.AsyncClient.send
        self._orig_send = orig_send
        interceptor = self

        async def wrapped_send(self: httpx.AsyncClient, request: httpx.Request, **kwargs: Any) -> httpx.Response:
            response = await orig_send(self, request, **kwargs)
            url_str = str(request.url).lower()
            if "chat/completions" in url_str or "deepseek" in url_str:
                interceptor.api_calls += 1
                extracted = False
                try:
                    payload = response.json()
                    usage = payload.get("usage") if isinstance(payload, dict) else None
                    if isinstance(usage, dict) and ("prompt_tokens" in usage or "completion_tokens" in usage):
                        interceptor.prompt_tokens += int(usage.get("prompt_tokens") or 0)
                        interceptor.completion_tokens += int(usage.get("completion_tokens") or 0)
                        extracted = True
                except Exception:
                    pass
                if not extracted:
                    req_len = len(request.content or b"")
                    resp_len = len(response.content or b"")
                    interceptor.prompt_tokens += max(1, req_len // 4)
                    interceptor.completion_tokens += max(1, resp_len // 4)
            return response

        httpx.AsyncClient.send = wrapped_send  # type: ignore[method-assign]
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._orig_send is not None:
            httpx.AsyncClient.send = self._orig_send  # type: ignore[method-assign]
            self._orig_send = None


class TokenEconomicsTracker:
    """
    EN: SQLite-backed ledger tracking cumulative spent tokens, money spent, and System 1 + System 2
        savings valued at both current model pricing and most expensive OpenAI model pricing.
    DE: SQLite-gestütztes Hauptbuch für verbrauchte Tokens, Kosten und System-1/2-Einsparungen
        bewertet zum aktuellen Modelltarif sowie zum teuersten OpenAI-Modelltarif.
    """

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path))
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS token_runs (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_date TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                model_name TEXT NOT NULL,
                decisions_total INTEGER NOT NULL DEFAULT 0,
                sys1_decisions INTEGER NOT NULL DEFAULT 0,
                sys2_decisions INTEGER NOT NULL DEFAULT 0,
                ingested_news_count INTEGER NOT NULL DEFAULT 0,
                prompt_tokens INTEGER NOT NULL DEFAULT 0,
                completion_tokens INTEGER NOT NULL DEFAULT 0,
                total_tokens INTEGER NOT NULL DEFAULT 0,
                baseline_prompt_tokens INTEGER NOT NULL DEFAULT 0,
                baseline_completion_tokens INTEGER NOT NULL DEFAULT 0,
                saved_prompt_tokens INTEGER NOT NULL DEFAULT 0,
                saved_completion_tokens INTEGER NOT NULL DEFAULT 0,
                saved_total_tokens INTEGER NOT NULL DEFAULT 0,
                saved_by_sys1_tokens INTEGER NOT NULL DEFAULT 0,
                saved_by_sys2_tokens INTEGER NOT NULL DEFAULT 0,
                source TEXT NOT NULL DEFAULT 'live_cycle'
            )
            """
        )
        self.conn.commit()

    @staticmethod
    def _estimate_cycle_savings(
        *,
        decisions_total: int,
        sys1_decisions: int,
        sys2_decisions: int,
        ingested_news_count: int,
        actual_prompt_tokens: int,
        actual_completion_tokens: int,
    ) -> Dict[str, int]:
        n_dec = max(0, int(decisions_total))
        n_sys1 = max(0, int(sys1_decisions))
        n_sys2 = max(0, int(sys2_decisions))
        if n_dec == 0 and (n_sys1 + n_sys2) > 0:
            n_dec = n_sys1 + n_sys2

        news_per_stock = (int(ingested_news_count) // max(1, n_dec)) if n_dec > 0 else 0
        per_stock_prompt_baseline = max(
            NAIVE_LLM_BASE_PROMPT_TOKENS_PER_STOCK,
            news_per_stock * TOKENS_PER_UNFILTERED_HEADLINE,
        )
        baseline_prompt = n_dec * per_stock_prompt_baseline
        baseline_completion = n_dec * NAIVE_LLM_COMPLETION_TOKENS_PER_STOCK

        saved_prompt = max(0, baseline_prompt - max(0, int(actual_prompt_tokens)))
        saved_completion = max(0, baseline_completion - max(0, int(actual_completion_tokens)))
        saved_total = saved_prompt + saved_completion

        per_stock_total_baseline = per_stock_prompt_baseline + NAIVE_LLM_COMPLETION_TOKENS_PER_STOCK
        saved_by_sys1 = min(saved_total, n_sys1 * per_stock_total_baseline)
        saved_by_sys2 = max(0, saved_total - saved_by_sys1)

        return {
            "baseline_prompt_tokens": baseline_prompt,
            "baseline_completion_tokens": baseline_completion,
            "saved_prompt_tokens": saved_prompt,
            "saved_completion_tokens": saved_completion,
            "saved_total_tokens": saved_total,
            "saved_by_sys1_tokens": saved_by_sys1,
            "saved_by_sys2_tokens": saved_by_sys2,
        }

    def record_run(
        self,
        *,
        run_date: str,
        model_name: str = DEFAULT_CURRENT_MODEL,
        decisions_total: int = 0,
        sys1_decisions: int = 0,
        sys2_decisions: int = 0,
        ingested_news_count: int = 0,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        recorded_at: Optional[datetime] = None,
        source: str = "live_cycle",
    ) -> int:
        ts = (recorded_at or datetime.now(timezone.utc)).isoformat()
        p_tok = max(0, int(prompt_tokens))
        c_tok = max(0, int(completion_tokens))
        tot_tok = p_tok + c_tok

        est = self._estimate_cycle_savings(
            decisions_total=decisions_total,
            sys1_decisions=sys1_decisions,
            sys2_decisions=sys2_decisions,
            ingested_news_count=ingested_news_count,
            actual_prompt_tokens=p_tok,
            actual_completion_tokens=c_tok,
        )

        cur = self.conn.execute(
            """
            INSERT INTO token_runs (
                run_date, recorded_at, model_name,
                decisions_total, sys1_decisions, sys2_decisions, ingested_news_count,
                prompt_tokens, completion_tokens, total_tokens,
                baseline_prompt_tokens, baseline_completion_tokens,
                saved_prompt_tokens, saved_completion_tokens, saved_total_tokens,
                saved_by_sys1_tokens, saved_by_sys2_tokens, source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_date,
                ts,
                model_name,
                int(decisions_total),
                int(sys1_decisions),
                int(sys2_decisions),
                int(ingested_news_count),
                p_tok,
                c_tok,
                tot_tok,
                est["baseline_prompt_tokens"],
                est["baseline_completion_tokens"],
                est["saved_prompt_tokens"],
                est["saved_completion_tokens"],
                est["saved_total_tokens"],
                est["saved_by_sys1_tokens"],
                est["saved_by_sys2_tokens"],
                source,
            ),
        )
        self.conn.commit()
        return int(cur.lastrowid or 0)

    def backfill_from_journal_if_empty(
        self,
        journal_path: Path | str,
        *,
        model_name: str = DEFAULT_CURRENT_MODEL,
    ) -> int:
        """
        EN: Reconstructs prior runs from decision_journal.db if token_runs is empty so cumulative
            metrics include all historical runs since day 1.
        DE: Rekonstruiert frühere Läufe aus decision_journal.db, falls token_runs leer ist, damit
            kumulative Kennzahlen ab Tag 1 erfasst sind.
        """
        existing = self.conn.execute("SELECT COUNT(*) AS cnt FROM token_runs").fetchone()
        if existing and int(existing["cnt"]) > 0:
            return 0

        j_path = Path(journal_path)
        if not j_path.exists():
            return 0

        store = DecisionJournalStore(j_path)
        try:
            rows = store.list_decisions_with_outcomes()
        finally:
            store.close()

        if not rows:
            return 0

        by_date: Dict[str, List[Dict[str, Any]]] = {}
        for r in rows:
            day_key = str(r.get("decided_at") or "")[:10] or datetime.now(timezone.utc).date().isoformat()
            by_date.setdefault(day_key, []).append(r)

        inserted = 0
        for day_key in sorted(by_date.keys()):
            day_rows = by_date[day_key]
            sys1_cnt = 0
            sys2_cnt = 0
            hl_sum = 0
            for r in day_rows:
                mode = str(r.get("decision_mode") or "").lower()
                hl_sum += int(r.get("matched_headlines_count") or 0)
                if "semantic" in mode or "system2" in mode:
                    sys2_cnt += 1
                else:
                    sys1_cnt += 1
            est_prompt = sys2_cnt * AVG_SYS2_PROMPT_TOKENS_PER_CALL
            est_comp = sys2_cnt * AVG_SYS2_COMPLETION_TOKENS_PER_CALL
            self.record_run(
                run_date=day_key,
                model_name=model_name,
                decisions_total=len(day_rows),
                sys1_decisions=sys1_cnt,
                sys2_decisions=sys2_cnt,
                ingested_news_count=hl_sum,
                prompt_tokens=est_prompt,
                completion_tokens=est_comp,
                source="journal_backfill",
            )
            inserted += 1
        return inserted

    def build_cumulative_report(
        self,
        *,
        current_pricing: Optional[ModelPricing] = None,
        expensive_openai_pricing: Optional[ModelPricing] = None,
        eur_per_usd: float = DEFAULT_EUR_PER_USD,
    ) -> Dict[str, Any]:
        cur_p = current_pricing or ModelPricing(
            model_name=DEFAULT_CURRENT_MODEL,
            input_per_1m_usd=DEFAULT_CURRENT_INPUT_PER_1M_USD,
            output_per_1m_usd=DEFAULT_CURRENT_OUTPUT_PER_1M_USD,
        )
        exp_p = expensive_openai_pricing or ModelPricing(
            model_name=DEFAULT_EXPENSIVE_OPENAI_MODEL,
            input_per_1m_usd=DEFAULT_EXPENSIVE_INPUT_PER_1M_USD,
            output_per_1m_usd=DEFAULT_EXPENSIVE_OUTPUT_PER_1M_USD,
        )

        agg = self.conn.execute(
            """
            SELECT
                COUNT(*) AS runs_count,
                MIN(run_date) AS first_run_date,
                MAX(run_date) AS last_run_date,
                COALESCE(SUM(decisions_total), 0) AS decisions_total,
                COALESCE(SUM(sys1_decisions), 0) AS sys1_decisions,
                COALESCE(SUM(sys2_decisions), 0) AS sys2_decisions,
                COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
                COALESCE(SUM(completion_tokens), 0) AS completion_tokens,
                COALESCE(SUM(total_tokens), 0) AS total_tokens,
                COALESCE(SUM(baseline_prompt_tokens), 0) AS baseline_prompt_tokens,
                COALESCE(SUM(baseline_completion_tokens), 0) AS baseline_completion_tokens,
                COALESCE(SUM(saved_prompt_tokens), 0) AS saved_prompt_tokens,
                COALESCE(SUM(saved_completion_tokens), 0) AS saved_completion_tokens,
                COALESCE(SUM(saved_total_tokens), 0) AS saved_total_tokens,
                COALESCE(SUM(saved_by_sys1_tokens), 0) AS saved_by_sys1_tokens,
                COALESCE(SUM(saved_by_sys2_tokens), 0) AS saved_by_sys2_tokens
            FROM token_runs
            """
        ).fetchone()

        p_tok = int(agg["prompt_tokens"])
        c_tok = int(agg["completion_tokens"])
        tot_tok = int(agg["total_tokens"])
        base_p = int(agg["baseline_prompt_tokens"])
        base_c = int(agg["baseline_completion_tokens"])
        saved_tot = int(agg["saved_total_tokens"])
        saved_sys1 = int(agg["saved_by_sys1_tokens"])
        saved_sys2 = int(agg["saved_by_sys2_tokens"])

        spent_usd = cur_p.cost_usd(p_tok, c_tok)
        baseline_cur_usd = cur_p.cost_usd(base_p, base_c)
        saved_cur_usd = max(0.0, baseline_cur_usd - spent_usd)

        baseline_exp_usd = exp_p.cost_usd(base_p, base_c)
        saved_exp_usd = max(0.0, baseline_exp_usd - spent_usd)

        fx = float(eur_per_usd)
        return {
            "runs_recorded": int(agg["runs_count"]),
            "first_run_date": agg["first_run_date"],
            "last_run_date": agg["last_run_date"],
            "eur_per_usd": fx,
            "spent_since_start": {
                "current_model": cur_p.model_name,
                "prompt_tokens_spent": p_tok,
                "completion_tokens_spent": c_tok,
                "total_tokens_spent": tot_tok,
                "money_spent_usd": round(spent_usd, 6),
                "money_spent_eur": round(spent_usd * fx, 6),
            },
            "saved_with_sys1_sys2_current_model": {
                "current_model": cur_p.model_name,
                "decisions_total": int(agg["decisions_total"]),
                "sys1_decisions": int(agg["sys1_decisions"]),
                "sys2_decisions": int(agg["sys2_decisions"]),
                "tokens_saved_total": saved_tot,
                "tokens_saved_by_system1": saved_sys1,
                "tokens_saved_by_system2_filtering": saved_sys2,
                "naive_baseline_tokens": base_p + base_c,
                "money_saved_usd": round(saved_cur_usd, 6),
                "money_saved_eur": round(saved_cur_usd * fx, 6),
            },
            "saved_with_most_expensive_openai": {
                "reference_model": exp_p.model_name,
                "pricing_per_1m_usd": {
                    "input": exp_p.input_per_1m_usd,
                    "output": exp_p.output_per_1m_usd,
                },
                "naive_openai_cost_usd": round(baseline_exp_usd, 4),
                "naive_openai_cost_eur": round(baseline_exp_usd * fx, 4),
                "money_saved_usd": round(saved_exp_usd, 4),
                "money_saved_eur": round(saved_exp_usd * fx, 4),
            },
        }

    def close(self) -> None:
        self.conn.close()
