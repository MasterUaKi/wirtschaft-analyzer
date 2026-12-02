# File: scripts/run_daily.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Daily runner for 10-stock feed ingestion, signal reconciliation, System 1 evolution, capital & token economics.
# DE: Täglicher Runner für Feed-Erfassung (10 Aktien), Signalabgleich, Skill-Evolution, Kapital- & Token-Ökonomie.

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict

from wirtschaft_analyzer.capital_tracker import compute_cumulative_capital_report
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.token_tracker import (
    DEFAULT_CURRENT_INPUT_PER_1M_USD,
    DEFAULT_CURRENT_MODEL,
    DEFAULT_CURRENT_OUTPUT_PER_1M_USD,
    DEFAULT_EUR_PER_USD,
    DEFAULT_EXPENSIVE_INPUT_PER_1M_USD,
    DEFAULT_EXPENSIVE_OPENAI_MODEL,
    DEFAULT_EXPENSIVE_OUTPUT_PER_1M_USD,
    DeepSeekUsageInterceptor,
    ModelPricing,
    TokenEconomicsTracker,
)


def _parse_iso_date(raw: str) -> date:
    return date.fromisoformat(raw.strip())


def _render_markdown_summary(payload: Dict[str, Any]) -> str:
    cap = payload["capital"]
    rec = payload["reconciliation"]
    col = payload["collection"]
    tok = payload["token_economics"]
    spent = tok["spent_since_start"]
    saved_cur = tok["saved_with_sys1_sys2_current_model"]
    saved_oai = tok["saved_with_most_expensive_openai"]

    lines = [
        f"# Daily Strategy, Capital & Token Economics Report ({payload['as_of_date']})",
        "",
        f"- **Data dir:** `{payload['data_dir']}`",
        f"- **Quotes / News ingested:** `{col.get('quotes_ingested', 0)}` / `{col.get('news_ingested', 0)}`",
        f"- **Reconciled / Mismatches:** `{rec.get('reconciled_count', 0)}` / `{rec.get('mismatch_count', 0)}`",
        f"- **New hypotheses:** `{payload.get('new_hypotheses_count', 0)}`",
        "",
        "## Cumulative Capital (Daily 17 EUR)",
        "",
        f"- **Contribution days:** `{cap['contribution_days']}` (from `{cap['start_date']}`)",
        f"- **Principal (EUR):** `{cap['principal_eur']:.2f}`",
        f"- **Current equity (EUR):** `{cap['current_equity_eur']:.2f}`",
        f"- **Strategy PnL (EUR):** `{cap['strategy_pnl_eur']:+.2f}` (`{cap['roi_pct']:+.2f}%` ROI)",
        f"- **Hit rate / Actionable signals:** `{cap['hit_rate_pct']:.2f}%` / `{cap['actionable_signals']}`",
        "",
        "## Token & Cost Economics (Cumulative Since Start)",
        "",
        f"- **Total tokens spent (`{spent['current_model']}`):** `{spent['total_tokens_spent']}` (`prompt={spent['prompt_tokens_spent']}`, `completion={spent['completion_tokens_spent']}`)",
        f"- **Money spent on tokens:** `${spent['money_spent_usd']:.4f}` (`{spent['money_spent_eur']:.4f} EUR`)",
        f"- **Tokens saved via System 1 + System 2:** `{saved_cur['tokens_saved_total']}` (`System 1={saved_cur['tokens_saved_by_system1']}`, `System 2 filtering={saved_cur['tokens_saved_by_system2_filtering']}`)",
        f"- **Money saved (current model `{saved_cur['current_model']}`):** `${saved_cur['money_saved_usd']:.4f}` (`{saved_cur['money_saved_eur']:.4f} EUR`)",
        f"- **Money saved vs. most expensive OpenAI (`{saved_oai['reference_model']}`):** `${saved_oai['money_saved_usd']:.2f}` (`{saved_oai['money_saved_eur']:.2f} EUR`)",
        "",
        "## Signals Generated",
        "",
    ]
    signals = payload.get("signals") or {}
    if not signals:
        lines.append("- No new signals emitted in this cycle.")
    else:
        for hyp_id, sig in signals.items():
            lines.append(
                f"- `{hyp_id}` ({sig.get('ticker', 'N/A')}): **{sig.get('signal', 'HOLD')}** — {sig.get('reason', '')}"
            )
    lines.append("")
    lines.append("> Analytical research output only; not investment advice.")
    return "\n".join(lines) + "\n"


async def _run_cycle(args: argparse.Namespace) -> Dict[str, Any]:
    as_of = _parse_iso_date(args.as_of_date) if args.as_of_date else datetime.now(timezone.utc).date()
    start_dt = _parse_iso_date(args.start_date)
    ref_dt = datetime(as_of.year, as_of.month, as_of.day, 12, 0, 0, tzinfo=timezone.utc)

    data_dir = Path(args.data_dir)
    journal_path = data_dir / "decision_journal.db"
    token_db_path = data_dir / "token_ledger.db"

    token_tracker = TokenEconomicsTracker(token_db_path)
    token_tracker.backfill_from_journal_if_empty(journal_path, model_name=args.current_model)

    pipe = MarketForecastPipeline.from_config_file(
        config_path=args.watchlist,
        data_dir=data_dir,
        enable_semantic_predictor=not args.no_semantic,
        strategy_config_path=args.strategy_config,
    )

    try:
        collection_stats = await pipe.collect_live_cycle()
        reconcile_res = pipe.reconcile_and_evolve(
            reference_time=ref_dt,
            next_skill_version=args.next_skill_version,
        )
        with DeepSeekUsageInterceptor() as usage_hook:
            hyps = await pipe.generate_hypotheses(
                horizon_seconds=args.horizon_seconds,
                reference_time=ref_dt,
            )
        signals_snapshot = dict(pipe.last_signals)
    finally:
        pipe.close()

    sys2_count = sum(
        1
        for h in hyps
        if "semantic" in str(getattr(h, "source", "")).lower()
        or "deepseek" in str(getattr(h, "source", "")).lower()
    )
    sys1_count = max(0, len(hyps) - sys2_count)

    token_tracker.record_run(
        run_date=as_of.isoformat(),
        model_name=args.current_model,
        decisions_total=len(hyps),
        sys1_decisions=sys1_count,
        sys2_decisions=sys2_count,
        ingested_news_count=int(collection_stats.get("news_ingested", 0)),
        prompt_tokens=usage_hook.prompt_tokens,
        completion_tokens=usage_hook.completion_tokens,
        source="live_cycle",
    )

    token_report = token_tracker.build_cumulative_report(
        current_pricing=ModelPricing(
            model_name=args.current_model,
            input_per_1m_usd=args.current_input_per_1m,
            output_per_1m_usd=args.current_output_per_1m,
        ),
        expensive_openai_pricing=ModelPricing(
            model_name=args.expensive_openai_model,
            input_per_1m_usd=args.expensive_input_per_1m,
            output_per_1m_usd=args.expensive_output_per_1m,
        ),
        eur_per_usd=args.eur_per_usd,
    )
    token_tracker.close()

    capital_report = compute_cumulative_capital_report(
        journal_path=journal_path,
        start_date=start_dt,
        as_of_date=as_of,
        daily_contribution_eur=args.daily_eur,
        max_position_weight=args.position_weight,
    )

    payload: Dict[str, Any] = {
        "version": "0.3.6",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "as_of_date": as_of.isoformat(),
        "data_dir": str(data_dir),
        "collection": collection_stats,
        "reconciliation": {
            "reconciled_count": reconcile_res.get("reconciled_count", 0),
            "mismatch_count": reconcile_res.get("mismatch_count", 0),
            "evolved_version": (reconcile_res.get("evolution") or {}).get("version"),
            "evolution_activated": (reconcile_res.get("evolution") or {}).get("activated"),
        },
        "new_hypotheses_count": len(hyps),
        "signals": signals_snapshot,
        "capital": capital_report,
        "token_economics": token_report,
    }

    reports_dir = data_dir / "daily_reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = reports_dir / f"daily_{as_of.isoformat()}.json"
    md_path = reports_dir / f"daily_{as_of.isoformat()}.md"
    json_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    md_path.write_text(_render_markdown_summary(payload), encoding="utf-8")
    payload["saved_files"] = {"json": str(json_path), "markdown": str(md_path)}
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run daily 10-stock market pipeline, skill evolution, 17 EUR/day capital & token economics report."
    )
    parser.add_argument("--watchlist", default="config/watchlist.json", help="Path to watchlist JSON.")
    parser.add_argument("--strategy-config", default="config/strategy_and_retrospective.json", help="Strategy JSON.")
    parser.add_argument("--data-dir", default="data/live_10_stocks", help="Pipeline data directory.")
    parser.add_argument("--start-date", default="2026-11-30", help="Contribution start date (YYYY-MM-DD).")
    parser.add_argument("--as-of-date", default="", help="Evaluation date (YYYY-MM-DD), defaults to today UTC.")
    parser.add_argument("--daily-eur", type=float, default=17.0, help="Daily EUR contribution (~500 EUR/month).")
    parser.add_argument("--position-weight", type=float, default=0.10, help="Per-signal capital weight.")
    parser.add_argument("--horizon-seconds", type=int, default=86400, help="Forecast horizon in seconds.")
    parser.add_argument("--next-skill-version", default="1.1.0", help="Candidate System 1 skill version.")
    parser.add_argument("--no-semantic", action="store_true", help="Disable DeepSeek semantic predictor.")
    parser.add_argument("--current-model", default=DEFAULT_CURRENT_MODEL, help="Active LLM model label.")
    parser.add_argument("--current-input-per-1m", type=float, default=DEFAULT_CURRENT_INPUT_PER_1M_USD)
    parser.add_argument("--current-output-per-1m", type=float, default=DEFAULT_CURRENT_OUTPUT_PER_1M_USD)
    parser.add_argument("--expensive-openai-model", default=DEFAULT_EXPENSIVE_OPENAI_MODEL)
    parser.add_argument("--expensive-input-per-1m", type=float, default=DEFAULT_EXPENSIVE_INPUT_PER_1M_USD)
    parser.add_argument("--expensive-output-per-1m", type=float, default=DEFAULT_EXPENSIVE_OUTPUT_PER_1M_USD)
    parser.add_argument("--eur-per-usd", type=float, default=DEFAULT_EUR_PER_USD, help="USD to EUR conversion rate.")
    args = parser.parse_args()

    result = asyncio.run(_run_cycle(args))
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
