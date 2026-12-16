# File: scripts/run_daily.py
# Version: 0.6.1 | Release Date: 2026-12-16
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Daily runner with single-line progress bar, ETA, deepseek-reasoner & cash-pool capital reinvestment.
# DE: Taeglicher Runner mit einzeiliger Fortschrittsanzeige, ETA, deepseek-reasoner & Cash-Pool-Reinvestition.

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from wirtschaft_analyzer.capital_tracker import compute_cumulative_capital_report
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.progress_ui import StageProgressTracker
from wirtschaft_analyzer.token_tracker import (
    DeepSeekUsageInterceptor,
    ModelPricing,
    TokenEconomicsTracker,
    load_token_pricing_config,
)

DEFAULT_SYSTEM1_SKILL_ID = "sys1_market_signal_skill"


def _parse_iso_date(raw: str) -> date:
    return date.fromisoformat(raw.strip())


def _load_strategy_raw(path: str | Path) -> Dict[str, Any]:
    cfg_path = Path(path)
    if not cfg_path.exists():
        return {}
    data = json.loads(cfg_path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


def _parse_semver_tuple(raw: str) -> Optional[Tuple[int, int, int]]:
    cleaned = raw.strip().lstrip("vV")
    parts = cleaned.split(".")
    if len(parts) != 3:
        return None
    try:
        return (int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError:
        return None


def _apply_semantic_model_override(pipe: MarketForecastPipeline, model_name: str) -> None:
    if not model_name:
        return
    for target in [pipe] + list(vars(pipe).values()):
        if target is None:
            continue
        pred = getattr(target, "semantic_predictor", None) if target is not pipe else getattr(pipe, "semantic_predictor", None)
        if pred is not None:
            for attr in ("model", "model_name"):
                if hasattr(pred, attr):
                    setattr(pred, attr, model_name)
        synth = getattr(target, "rule_synthesizer", None)
        advisor = getattr(synth, "threshold_advisor", None) if synth is not None else None
        if advisor is not None and hasattr(advisor, "model_name"):
            advisor.model_name = model_name


def _resolve_next_skill_version(pipe: MarketForecastPipeline, requested_version: str) -> str:
    explicit = requested_version.strip()
    if explicit:
        return explicit

    rec_mgr = getattr(pipe, "reconciliation_manager", None)
    registry = getattr(pipe, "skill_registry", None) or getattr(rec_mgr, "skill_registry", None)
    skill_id = (
        getattr(pipe, "system1_skill_id", None)
        or getattr(rec_mgr, "skill_id", None)
        or DEFAULT_SYSTEM1_SKILL_ID
    )

    versions: List[Tuple[int, int, int]] = []
    if registry is not None:
        if hasattr(registry, "get_active"):
            try:
                active_rec = registry.get_active(skill_id)
            except TypeError:
                active_rec = registry.get_active()
            if active_rec is not None and getattr(active_rec, "version", None):
                parsed = _parse_semver_tuple(str(active_rec.version))
                if parsed is not None:
                    versions.append(parsed)

        if hasattr(registry, "list_versions"):
            try:
                items = registry.list_versions(skill_id)
            except TypeError:
                items = registry.list_versions()
            for item in items:
                ver_str = getattr(item, "version", item)
                parsed = _parse_semver_tuple(str(ver_str))
                if parsed is not None:
                    versions.append(parsed)

    if not versions:
        return "1.1.0"

    major, minor, _ = max(versions)
    return f"{major}.{minor + 1}.0"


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
        f"- **Active LLM model:** `{payload.get('active_llm_model', 'deepseek-reasoner')}`",
        f"- **Quotes / News ingested:** `{col.get('quotes_ingested', 0)}` / `{col.get('news_ingested', 0)}`",
        f"- **Reconciled / Mismatches:** `{rec.get('reconciled_count', 0)}` / `{rec.get('mismatch_count', 0)}`",
        f"- **Skill evolution target / activated:** `{rec.get('target_skill_version')}` -> `{rec.get('evolved_version')}` (`{rec.get('evolution_activated')}`)",
        f"- **New hypotheses:** `{payload.get('new_hypotheses_count', 0)}`",
        "",
        "## Cumulative Capital & Cash-Pool Reinvestment (Daily 17 EUR)",
        "",
        f"- **Allocation mode:** `{cap.get('allocation_mode', 'spot_cash_pool_reinvest')}` (`exit_on_bearish={cap.get('exit_on_bearish_signal', True)}`, `max_share={cap.get('max_single_position_share', 0.35):.0%}`)",
        f"- **Contribution days:** `{cap['contribution_days']}` (from `{cap['start_date']}`)",
        f"- **Principal (EUR):** `{cap['principal_eur']:.2f}`",
        f"- **Current equity (EUR):** `{cap['current_equity_eur']:.2f}` (`Invested={cap.get('invested_equity_eur', 0.0):.2f} EUR`, `Free Cash={cap.get('free_cash_eur', 0.0):.2f} EUR`, `Utilization={cap.get('capital_utilization_pct', 0.0):.1f}%`)",
        f"- **SELL proceeds reinvested (EUR):** `{cap.get('total_sell_proceeds_reinvested_eur', 0.0):.2f}` (`BUYs={cap.get('executed_buys', 0)}`, `SELLs={cap.get('executed_sells', 0)}`, `BearishExits={cap.get('bearish_flip_exits', 0)}`)",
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
                f"- `{hyp_id}` ({sig.get('ticker', 'N/A')}): **{sig.get('signal', 'HOLD')}** ? {sig.get('reason', '')}"
            )
    lines.append("")
    lines.append("> Analytical research output only; not investment advice.")
    return "\n".join(lines) + "\n"


async def _run_cycle(args: argparse.Namespace) -> Dict[str, Any]:
    raw_cfg = _load_strategy_raw(args.strategy_config)
    cap_plan = raw_cfg.get("capital_plan") if isinstance(raw_cfg.get("capital_plan"), dict) else {}
    pricing_cfg = load_token_pricing_config(config_path=args.strategy_config, raw_config=raw_cfg)

    cur_model = args.current_model or pricing_cfg.current_model.model_name
    cur_in_1m = (
        float(args.current_input_per_1m)
        if args.current_input_per_1m is not None
        else pricing_cfg.current_model.input_per_1m_usd
    )
    cur_out_1m = (
        float(args.current_output_per_1m)
        if args.current_output_per_1m is not None
        else pricing_cfg.current_model.output_per_1m_usd
    )

    exp_model = args.expensive_openai_model or pricing_cfg.expensive_openai_model.model_name
    exp_in_1m = (
        float(args.expensive_input_per_1m)
        if args.expensive_input_per_1m is not None
        else pricing_cfg.expensive_openai_model.input_per_1m_usd
    )
    exp_out_1m = (
        float(args.expensive_output_per_1m)
        if args.expensive_output_per_1m is not None
        else pricing_cfg.expensive_openai_model.output_per_1m_usd
    )
    eur_per_usd = float(args.eur_per_usd) if args.eur_per_usd is not None else pricing_cfg.eur_per_usd

    start_str = args.start_date or str(cap_plan.get("start_date") or "2026-11-30")
    daily_eur = float(args.daily_eur) if args.daily_eur is not None else float(cap_plan.get("daily_contribution_eur", 17.0))
    pos_weight = (
        float(args.position_weight) if args.position_weight is not None else float(cap_plan.get("max_position_weight", 0.25))
    )
    reinvest_free_cash = bool(cap_plan.get("reinvest_free_cash", True))
    allow_short = bool(cap_plan.get("allow_short", False))
    hold_until_sell = bool(cap_plan.get("hold_until_sell", True))
    exit_on_bearish_signal = bool(cap_plan.get("exit_on_bearish_signal", True))
    max_single_share = float(cap_plan.get("max_single_position_share", 0.35))

    as_of = _parse_iso_date(args.as_of_date) if args.as_of_date else datetime.now(timezone.utc).date()
    start_dt = _parse_iso_date(start_str)
    ref_dt = datetime(as_of.year, as_of.month, as_of.day, 12, 0, 0, tzinfo=timezone.utc)

    data_dir = Path(args.data_dir)
    journal_path = data_dir / "decision_journal.db"
    token_db_path = data_dir / "token_ledger.db"
    timings_path = data_dir / "stage_timings.json"

    progress = StageProgressTracker(
        stage_keys=["collect", "reconcile", "hypotheses", "reports"],
        timings_path=timings_path,
        heartbeat_interval=2.0,
    )

    token_tracker = TokenEconomicsTracker(token_db_path)
    token_tracker.backfill_from_journal_if_empty(journal_path, model_name=cur_model)

    pipe = MarketForecastPipeline.from_config_file(
        config_path=args.watchlist,
        data_dir=data_dir,
        enable_semantic_predictor=not args.no_semantic,
        strategy_config_path=args.strategy_config,
    )
    _apply_semantic_model_override(pipe, cur_model)

    try:
        progress.start_stage("collect", f"???? ????????? ? RSS ({len(pipe.instruments)} ?????)")
        collection_stats = await pipe.collect_live_cycle()
        progress.complete_stage(
            f"{collection_stats.get('quotes_ingested', 0)} ?????????, {collection_stats.get('news_ingested', 0)} ????????"
        )

        target_skill_version = _resolve_next_skill_version(pipe, args.next_skill_version)
        with DeepSeekUsageInterceptor() as usage_hook:
            progress.start_stage(
                "reconcile",
                f"?????? ? ????? ({cur_model})",
                status_fn=lambda: f"LLM: {usage_hook.api_calls}",
            )
            reconcile_res = pipe.reconcile_and_evolve(
                reference_time=ref_dt,
                next_skill_version=target_skill_version,
            )
            progress.complete_stage(
                f"???????: {reconcile_res.get('reconciled_count', 0)}, ?????: v{target_skill_version}"
            )

            progress.start_stage(
                "hypotheses",
                f"???????? ({cur_model})",
                status_fn=lambda: f"LLM: {usage_hook.api_calls}, ???: {usage_hook.prompt_tokens + usage_hook.completion_tokens}",
            )
            hyps = await pipe.generate_hypotheses(
                horizon_seconds=args.horizon_seconds,
                reference_time=ref_dt,
            )
            progress.complete_stage(
                f"???????: {len(hyps)}, ???: {usage_hook.prompt_tokens + usage_hook.completion_tokens}"
            )
        signals_snapshot = dict(pipe.last_signals)
    finally:
        progress.stop_heartbeat()
        pipe.close()

    progress.start_stage("reports", "??????? (17 EUR/???? + ????????) ? ??????")
    sys2_count = sum(
        1
        for h in hyps
        if "semantic" in str(getattr(h, "source", "")).lower()
        or "deepseek" in str(getattr(h, "source", "")).lower()
    )
    sys1_count = max(0, len(hyps) - sys2_count)

    token_tracker.record_run(
        run_date=as_of.isoformat(),
        model_name=cur_model,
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
            model_name=cur_model,
            input_per_1m_usd=cur_in_1m,
            output_per_1m_usd=cur_out_1m,
        ),
        expensive_openai_pricing=ModelPricing(
            model_name=exp_model,
            input_per_1m_usd=exp_in_1m,
            output_per_1m_usd=exp_out_1m,
        ),
        eur_per_usd=eur_per_usd,
    )
    token_report["pricing_config_source"] = args.strategy_config
    token_tracker.close()

    capital_report = compute_cumulative_capital_report(
        journal_path=journal_path,
        start_date=start_dt,
        as_of_date=as_of,
        daily_contribution_eur=daily_eur,
        max_position_weight=pos_weight,
        reinvest_free_cash=reinvest_free_cash,
        allow_short=allow_short,
        hold_until_sell=hold_until_sell,
        exit_on_bearish_signal=exit_on_bearish_signal,
        max_single_position_share=max_single_share,
    )

    payload: Dict[str, Any] = {
        "version": "0.6.1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "as_of_date": as_of.isoformat(),
        "data_dir": str(data_dir),
        "active_llm_model": cur_model,
        "collection": collection_stats,
        "reconciliation": {
            "reconciled_count": reconcile_res.get("reconciled_count", 0),
            "mismatch_count": reconcile_res.get("mismatch_count", 0),
            "target_skill_version": target_skill_version,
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

    progress.complete_stage(f"??????: {json_path.name}")
    progress.finish_all()
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run daily market pipeline, LLM-guided skill evolution, cash-pool 17 EUR/day capital & token report."
    )
    parser.add_argument("--watchlist", default="config/watchlist.json", help="Path to watchlist JSON.")
    parser.add_argument("--strategy-config", default="config/strategy_and_retrospective.json", help="Strategy JSON.")
    parser.add_argument("--data-dir", default="data/live_10_stocks", help="Pipeline data directory.")
    parser.add_argument("--start-date", default="", help="Override contribution start date (YYYY-MM-DD).")
    parser.add_argument("--as-of-date", default="", help="Evaluation date (YYYY-MM-DD), defaults to today UTC.")
    parser.add_argument("--daily-eur", type=float, default=None, help="Override daily EUR contribution.")
    parser.add_argument("--position-weight", type=float, default=None, help="Override per-signal capital weight.")
    parser.add_argument("--horizon-seconds", type=int, default=86400, help="Forecast horizon in seconds.")
    parser.add_argument(
        "--next-skill-version",
        default="",
        help="Optional explicit System 1 skill version (auto-increments minor version when omitted).",
    )
    parser.add_argument("--no-semantic", action="store_true", help="Disable DeepSeek semantic predictor.")
    parser.add_argument("--current-model", default=None, help="Override active LLM model name.")
    parser.add_argument("--current-input-per-1m", type=float, default=None, help="Override active input price/1M USD.")
    parser.add_argument("--current-output-per-1m", type=float, default=None, help="Override active output price/1M USD.")
    parser.add_argument("--expensive-openai-model", default=None, help="Override OpenAI reference model name.")
    parser.add_argument("--expensive-input-per-1m", type=float, default=None, help="Override OpenAI input price/1M USD.")
    parser.add_argument("--expensive-output-per-1m", type=float, default=None, help="Override OpenAI output price/1M USD.")
    parser.add_argument("--eur-per-usd", type=float, default=None, help="Override USD to EUR conversion rate.")
    args = parser.parse_args()

    result = asyncio.run(_run_cycle(args))
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
