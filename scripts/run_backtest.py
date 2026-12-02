# File: scripts/run_backtest.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: CLI runner for historical Bitemporal Replay with --depth (1h, 1d, 1mo, 1y), Train/Test split, and reports.
# DE: CLI-Runner für historisches Bitemporal Replay mit --depth (1h, 1d, 1mo, 1y), Train/Test-Split und Berichten.

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.progress_ui import StageProgressTracker


def _render_backtest_markdown(payload: Dict[str, Any]) -> str:
    depth = payload["depth"]
    split = payload["split"]
    tr = payload["metrics_train"]
    te = payload["metrics_test_out_of_sample"]
    ov = payload["metrics_overall"]
    evo = payload["skill_evolution"]
    tok = payload["token_economics"]
    spent = tok["spent_since_start"]
    saved_cur = tok["saved_with_sys1_sys2_current_model"]
    saved_oai = tok["saved_with_most_expensive_openai"]

    lines = [
        f"# Historical Bitemporal Replay Report ({depth['window_start'][:10]} -> {depth['window_end'][:10]})",
        "",
        f"- **Engine mode:** `{payload['mode']}`",
        f"- **Configured depth:** `{depth['raw_spec']}` (`unit={depth['unit']}`, `interval={depth['bar_interval']}`)",
        f"- **Train / Test split:** `{split['train_steps']}` train steps / `{split['test_steps']}` out-of-sample test steps (`ratio={split['train_ratio']:.0%}`)",
        f"- **Final System 1 skill version:** `{evo['final_active_skill_version']}` (`evolutions={evo['evolutions_count']}`)",
        "",
        "## Train vs. Out-of-Sample Test Performance",
        "",
        "| Segment | Steps | Verified Decisions | Actionable Signals | Hit Rate | Mean Brier | Principal (EUR) | Equity (EUR) | PnL (EUR) | ROI |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        f"| **Train (In-Sample)** | {split['train_steps']} | {tr['verified_decisions']} | {tr['actionable_signals']} | {tr['hit_rate_pct']:.2f}% | {tr['mean_brier_score'] if tr['mean_brier_score'] is not None else 'N/A'} | {tr['principal_eur']:.2f} | {tr['current_equity_eur']:.2f} | {tr['strategy_pnl_eur']:+.2f} | {tr['roi_pct']:+.2f}% |",
        f"| **Test (Out-of-Sample)** | {split['test_steps']} | {te['verified_decisions']} | {te['actionable_signals']} | {te['hit_rate_pct']:.2f}% | {te['mean_brier_score'] if te['mean_brier_score'] is not None else 'N/A'} | {te['principal_eur']:.2f} | {te['current_equity_eur']:.2f} | {te['strategy_pnl_eur']:+.2f} | {te['roi_pct']:+.2f}% |",
        f"| **Overall Window** | {split['total_steps']} | {ov['verified_decisions']} | {ov['actionable_signals']} | {ov['hit_rate_pct']:.2f}% | {ov['mean_brier_score'] if ov['mean_brier_score'] is not None else 'N/A'} | {ov['principal_eur']:.2f} | {ov['current_equity_eur']:.2f} | {ov['strategy_pnl_eur']:+.2f} | {ov['roi_pct']:+.2f}% |",
        "",
        "## Token & Cost Economics (Backtest Window)",
        "",
        f"- **Total tokens spent (`{spent['current_model']}`):** `{spent['total_tokens_spent']}` (`prompt={spent['prompt_tokens_spent']}`, `completion={spent['completion_tokens_spent']}`)",
        f"- **Money spent on tokens:** `${spent['money_spent_usd']:.4f}` (`{spent['money_spent_eur']:.4f} EUR`)",
        f"- **Tokens saved via System 1 + System 2:** `{saved_cur['tokens_saved_total']}` (`System 1={saved_cur['tokens_saved_by_system1']}`, `System 2 filtering={saved_cur['tokens_saved_by_system2_filtering']}`)",
        f"- **Money saved (current model `{saved_cur['current_model']}`):** `${saved_cur['money_saved_usd']:.4f}` (`{saved_cur['money_saved_eur']:.4f} EUR`)",
        f"- **Money saved vs. most expensive OpenAI (`{saved_oai['reference_model']}`):** `${saved_oai['money_saved_usd']:.2f}` (`{saved_oai['money_saved_eur']:.2f} EUR`)",
        "",
        "> Analytical backtest research output only; past simulated performance does not guarantee future results.",
    ]
    return "\n".join(lines) + "\n"


async def _run_backtest_cli(args: argparse.Namespace) -> Dict[str, Any]:
    data_dir = Path(args.data_dir)
    timings_path = data_dir / "backtest_stage_timings.json"

    progress = StageProgressTracker(
        stage_keys=["prices", "news", "replay", "reports"],
        timings_path=timings_path,
        heartbeat_interval=2.0,
    )

    cfg = BacktestConfig(
        watchlist_path=args.watchlist,
        strategy_config_path=args.strategy_config,
        cache_dir=args.cache_dir,
        data_dir=str(data_dir),
        depth_spec=args.depth if args.depth else None,
        explicit_start_date=args.start_date if args.start_date else None,
        explicit_end_date=args.end_date if args.end_date else None,
        train_ratio=float(args.train_ratio),
        daily_contribution_eur=args.daily_eur,
        max_position_weight=args.position_weight,
        horizon_seconds=args.horizon_seconds,
        offline_symbolic=bool(args.offline_symbolic),
        skip_fetch=bool(args.skip_fetch),
        force_refresh=bool(args.force_refresh),
        freeze_evolution_in_test=not bool(args.allow_test_evolution),
        current_model_override=args.current_model if args.current_model else None,
    )

    engine = BitemporalBacktestEngine(cfg, progress=progress)
    try:
        result = await engine.run()
    finally:
        progress.finish_all()

    reports_dir = data_dir / "backtest_reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H%M%S")
    depth_slug = str(result["depth"]["raw_spec"]).replace(" ", "_")
    json_path = reports_dir / f"backtest_{depth_slug}_{stamp}.json"
    md_path = reports_dir / f"backtest_{depth_slug}_{stamp}.md"
    json_path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    md_path.write_text(_render_backtest_markdown(result), encoding="utf-8")
    result["saved_files"] = {"json": str(json_path), "markdown": str(md_path)}
    return result


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run historical Bitemporal Replay backtest with configurable --depth and Train/Test split."
    )
    parser.add_argument("--watchlist", default="config/watchlist.json", help="Path to watchlist JSON.")
    parser.add_argument("--strategy-config", default="config/strategy_and_retrospective.json", help="Strategy JSON.")
    parser.add_argument("--cache-dir", default="data/historical_cache", help="SQLite historical cache directory.")
    parser.add_argument("--data-dir", default="data/backtest_runs/latest", help="Backtest output & journal directory.")
    parser.add_argument(
        "--depth",
        default="",
        help="Historical lookback depth (e.g. '1h', '1d', '1mo', '1y', 'на час', 'на день', 'на месяц', 'на год').",
    )
    parser.add_argument("--start-date", default="", help="Optional explicit start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default="", help="Optional explicit end date (YYYY-MM-DD).")
    parser.add_argument("--train-ratio", type=float, default=0.70, help="Fraction of steps used for Train (default 0.70).")
    parser.add_argument("--daily-eur", type=float, default=None, help="Override daily EUR contribution.")
    parser.add_argument("--position-weight", type=float, default=None, help="Override per-signal position weight.")
    parser.add_argument("--horizon-seconds", type=int, default=None, help="Override forecast horizon in seconds.")
    parser.add_argument("--offline-symbolic", action="store_true", help="Disable LLM calls for zero-token rapid testing.")
    parser.add_argument("--skip-fetch", action="store_true", help="Use only cached prices/news without network calls.")
    parser.add_argument("--force-refresh", action="store_true", help="Force refresh historical bars from network.")
    parser.add_argument(
        "--allow-test-evolution",
        action="store_true",
        help="Allow System 1 skill evolution during Test slice (frozen by default for strict out-of-sample check).",
    )
    parser.add_argument("--current-model", default="", help="Override LLM model name (e.g. deepseek-reasoner).")
    args = parser.parse_args()

    res = asyncio.run(_run_backtest_cli(args))
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
