# File: scripts/run_idea_lab.py
# Version: 0.3.19 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: CLI runner for zero-token StrategyIdeaLab with incremental saving, Ctrl+C pause, and auto-resume.
# DE: CLI-Runner fuer tokenfreies StrategyIdeaLab mit schrittweiser Speicherung, Ctrl+C-Pause und Auto-Resume.

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

from wirtschaft_analyzer.progress_ui import StageProgressTracker
from wirtschaft_analyzer.strategy_idea_lab import StrategyIdeaLab


def _render_idea_lab_markdown(payload: Dict[str, Any]) -> str:
    depth = payload["depth"]
    exec_info = payload.get("execution") or {}
    best = payload.get("best_idea")
    lines = [
        f"# Strategy Idea Lab Report (Status: `{payload.get('status', 'completed')}`, Depth: `{depth['raw_spec']}`, `0` LLM Tokens)",
        "",
        f"- **Generated at:** `{payload['generated_at']}`",
        f"- **Execution:** `{exec_info.get('worker_threads', 1)}` CPU worker(s) + `{exec_info.get('monitoring_threads', 1)}` monitoring thread (`in_memory={exec_info.get('in_memory_workers', True)}`)",
        f"- **Depth / Interval:** `{depth['raw_spec']}` (`unit={depth['unit']}`, `interval={depth['bar_interval']}`)",
        f"- **Train / Out-of-Sample Test split:** `{payload['train_ratio']:.0%}` / `{1.0 - payload['train_ratio']:.0%}`",
        f"- **Candidates evaluated:** `{payload['candidates_evaluated']}` / `{payload.get('candidates_total', payload['candidates_evaluated'])}` (tokens spent: `{payload['total_tokens_spent']}`)",
        "",
    ]

    if best is not None:
        bc = best["candidate"]
        bte = best["test_metrics"]
        btr = best["train_metrics"]
        lines.extend(
            [
                "## Best Out-of-Sample Candidate",
                "",
                f"- **Winner ID:** `{bc['idea_id']}` (Composite Score: `{best['composite_score']:+.4f}`)",
                f"- **Thresholds:** `min_prob={bc['min_calibrated_probability']:.2f}`, `min_buy_delta={bc['min_buy_delta_pct']:+.2f}%`, `max_sell_delta={bc['max_sell_delta_pct']:+.2f}%`, `min_headlines={bc['min_matched_headlines']}`",
                f"- **Out-of-Sample Test:** `ROI={bte['roi_pct']:+.2f}%` (`PnL={bte['strategy_pnl_eur']:+.2f} EUR`), `HitRate={bte['hit_rate_pct']:.2f}%`, `Trades={bte['actionable_signals']}`",
                f"- **In-Sample Train:** `ROI={btr['roi_pct']:+.2f}%` (`PnL={btr['strategy_pnl_eur']:+.2f} EUR`), `HitRate={btr['hit_rate_pct']:.2f}%`, `Trades={btr['actionable_signals']}`",
                "",
            ]
        )

    lines.extend(
        [
            "## Out-of-Sample Leaderboard",
            "",
            "| Rank | Idea ID | `min_prob` | `buy_delta` | `min_hl` | Score | Test Trades | Test Hit Rate | Test PnL (EUR) | Test ROI | Train ROI | Overall ROI |",
            "| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for row in payload.get("all_results", []):
        c = row["candidate"]
        te = row["test_metrics"]
        tr = row["train_metrics"]
        ov = row["overall_metrics"]
        lines.append(
            f"| {row['rank']} | `{c['idea_id']}` | {c['min_calibrated_probability']:.2f} | "
            f"{c['min_buy_delta_pct']:.2f}% | {c['min_matched_headlines']} | {row['composite_score']:+.2f} | "
            f"{te['actionable_signals']} | {te['hit_rate_pct']:.2f}% | {te['strategy_pnl_eur']:+.2f} | "
            f"{te['roi_pct']:+.2f}% | {tr['roi_pct']:+.2f}% | {ov['roi_pct']:+.2f}% |"
        )

    lines.append("")
    lines.append("> Zero-token offline research output; past simulated results do not guarantee future returns.")
    return "\n".join(lines) + "\n"


def _apply_best_policy_to_strategy_file(strategy_path: Path, best_idea: Dict[str, Any]) -> bool:
    if not strategy_path.exists():
        return False
    raw = json.loads(strategy_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        return False
    cand = best_idea["candidate"]
    pol = raw.setdefault("signal_policy", {})
    pol["min_calibrated_probability"] = cand["min_calibrated_probability"]
    pol["min_buy_delta_pct"] = cand["min_buy_delta_pct"]
    pol["max_sell_delta_pct"] = cand["max_sell_delta_pct"]
    pol["min_matched_headlines"] = cand["min_matched_headlines"]
    strategy_path.write_text(json.dumps(raw, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return True


async def _run_idea_lab_cli(args: argparse.Namespace) -> Dict[str, Any]:
    workspace_dir = Path(args.data_dir)
    timings_path = workspace_dir / "idea_lab_stage_timings.json"

    progress = StageProgressTracker(
        stage_keys=["cache_prep", "grid_sweep", "ranking"],
        timings_path=timings_path,
        heartbeat_interval=0.4,
    )

    lab = StrategyIdeaLab(
        watchlist_path=args.watchlist,
        strategy_config_path=args.strategy_config,
        cache_dir=args.cache_dir,
        workspace_dir=str(workspace_dir),
        depth_spec=args.depth if args.depth else None,
        explicit_start_date=args.start_date if args.start_date else None,
        explicit_end_date=args.end_date if args.end_date else None,
        train_ratio=float(args.train_ratio),
        daily_contribution_eur=args.daily_eur,
        max_position_weight=args.position_weight,
        horizon_seconds=args.horizon_seconds,
        skip_fetch=not bool(args.fetch_first),
        worker_threads=args.workers,
        fresh_start=bool(getattr(args, "fresh", False)),
        progress=progress,
    )

    try:
        result = await lab.run_grid_search(max_candidates=args.max_candidates)
    finally:
        progress.finish_all()

    reports_dir = workspace_dir / "idea_lab_reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H%M%S")
    depth_slug = str(result["depth"]["raw_spec"]).replace(" ", "_")
    json_path = reports_dir / f"idea_lab_{depth_slug}_{stamp}.json"
    md_path = reports_dir / f"idea_lab_{depth_slug}_{stamp}.md"
    json_path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    md_path.write_text(_render_idea_lab_markdown(result), encoding="utf-8")
    result["saved_files"] = {"json": str(json_path), "markdown": str(md_path)}

    applied = False
    if args.apply_best_to_config and result.get("best_idea") is not None and result.get("status") == "completed":
        applied = _apply_best_policy_to_strategy_file(Path(args.strategy_config), result["best_idea"])
    result["applied_best_to_strategy_config"] = applied
    return result


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run zero-token StrategyIdeaLab with incremental saving, Ctrl+C pause, and auto-resume."
    )
    parser.add_argument("--watchlist", default="config/watchlist.json", help="Path to watchlist JSON.")
    parser.add_argument("--strategy-config", default="config/strategy_and_retrospective.json", help="Strategy JSON.")
    parser.add_argument("--cache-dir", default="data/historical_cache", help="SQLite historical cache directory.")
    parser.add_argument("--data-dir", default="data/idea_lab_runs/latest", help="Idea Lab output directory.")
    parser.add_argument("--depth", default="", help="Historical lookback depth ('1h', '1d', '1mo', '1y').")
    parser.add_argument("--start-date", default="", help="Optional explicit start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default="", help="Optional explicit end date (YYYY-MM-DD).")
    parser.add_argument("--train-ratio", type=float, default=0.70, help="Fraction of steps used for Train (default 0.70).")
    parser.add_argument("--workers", type=int, default=None, help="Override execution.worker_threads from config.")
    parser.add_argument("--daily-eur", type=float, default=None, help="Override daily EUR contribution.")
    parser.add_argument("--position-weight", type=float, default=None, help="Override per-signal position weight.")
    parser.add_argument("--horizon-seconds", type=int, default=None, help="Override forecast horizon in seconds.")
    parser.add_argument("--max-candidates", type=int, default=None, help="Optional cap on number of grid candidates.")
    parser.add_argument("--fetch-first", action="store_true", help="Refresh historical cache once before grid sweep.")
    parser.add_argument("--fresh", action="store_true", help="Ignore existing checkpoint and start from scratch.")
    parser.add_argument("--apply-best-to-config", action="store_true", help="Write winning thresholds to --strategy-config.")
    args = parser.parse_args()

    res = asyncio.run(_run_idea_lab_cli(args))
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
