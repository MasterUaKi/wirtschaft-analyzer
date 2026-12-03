# File: src/wirtschaft_analyzer/strategy_idea_lab.py
# Version: 0.3.16 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Multi-worker parallel zero-token offline laboratory rendering live EN/DE bars for all N configured workers.
# DE: Paralleles tokenfreies Offline-Experimentierlabor mit EN/DE-Live-Balken für alle N konfigurierten Worker.

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector
from wirtschaft_analyzer.historical_prices import HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config
from wirtschaft_analyzer.idea_lab_helpers import (
    ExecutionConfig,
    IdeaLabConfig,
    IdeaLabRankingWeights,
    StrategyIdeaCandidate,
    build_candidate_grid,
    format_worker_dashboard_lines,
    load_execution_config,
    load_idea_lab_config,
    make_worker_slot_names,
    score_idea_out_of_sample,
)
from wirtschaft_analyzer.progress_ui import StageProgressTracker

__all__ = [
    "ExecutionConfig",
    "IdeaLabConfig",
    "IdeaLabRankingWeights",
    "StrategyIdeaCandidate",
    "StrategyIdeaLab",
    "build_candidate_grid",
    "load_execution_config",
    "load_idea_lab_config",
    "make_worker_slot_names",
    "score_idea_out_of_sample",
]


def _evaluate_candidate_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    """
    EN: Picklable CPU worker function executing BitemporalBacktestEngine and reporting live day progress.
    DE: CPU-Worker-Funktion für BitemporalBacktestEngine mit Live-Fortschrittsmeldung pro Handelstag.
    """
    cand_dict: Dict[str, Any] = task["candidate"]
    cand_id = str(cand_dict["idea_id"])
    weights = IdeaLabRankingWeights(**task["ranking_weights"])
    ref_iso: Optional[str] = task.get("reference_time_iso")
    ref_dt = datetime.fromisoformat(ref_iso) if ref_iso else None

    shared_workers = task.get("shared_workers")
    slot_queue = task.get("slot_queue")
    slot_name: Optional[str] = task.get("fixed_slot")
    if slot_name is None and slot_queue is not None:
        slot_name = slot_queue.get()

    w_started = time.monotonic()

    def _update_slot(s_idx: int, s_tot: int, phase_tag: str, step_key: str) -> None:
        if shared_workers is None or slot_name is None:
            return
        if s_idx > 1 and s_idx < s_tot and (s_idx % 3 != 0):
            return
        frac = s_idx / max(1, s_tot)
        elapsed_w = max(0.05, time.monotonic() - w_started)
        eta_w = round(elapsed_w * (1.0 - frac) / frac, 1) if s_idx >= 2 and frac < 1.0 else None
        try:
            shared_workers[slot_name] = {
                "state": "RUN",
                "idea": cand_id,
                "frac": frac,
                "step": s_idx,
                "total": s_tot,
                "phase": phase_tag,
                "date": step_key[:10],
                "eta_sec": eta_w,
            }
        except Exception:
            pass

    _update_slot(0, 1, "INIT", "-")
    try:
        bt_cfg = BacktestConfig(
            watchlist_path=task["watchlist_path"],
            strategy_config_path=task["cand_cfg_path"],
            cache_dir=task["cache_dir"],
            data_dir=task["cand_dir"],
            depth_spec=task["depth_spec"],
            explicit_start_date=task.get("explicit_start_date"),
            explicit_end_date=task.get("explicit_end_date"),
            train_ratio=float(task["train_ratio"]),
            daily_contribution_eur=task.get("daily_contribution_eur"),
            max_position_weight=task.get("max_position_weight"),
            horizon_seconds=task.get("horizon_seconds"),
            offline_symbolic=True,
            skip_fetch=True,
            freeze_evolution_in_test=True,
        )
        bt_res = asyncio.run(
            BitemporalBacktestEngine(bt_cfg, progress=None, on_step_progress=_update_slot).run(reference_time=ref_dt)
        )
        spent_tok = int(bt_res["token_economics"]["spent_since_start"]["total_tokens_spent"])
        tr_m = bt_res["metrics_train"]
        te_m = bt_res["metrics_test_out_of_sample"]
        ov_m = bt_res["metrics_overall"]
        comp_score = score_idea_out_of_sample(test_metrics=te_m, overall_metrics=ov_m, weights=weights)

        return {
            "candidate": cand_dict,
            "composite_score": comp_score,
            "train_metrics": tr_m,
            "test_metrics": te_m,
            "overall_metrics": ov_m,
            "final_skill_version": bt_res["skill_evolution"]["final_active_skill_version"],
            "tokens_spent": spent_tok,
        }
    finally:
        if shared_workers is not None and slot_name is not None:
            try:
                shared_workers[slot_name] = {"state": "IDLE", "idea": "-", "frac": 0.0}
            except Exception:
                pass
        if slot_queue is not None and slot_name is not None:
            try:
                slot_queue.put(slot_name)
            except Exception:
                pass


class StrategyIdeaLab:
    """
    EN: Evaluates all threshold candidate combinations across all N configured CPU workers
        while a dedicated monitoring thread renders live EN/DE per-worker progress bars.
    DE: Bewertet alle Schwellenwert-Kombinationen parallel auf allen N konfigurierten CPU-Workern
        mit Live-EN/DE-Fortschrittsbalken pro Worker.
    """

    def __init__(
        self,
        *,
        watchlist_path: str = "config/watchlist.json",
        strategy_config_path: str = "config/strategy_and_retrospective.json",
        cache_dir: str = "data/historical_cache",
        workspace_dir: str = "data/idea_lab_runs/latest",
        depth_spec: Optional[str | int | Dict[str, Any] | HistoricalDepthSpec] = None,
        explicit_start_date: Optional[str] = None,
        explicit_end_date: Optional[str] = None,
        train_ratio: float = 0.70,
        daily_contribution_eur: Optional[float] = None,
        max_position_weight: Optional[float] = None,
        horizon_seconds: Optional[int] = None,
        skip_fetch: bool = True,
        worker_threads: Optional[int] = None,
        progress: Optional[StageProgressTracker] = None,
    ) -> None:
        self.watchlist_path = watchlist_path
        self.strategy_config_path = strategy_config_path
        self.cache_dir = cache_dir
        self.workspace_dir = Path(workspace_dir)
        self.depth_spec = depth_spec
        self.explicit_start_date = explicit_start_date
        self.explicit_end_date = explicit_end_date
        self.train_ratio = float(train_ratio)
        self.daily_contribution_eur = daily_contribution_eur
        self.max_position_weight = max_position_weight
        self.horizon_seconds = horizon_seconds
        self.skip_fetch = bool(skip_fetch)
        self.worker_threads_override = worker_threads
        self.progress = progress

    def _load_base_strategy_raw(self) -> Dict[str, Any]:
        p = Path(self.strategy_config_path)
        if not p.exists():
            return {}
        loaded = json.loads(p.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}

    def _load_watchlist_instruments(self) -> tuple[List[str], Dict[str, str]]:
        p = Path(self.watchlist_path)
        if not p.exists():
            return [], {}
        raw = json.loads(p.read_text(encoding="utf-8"))
        items = raw.get("instruments") if isinstance(raw.get("instruments"), list) else []
        tickers: List[str] = []
        queries: Dict[str, str] = {}
        for it in items:
            if isinstance(it, dict) and it.get("ticker"):
                t_up = str(it["ticker"]).upper()
                tickers.append(t_up)
                queries[t_up] = str(it.get("canonical_name") or it.get("name") or t_up)
        return tickers, queries

    def _write_candidate_strategy_config(
        self,
        *,
        base_raw: Dict[str, Any],
        candidate: StrategyIdeaCandidate,
        lab_cfg: IdeaLabConfig,
        target_path: Path,
    ) -> None:
        cfg = copy.deepcopy(base_raw)
        fc = cfg.setdefault("forecasting", {})
        fc["enable_semantic_predictor"] = False
        fc["enable_llm_threshold_tuning"] = False
        fc["min_matched_headlines_for_directional"] = candidate.min_matched_headlines

        pol = cfg.setdefault("signal_policy", {})
        pol["min_calibrated_probability"] = candidate.min_calibrated_probability
        pol["min_buy_delta_pct"] = candidate.min_buy_delta_pct
        pol["max_sell_delta_pct"] = candidate.max_sell_delta_pct
        pol["min_matched_headlines"] = candidate.min_matched_headlines

        if lab_cfg.lock_candidate_thresholds:
            adapt = cfg.setdefault("threshold_adaptation", {})
            adapt["min_prob_corridor_low"] = candidate.min_calibrated_probability
            adapt["min_prob_corridor_high"] = candidate.min_calibrated_probability

        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")

    async def run_grid_search(
        self,
        *,
        reference_time: Optional[datetime] = None,
        max_candidates: Optional[int] = None,
    ) -> Dict[str, Any]:
        base_raw = self._load_base_strategy_raw()
        base_pol = base_raw.get("signal_policy") if isinstance(base_raw.get("signal_policy"), dict) else {}
        lab_cfg = load_idea_lab_config(config_path=self.strategy_config_path, raw_config=base_raw)
        exec_cfg = load_execution_config(
            config_path=self.strategy_config_path,
            raw_config=base_raw,
            worker_override=self.worker_threads_override,
        )

        candidates = build_candidate_grid(
            lab_cfg,
            base_sell_delta_pct=float(base_pol.get("max_sell_delta_pct", -0.80)),
        )
        if max_candidates is not None and int(max_candidates) > 0:
            candidates = candidates[: int(max_candidates)]

        win = load_historical_depth_config(
            config_path=self.strategy_config_path,
            depth_override=self.depth_spec,
            reference_time=reference_time,
        )

        cache_status = ["SQLite cache check / Cache-Pruefung"]
        cache_frac = [0.0]
        if self.progress:
            self.progress.start_stage(
                "cache_prep",
                f"History Cache / Historischer Cache ({win.spec.raw_spec}, net_workers={exec_cfg.max_concurrent_network_requests})",
                status_fn=lambda: cache_status[0],
                progress_fraction_fn=lambda: cache_frac[0],
            )

        if not self.skip_fetch:
            tickers, queries = self._load_watchlist_instruments()
            cache_root = Path(self.cache_dir)
            p_cache = HistoricalPriceCache(cache_root / "prices.db")
            n_cache = HistoricalNewsCache(cache_root / "news.db")
            try:
                await HistoricalPriceCollector(p_cache).collect_for_depth(
                    tickers,
                    depth_spec=win.spec,
                    config_path=self.strategy_config_path,
                    reference_time=reference_time,
                    max_workers=exec_cfg.max_concurrent_network_requests,
                    on_progress=lambda i, tot, tk: (
                        cache_status.__setitem__(0, f"Quotes/Kurse {i}/{tot} ({tk})"),
                        cache_frac.__setitem__(0, 0.25 * (i / max(1, tot))),
                    ),
                )
                await HistoricalNewsCollector(n_cache).collect_for_depth(
                    queries,
                    depth_spec=win.spec,
                    config_path=self.strategy_config_path,
                    reference_time=reference_time,
                    max_workers=exec_cfg.max_concurrent_network_requests,
                    on_progress=lambda ti, ttot, tk, wi, wtot: (
                        cache_status.__setitem__(0, f"News {ti}/{ttot} ({tk}) win/Fenster {wi}/{wtot}"),
                        cache_frac.__setitem__(0, 0.25 + 0.75 * (((ti - 1) + (wi / max(1, wtot))) / max(1, ttot))),
                    ),
                )
            finally:
                p_cache.close()
                n_cache.close()

        if self.progress:
            self.progress.complete_stage(
                f"ideas/Ideen={len(candidates)}, CPU_workers={exec_cfg.worker_threads}, monitor={exec_cfg.monitoring_threads}"
            )

        self.workspace_dir.mkdir(parents=True, exist_ok=True)
        candidates_root = self.workspace_dir / "candidates"
        if candidates_root.exists():
            shutil.rmtree(candidates_root, ignore_errors=True)
        candidates_root.mkdir(parents=True, exist_ok=True)

        total_cands = max(1, len(candidates))
        active_workers = min(exec_cfg.worker_threads, len(candidates)) if candidates else 1
        slot_names = make_worker_slot_names(active_workers)
        completed_cnt = [0]
        last_done_id = ["-"]

        use_mp = bool(exec_cfg.use_process_pool and active_workers > 1)
        mgr = multiprocessing.Manager() if use_mp else None
        shared_workers: Any = mgr.dict() if mgr is not None else {}
        slot_queue: Any = mgr.Queue() if mgr is not None else None
        for s in slot_names:
            shared_workers[s] = {"state": "IDLE", "idea": "-", "frac": 0.0}
            if slot_queue is not None:
                slot_queue.put(s)

        tasks: List[Dict[str, Any]] = []
        for cand in candidates:
            cand_dir = candidates_root / cand.idea_id
            cand_cfg_path = cand_dir / "strategy_config.json"
            self._write_candidate_strategy_config(
                base_raw=base_raw,
                candidate=cand,
                lab_cfg=lab_cfg,
                target_path=cand_cfg_path,
            )
            tasks.append(
                {
                    "candidate": asdict(cand),
                    "ranking_weights": asdict(lab_cfg.ranking_weights),
                    "watchlist_path": self.watchlist_path,
                    "cand_cfg_path": str(cand_cfg_path),
                    "cache_dir": self.cache_dir,
                    "cand_dir": str(cand_dir),
                    "depth_spec": win.spec.raw_spec,
                    "explicit_start_date": self.explicit_start_date,
                    "explicit_end_date": self.explicit_end_date,
                    "train_ratio": self.train_ratio,
                    "daily_contribution_eur": self.daily_contribution_eur,
                    "max_position_weight": self.max_position_weight,
                    "horizon_seconds": self.horizon_seconds,
                    "reference_time_iso": reference_time.isoformat() if reference_time is not None else None,
                    "shared_workers": shared_workers,
                    "slot_queue": slot_queue if use_mp else None,
                    "fixed_slot": None if use_mp else slot_names[0],
                }
            )

        def _overall_grid_frac() -> float:
            try:
                snap = dict(shared_workers)
                active_sum = sum(
                    float(v.get("frac") or 0.0)
                    for v in snap.values()
                    if isinstance(v, dict) and v.get("state") == "RUN"
                )
            except Exception:
                active_sum = 0.0
            return min(0.99, (completed_cnt[0] + active_sum) / total_cands)

        if self.progress:
            self.progress.start_stage(
                "grid_sweep",
                f"Grid Sweep / Rastersuche ({len(tasks)} ideas/Ideen, {active_workers} CPU + {exec_cfg.monitoring_threads} Monitor)",
                status_fn=lambda: f"Done/Fertig: {completed_cnt[0]}/{len(tasks)} | Last/Letzte: {last_done_id[0]}",
                progress_fraction_fn=_overall_grid_frac,
                worker_lines_fn=lambda: format_worker_dashboard_lines(shared_workers, slot_names),
            )

        evaluated: List[Dict[str, Any]] = []
        try:
            if use_mp:
                loop = asyncio.get_running_loop()
                with ProcessPoolExecutor(max_workers=active_workers) as pool:
                    futures = [loop.run_in_executor(pool, _evaluate_candidate_worker, t) for t in tasks]
                    for fut in asyncio.as_completed(futures):
                        item = await fut
                        evaluated.append(item)
                        completed_cnt[0] += 1
                        last_done_id[0] = str(item["candidate"]["idea_id"])
            else:
                for task in tasks:
                    item = _evaluate_candidate_worker(task)
                    evaluated.append(item)
                    completed_cnt[0] += 1
                    last_done_id[0] = str(item["candidate"]["idea_id"])
                    await asyncio.sleep(0)
        finally:
            total_tokens_spent = sum(int(x.get("tokens_spent", 0)) for x in evaluated)
            if self.progress:
                self.progress.complete_stage(
                    f"evaluated/geprueft={len(evaluated)}, LLM_tokens={total_tokens_spent}"
                )
            if mgr is not None:
                try:
                    mgr.shutdown()
                except Exception:
                    pass

        if self.progress:
            self.progress.start_stage("ranking", "Out-of-Sample Ranking & Winner Export / Bewertung")

        evaluated.sort(
            key=lambda item: (
                float(item["composite_score"]),
                float(item["test_metrics"].get("roi_pct") or 0.0),
                float(item["test_metrics"].get("hit_rate_pct") or 0.0),
                float(item["overall_metrics"].get("roi_pct") or 0.0),
            ),
            reverse=True,
        )
        for rank_idx, item in enumerate(evaluated, start=1):
            item["rank"] = rank_idx

        winner = evaluated[0] if evaluated else None
        best_policy_path: Optional[Path] = None
        if winner is not None:
            w_cand = winner["candidate"]
            best_policy_payload = {
                "version": "0.3.16",
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "source_idea_id": w_cand["idea_id"],
                "composite_score": winner["composite_score"],
                "signal_policy": {
                    "min_calibrated_probability": w_cand["min_calibrated_probability"],
                    "min_buy_delta_pct": w_cand["min_buy_delta_pct"],
                    "max_sell_delta_pct": w_cand["max_sell_delta_pct"],
                    "min_matched_headlines": w_cand["min_matched_headlines"],
                },
                "test_metrics": winner["test_metrics"],
                "train_metrics": winner["train_metrics"],
            }
            best_policy_path = self.workspace_dir / "best_strategy_policy.json"
            best_policy_path.write_text(
                json.dumps(best_policy_payload, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )

        if self.progress:
            win_label = winner["candidate"]["idea_id"] if winner else "none"
            self.progress.complete_stage(f"winner/Sieger={win_label}")

        return {
            "version": "0.3.16",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "mode": "parallel_zero_token_idea_lab",
            "execution": asdict(exec_cfg),
            "total_tokens_spent": total_tokens_spent,
            "depth": {
                "raw_spec": win.spec.raw_spec,
                "unit": win.spec.unit,
                "value": win.spec.value,
                "bar_interval": win.spec.bar_interval,
            },
            "train_ratio": round(self.train_ratio, 4),
            "candidates_evaluated": len(evaluated),
            "best_idea": winner,
            "top_leaderboard": evaluated[: lab_cfg.top_k_results],
            "all_results": evaluated,
            "best_policy_artifact": str(best_policy_path) if best_policy_path is not None else None,
        }
