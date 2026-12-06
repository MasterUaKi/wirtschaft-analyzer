# File: src/wirtschaft_analyzer/strategy_idea_lab.py
# Version: 0.4.0 | Release Date: 2026-12-05
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Zero-token StrategyIdeaLab with precomputed market dataset sharing across workers, pause, and resume.
# DE: Tokenfreies StrategyIdeaLab mit Weitergabe vorab berechneter Marktdaten an Worker, Pause & Resume.

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
import pickle
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.backtest_helpers import GracefulPauseGuard, parse_step_dt
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector
from wirtschaft_analyzer.historical_prices import HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config
from wirtschaft_analyzer.idea_lab_helpers import (
    ExecutionConfig,
    IdeaLabConfig,
    IdeaLabRankingWeights,
    StrategyIdeaCandidate,
    build_candidate_grid,
    format_compact_worker_summary,
    load_execution_config,
    load_idea_lab_config,
    load_idea_lab_checkpoint,
    make_worker_slot_names,
    save_idea_lab_checkpoint,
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
    "format_compact_worker_summary",
    "load_execution_config",
    "load_idea_lab_config",
    "make_worker_slot_names",
    "score_idea_out_of_sample",
    "build_precomputed_market_pack",
]


def build_precomputed_market_pack(
    *,
    tickers: List[str],
    steps: List[str],
    price_cache: HistoricalPriceCache,
    news_cache: HistoricalNewsCache,
    lookback_days: int,
    lookback_seconds: Optional[int],
) -> Dict[str, Any]:
    """
    EN: Precomputes historical price bars, price deltas, and ticker-filtered news items once per replay window
        so worker processes reuse identical market inputs without redundant SQLite queries.
    DE: Berechnet historische Kursbars, Kursdeltas und ticker-gefilterte News einmal pro Replay-Fenster vor,
        damit Worker-Prozesse dieselben Marktdaten ohne doppelte SQLite-Abfragen wiederverwenden.
    """
    prev_close_by_ticker: Dict[str, float] = {}
    step_entries: List[Dict[str, Any]] = []

    for step_key in steps:
        step_dt = parse_step_dt(step_key)
        bars_by_ticker: Dict[str, Optional[Dict[str, Any]]] = {}
        news_by_ticker: Dict[str, List[Dict[str, Any]]] = {}
        visible_news_count = 0

        for tkr in tickers:
            bar = price_cache.get_bar_on_or_before(tkr, step_key)
            if bar is not None:
                close_px = float(bar.close_price)
                open_px = float(bar.open_price) if bar.open_price is not None else close_px
                prev_px = prev_close_by_ticker.get(tkr, open_px)
                delta_pct = ((close_px - prev_px) / prev_px * 100.0) if prev_px > 0 else 0.0
                prev_close_by_ticker[tkr] = close_px
                bars_by_ticker[tkr] = {
                    "ticker": tkr,
                    "close_price": close_px,
                    "open_price": bar.open_price,
                    "high_price": bar.high_price,
                    "low_price": bar.low_price,
                    "volume": bar.volume,
                    "source": bar.source,
                    "bar_date": bar.bar_date,
                    "delta_pct": round(delta_pct, 4),
                }
            else:
                bars_by_ticker[tkr] = None

            headlines = news_cache.get_headlines_up_to(
                tkr,
                as_of_dt=step_dt,
                lookback_days=lookback_days,
                lookback_seconds=lookback_seconds,
            )
            visible_news_count += len(headlines)
            news_by_ticker[tkr] = [
                {
                    "headline_hash": item.headline_hash,
                    "title": item.title,
                    "sentiment_score": item.sentiment_score,
                    "source_name": item.source_name,
                    "link": item.link,
                    "published_at": item.published_at,
                }
                for item in headlines
            ]

        step_entries.append(
            {
                "step_key": step_key,
                "step_dt_iso": step_dt.isoformat(),
                "bars_by_ticker": bars_by_ticker,
                "news_by_ticker": news_by_ticker,
                "visible_news_count": visible_news_count,
            }
        )

    return {
        "version": "0.4.0",
        "tickers": list(tickers),
        "steps": list(steps),
        "step_entries": step_entries,
    }


async def _evaluate_candidate_async(task: Dict[str, Any]) -> Dict[str, Any]:
    # EN: Evaluates a single candidate strategy using precomputed market inputs when provided.
    # DE: Bewertet einen einzelnen Strategiekandidaten mithilfe vorab berechneter Marktdaten.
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
            freeze_evolution_always=bool(task.get("freeze_evolution_always", True)),
            in_memory=bool(task.get("in_memory", True)),
            checkpoint_interval_days=int(task.get("checkpoint_interval_days", 25)),
            resume_from_checkpoint=bool(task.get("resume_from_checkpoint", True)),
        )
        engine = BitemporalBacktestEngine(
            bt_cfg,
            progress=None,
            on_step_progress=_update_slot,
            pause_event=task.get("pause_event"),
        )
        pack_path_raw = task.get("precomputed_pack_path")
        if pack_path_raw and Path(pack_path_raw).exists():
            engine._precomputed_market_pack = pickle.loads(Path(pack_path_raw).read_bytes())

        bt_res = await engine.run(reference_time=ref_dt)
        if bt_res.get("status") == "paused":
            return {
                "status": "paused",
                "candidate": cand_dict,
                "completed_steps": bt_res.get("completed_steps", 0),
                "total_steps": bt_res.get("total_steps", 0),
            }

        spent_tok = int(bt_res["token_economics"]["spent_since_start"]["total_tokens_spent"])
        tr_m, te_m, ov_m = bt_res["metrics_train"], bt_res["metrics_test_out_of_sample"], bt_res["metrics_overall"]
        comp_score = score_idea_out_of_sample(test_metrics=te_m, overall_metrics=ov_m, weights=weights)
        return {
            "status": "completed",
            "candidate": cand_dict,
            "composite_score": comp_score,
            "train_metrics": tr_m,
            "test_metrics": te_m,
            "overall_metrics": ov_m,
            "final_skill_version": bt_res["skill_evolution"]["final_active_skill_version"],
            "evolutions_count": bt_res["skill_evolution"]["evolutions_count"],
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


def _evaluate_candidate_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    return asyncio.run(_evaluate_candidate_async(task))


class StrategyIdeaLab:
    """
    EN: Zero-token parallel strategy grid evaluator that builds a shared precomputed market pack once
        and passes it to candidate workers to avoid repeated cache lookups and feature calculations.
    DE: Tokenfreier paralleler Strategie-Evaluator, der einmalig ein gemeinsames Marktdatenpaket
        vorberechnet und an Worker weitergibt, um wiederholte Abfragen und Berechnungen zu vermeiden.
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
        fresh_start: bool = False,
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
        self.fresh_start = bool(fresh_start)
        self.progress = progress

    def _load_base_strategy_raw(self) -> Dict[str, Any]:
        p = Path(self.strategy_config_path)
        if not p.exists():
            return {}
        loaded = json.loads(p.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}

    def _load_watchlist_instruments(self) -> Tuple[List[str], Dict[str, str]]:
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

    def _rank_and_export_best(self, evaluated: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], Optional[Path]]:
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
            payload = {
                "version": "0.4.0",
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
            best_policy_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return winner, best_policy_path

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

        candidates = build_candidate_grid(lab_cfg, base_sell_delta_pct=float(base_pol.get("max_sell_delta_pct", -0.35)))
        if max_candidates is not None and int(max_candidates) > 0:
            candidates = candidates[: int(max_candidates)]

        win = load_historical_depth_config(
            config_path=self.strategy_config_path,
            depth_override=self.depth_spec,
            reference_time=reference_time,
        )
        run_sig = {
            "depth": win.spec.raw_spec,
            "train_ratio": round(self.train_ratio, 4),
            "start_date": self.explicit_start_date or "",
            "end_date": self.explicit_end_date or "",
        }
        self.workspace_dir.mkdir(parents=True, exist_ok=True)
        ckpt_path = self.workspace_dir / "idea_lab_checkpoint.json"
        candidates_root = self.workspace_dir / "candidates"
        pack_path = self.workspace_dir / "precomputed_market_pack.pkl"

        resume_active = bool(exec_cfg.auto_resume and not self.fresh_start)
        completed_by_id: Dict[str, Dict[str, Any]] = (
            load_idea_lab_checkpoint(ckpt_path, expected_signature=run_sig, candidates=candidates) if resume_active else {}
        )
        if not resume_active or not completed_by_id:
            if candidates_root.exists() and not resume_active:
                shutil.rmtree(candidates_root, ignore_errors=True)
        candidates_root.mkdir(parents=True, exist_ok=True)

        tickers, queries = self._load_watchlist_instruments()
        start_bound = self.explicit_start_date or (
            win.start_dt.isoformat() if win.spec.unit == "hour" else win.start_date.isoformat()
        )
        end_bound = self.explicit_end_date or (
            win.end_dt.isoformat() if win.spec.unit == "hour" else win.end_date.isoformat()
        )
        lookback_days = 1 if win.spec.unit == "hour" else 7
        lookback_sec = win.spec.total_seconds if win.spec.unit == "hour" else None

        cache_status = ["SQLite cache & precompute / Cache & Vorberechnung"]
        cache_frac = [0.0]
        if self.progress:
            self.progress.start_stage(
                "cache_prep",
                f"History Cache & Pack ({win.spec.raw_spec})",
                status_fn=lambda: cache_status[0],
                progress_fraction_fn=lambda: cache_frac[0],
            )

        cache_root = Path(self.cache_dir)
        p_cache = HistoricalPriceCache(cache_root / "prices.db")
        n_cache = HistoricalNewsCache(cache_root / "news.db")
        try:
            # EN: Read optional force_refresh from historical_depth config section (default False).
            # DE: Optionales force_refresh aus historical_depth-Konfiguration lesen (Standard False).
            hist_cfg = base_raw.get("historical_depth") if isinstance(base_raw.get("historical_depth"), dict) else {}
            cfg_force_refresh = bool(hist_cfg.get("force_refresh", False))

            if not self.skip_fetch:
                await HistoricalPriceCollector(p_cache).collect_for_depth(
                    tickers,
                    depth_spec=win.spec,
                    config_path=self.strategy_config_path,
                    reference_time=reference_time,
                    force_refresh=cfg_force_refresh,
                    max_workers=exec_cfg.max_concurrent_network_requests,
                    on_progress=lambda i, tot, tk: (
                        cache_status.__setitem__(0, f"Quotes {i}/{tot} ({tk})"),
                        cache_frac.__setitem__(0, 0.20 * (i / max(1, tot))),
                    ),
                )
                await HistoricalNewsCollector(n_cache).collect_for_depth(
                    queries,
                    depth_spec=win.spec,
                    config_path=self.strategy_config_path,
                    reference_time=reference_time,
                    max_workers=exec_cfg.max_concurrent_network_requests,
                    on_progress=lambda ti, ttot, tk, wi, wtot: (
                        cache_status.__setitem__(0, f"News {ti}/{ttot} ({tk}) win {wi}/{wtot}"),
                        cache_frac.__setitem__(0, 0.20 + 0.60 * (((ti - 1) + (wi / max(1, wtot))) / max(1, ttot))),
                    ),
                )

            steps = p_cache.list_trading_dates(tickers, start_date=start_bound, end_date=end_bound) or [
                win.end_date.isoformat()
            ]
            cache_status[0] = f"Precomputing {len(steps)} steps for {len(candidates)} ideas"
            cache_frac[0] = 0.85
            market_pack = build_precomputed_market_pack(
                tickers=tickers,
                steps=steps,
                price_cache=p_cache,
                news_cache=n_cache,
                lookback_days=lookback_days,
                lookback_seconds=lookback_sec,
            )
            pack_path.write_bytes(pickle.dumps(market_pack, protocol=pickle.HIGHEST_PROTOCOL))
            cache_frac[0] = 1.0
        finally:
            p_cache.close()
            n_cache.close()

        pending_cands = [c for c in candidates if c.idea_id not in completed_by_id]
        if self.progress:
            resumed_note = f", resumed={len(completed_by_id)}" if completed_by_id else ""
            self.progress.complete_stage(
                f"ideas={len(candidates)}, steps={len(steps)}, CPU={exec_cfg.worker_threads}W{resumed_note}"
            )

        total_cands = max(1, len(candidates))
        active_workers = min(exec_cfg.worker_threads, max(1, len(pending_cands)))
        slot_names = make_worker_slot_names(active_workers)
        completed_cnt = [len(completed_by_id)]

        use_mp = bool(exec_cfg.use_process_pool and len(pending_cands) > 0)
        mgr = multiprocessing.Manager() if use_mp else None
        shared_workers: Any = mgr.dict() if mgr is not None else {}
        slot_queue: Any = mgr.Queue() if mgr is not None else None
        pause_event: Any = mgr.Event() if mgr is not None else None
        for s in slot_names:
            shared_workers[s] = {"state": "IDLE", "idea": "-", "frac": 0.0}
            if slot_queue is not None:
                slot_queue.put(s)

        tasks: List[Dict[str, Any]] = []
        for cand in pending_cands:
            cand_dir = candidates_root / cand.idea_id
            cand_cfg_path = cand_dir / "strategy_config.json"
            self._write_candidate_strategy_config(
                base_raw=base_raw, candidate=cand, lab_cfg=lab_cfg, target_path=cand_cfg_path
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
                    "precomputed_pack_path": str(pack_path),
                    "explicit_start_date": self.explicit_start_date,
                    "explicit_end_date": self.explicit_end_date,
                    "train_ratio": self.train_ratio,
                    "daily_contribution_eur": self.daily_contribution_eur,
                    "max_position_weight": self.max_position_weight,
                    "horizon_seconds": self.horizon_seconds,
                    "reference_time_iso": reference_time.isoformat() if reference_time is not None else None,
                    "in_memory": exec_cfg.in_memory_workers,
                    "checkpoint_interval_days": exec_cfg.checkpoint_interval_days,
                    "resume_from_checkpoint": resume_active,
                    "freeze_evolution_always": bool(lab_cfg.lock_candidate_thresholds),
                    "shared_workers": shared_workers,
                    "slot_queue": slot_queue if use_mp else None,
                    "fixed_slot": None if use_mp else slot_names[0],
                    "pause_event": pause_event,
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
                f"Grid Sweep ({len(candidates)} ideas, {active_workers}W, Ctrl+C=Pause)",
                status_fn=lambda: format_compact_worker_summary(
                    shared_workers, slot_names, done_count=completed_cnt[0], total_count=len(candidates)
                ),
                progress_fraction_fn=_overall_grid_frac,
            )

        paused_detected = False
        try:
            with GracefulPauseGuard(pause_event) as pause_guard:
                if use_mp:
                    loop = asyncio.get_running_loop()
                    with ProcessPoolExecutor(max_workers=active_workers) as pool:
                        futures = [loop.run_in_executor(pool, _evaluate_candidate_worker, t) for t in tasks]
                        for fut in asyncio.as_completed(futures):
                            item = await fut
                            if item.get("status") == "paused" or pause_guard.pause_requested:
                                paused_detected = True
                                continue
                            c_id = str(item["candidate"]["idea_id"])
                            completed_by_id[c_id] = item
                            completed_cnt[0] = len(completed_by_id)
                            save_idea_lab_checkpoint(
                                ckpt_path,
                                run_signature=run_sig,
                                completed_by_id=completed_by_id,
                                status="in_progress",
                            )
                            self._rank_and_export_best(list(completed_by_id.values()))
                else:
                    for task in tasks:
                        if pause_guard.pause_requested:
                            paused_detected = True
                            break
                        item = await _evaluate_candidate_async(task)
                        if item.get("status") == "paused" or pause_guard.pause_requested:
                            paused_detected = True
                            break
                        c_id = str(item["candidate"]["idea_id"])
                        completed_by_id[c_id] = item
                        completed_cnt[0] = len(completed_by_id)
                        save_idea_lab_checkpoint(
                            ckpt_path,
                            run_signature=run_sig,
                            completed_by_id=completed_by_id,
                            status="in_progress",
                        )
                        self._rank_and_export_best(list(completed_by_id.values()))
                        await asyncio.sleep(0)
        finally:
            total_tokens_spent = sum(int(x.get("tokens_spent", 0)) for x in completed_by_id.values())
            if self.progress:
                end_tag = (
                    f"PAUSED saved={len(completed_by_id)}/{len(candidates)}"
                    if paused_detected
                    else f"evaluated={len(completed_by_id)}, LLM_tokens={total_tokens_spent}"
                )
                self.progress.complete_stage(end_tag)
            if mgr is not None:
                try:
                    mgr.shutdown()
                except Exception:
                    pass

        evaluated = [completed_by_id[c.idea_id] for c in candidates if c.idea_id in completed_by_id]
        winner, best_policy_path = self._rank_and_export_best(evaluated)
        run_status = "paused" if paused_detected and len(evaluated) < len(candidates) else "completed"
        save_idea_lab_checkpoint(ckpt_path, run_signature=run_sig, completed_by_id=completed_by_id, status=run_status)

        if self.progress:
            self.progress.start_stage("ranking", "Out-of-Sample Ranking & Winner Export")
            win_label = winner["candidate"]["idea_id"] if winner else "none"
            self.progress.complete_stage(f"status={run_status}, winner={win_label}")

        return {
            "status": run_status,
            "version": "0.4.0",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "mode": "parallel_zero_token_idea_lab_precomputed",
            "execution": asdict(exec_cfg),
            "precomputed_pack_path": str(pack_path),
            "total_tokens_spent": total_tokens_spent,
            "depth": {
                "raw_spec": win.spec.raw_spec,
                "unit": win.spec.unit,
                "value": win.spec.value,
                "bar_interval": win.spec.bar_interval,
            },
            "train_ratio": round(self.train_ratio, 4),
            "candidates_total": len(candidates),
            "candidates_evaluated": len(evaluated),
            "checkpoint_file": str(ckpt_path),
            "best_idea": winner,
            "top_leaderboard": evaluated[: lab_cfg.top_k_results],
            "all_results": evaluated,
            "best_policy_artifact": str(best_policy_path) if best_policy_path is not None else None,
        }
