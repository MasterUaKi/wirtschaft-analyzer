# File: src/wirtschaft_analyzer/strategy_idea_lab.py
# Version: 0.3.12 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Multi-worker parallel zero-token offline laboratory evaluating threshold ideas on cached Bitemporal Replay.
# DE: Paralleles tokenfreies Offline-Experimentierlabor zur Bewertung von Schwellenwert-Ideen auf Replay-Daten.

from __future__ import annotations

import asyncio
import copy
import itertools
import json
import shutil
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from wirtschaft_analyzer.backtest_engine import BacktestConfig, BitemporalBacktestEngine
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector
from wirtschaft_analyzer.historical_prices import HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config
from wirtschaft_analyzer.progress_ui import StageProgressTracker


@dataclass(frozen=True)
class ExecutionConfig:
    """
    EN: CPU worker and monitoring thread configuration loaded from `execution` in strategy JSON.
    DE: Konfiguration der CPU-Worker- und Monitoring-Threads geladen aus `execution` der Strategie-JSON.
    """

    worker_threads: int = 5
    monitoring_threads: int = 1
    use_process_pool: bool = True
    max_concurrent_network_requests: int = 5


@dataclass(frozen=True)
class IdeaLabRankingWeights:
    test_roi_weight: float = 1.0
    test_hit_rate_weight: float = 0.15
    test_brier_penalty_weight: float = 10.0
    min_test_actionable_signals: int = 1


@dataclass(frozen=True)
class IdeaLabConfig:
    min_calibrated_probability_grid: List[float]
    min_buy_delta_pct_grid: List[float]
    min_matched_headlines_grid: List[int]
    symmetric_sell_delta: bool = True
    lock_candidate_thresholds: bool = True
    top_k_results: int = 5
    ranking_weights: IdeaLabRankingWeights = IdeaLabRankingWeights()


@dataclass(frozen=True)
class StrategyIdeaCandidate:
    idea_id: str
    min_calibrated_probability: float
    min_buy_delta_pct: float
    max_sell_delta_pct: float
    min_matched_headlines: int


def load_execution_config(
    *,
    config_path: str | Path = "config/strategy_and_retrospective.json",
    raw_config: Optional[Dict[str, Any]] = None,
    worker_override: Optional[int] = None,
) -> ExecutionConfig:
    """
    EN: Loads `execution` worker & monitoring thread settings from strategy JSON with optional CLI override.
    DE: Lädt `execution`-Worker- und Monitoring-Thread-Einstellungen aus der Strategie-JSON.
    """
    source_raw = raw_config
    if source_raw is None:
        p = Path(config_path)
        if p.exists():
            try:
                loaded = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    source_raw = loaded
            except Exception:
                source_raw = {}

    sec = (
        source_raw.get("execution")
        if isinstance(source_raw, dict) and isinstance(source_raw.get("execution"), dict)
        else {}
    )
    workers = int(worker_override) if worker_override is not None else int(sec.get("worker_threads", 5))
    workers = max(1, min(32, workers))
    mon = max(1, int(sec.get("monitoring_threads", 1)))
    net_req = max(1, int(sec.get("max_concurrent_network_requests", workers)))
    return ExecutionConfig(
        worker_threads=workers,
        monitoring_threads=mon,
        use_process_pool=bool(sec.get("use_process_pool", True)),
        max_concurrent_network_requests=net_req,
    )


def load_idea_lab_config(
    *,
    config_path: str | Path = "config/strategy_and_retrospective.json",
    raw_config: Optional[Dict[str, Any]] = None,
) -> IdeaLabConfig:
    source_raw = raw_config
    if source_raw is None:
        p = Path(config_path)
        if p.exists():
            try:
                loaded = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    source_raw = loaded
            except Exception:
                source_raw = {}

    sec = (
        source_raw.get("idea_lab")
        if isinstance(source_raw, dict) and isinstance(source_raw.get("idea_lab"), dict)
        else {}
    )
    w_sec = sec.get("ranking_weights") if isinstance(sec.get("ranking_weights"), dict) else {}

    prob_grid = [round(float(x), 4) for x in (sec.get("min_calibrated_probability_grid") or [0.60, 0.63, 0.66])]
    delta_grid = [round(float(x), 4) for x in (sec.get("min_buy_delta_pct_grid") or [0.60, 0.80])]
    hl_grid = [max(0, int(x)) for x in (sec.get("min_matched_headlines_grid") or [15, 25])]

    weights = IdeaLabRankingWeights(
        test_roi_weight=float(w_sec.get("test_roi_weight", 1.0)),
        test_hit_rate_weight=float(w_sec.get("test_hit_rate_weight", 0.15)),
        test_brier_penalty_weight=float(w_sec.get("test_brier_penalty_weight", 10.0)),
        min_test_actionable_signals=max(0, int(w_sec.get("min_test_actionable_signals", 1))),
    )

    return IdeaLabConfig(
        min_calibrated_probability_grid=prob_grid,
        min_buy_delta_pct_grid=delta_grid,
        min_matched_headlines_grid=hl_grid,
        symmetric_sell_delta=bool(sec.get("symmetric_sell_delta", True)),
        lock_candidate_thresholds=bool(sec.get("lock_candidate_thresholds", True)),
        top_k_results=max(1, int(sec.get("top_k_results", 5))),
        ranking_weights=weights,
    )


def build_candidate_grid(lab_cfg: IdeaLabConfig, *, base_sell_delta_pct: float = -0.80) -> List[StrategyIdeaCandidate]:
    candidates: List[StrategyIdeaCandidate] = []
    combos = itertools.product(
        lab_cfg.min_calibrated_probability_grid,
        lab_cfg.min_buy_delta_pct_grid,
        lab_cfg.min_matched_headlines_grid,
    )
    for idx, (prob, buy_delta, min_hl) in enumerate(combos, start=1):
        sell_delta = round(-abs(buy_delta), 4) if lab_cfg.symmetric_sell_delta else round(float(base_sell_delta_pct), 4)
        candidates.append(
            StrategyIdeaCandidate(
                idea_id=f"idea_{idx:02d}_p{int(round(prob * 100))}_d{int(round(buy_delta * 100))}_h{min_hl}",
                min_calibrated_probability=round(float(prob), 4),
                min_buy_delta_pct=round(float(buy_delta), 4),
                max_sell_delta_pct=sell_delta,
                min_matched_headlines=int(min_hl),
            )
        )
    return candidates


def score_idea_out_of_sample(
    *,
    test_metrics: Dict[str, Any],
    overall_metrics: Dict[str, Any],
    weights: IdeaLabRankingWeights,
) -> float:
    test_roi = float(test_metrics.get("roi_pct") or 0.0)
    test_hit = float(test_metrics.get("hit_rate_pct") or 0.0)
    test_trades = int(test_metrics.get("actionable_signals") or 0)
    overall_roi = float(overall_metrics.get("roi_pct") or 0.0)

    brier_raw = test_metrics.get("mean_brier_score")
    brier_val = float(brier_raw) if brier_raw is not None else 0.25

    score = (
        (test_roi * weights.test_roi_weight)
        + ((test_hit - 50.0) * weights.test_hit_rate_weight)
        - ((brier_val - 0.25) * weights.test_brier_penalty_weight)
        + (0.25 * overall_roi)
    )
    if test_trades < weights.min_test_actionable_signals:
        score -= 1.5
    return round(score, 4)


def _evaluate_candidate_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    """
    EN: Top-level picklable worker function executed inside ProcessPoolExecutor CPU workers.
    DE: Top-Level-Worker-Funktion für die parallele Ausführung in ProcessPoolExecutor-CPU-Prozessen.
    """
    cand_dict: Dict[str, Any] = task["candidate"]
    weights = IdeaLabRankingWeights(**task["ranking_weights"])
    ref_iso: Optional[str] = task.get("reference_time_iso")
    ref_dt = datetime.fromisoformat(ref_iso) if ref_iso else None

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
    bt_res = asyncio.run(BitemporalBacktestEngine(bt_cfg, progress=None).run(reference_time=ref_dt))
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


class StrategyIdeaLab:
    """
    EN: Evaluates all threshold candidate combinations across `worker_threads` parallel CPU workers
        while a dedicated monitoring thread renders live single-line progress with 0 LLM tokens.
    DE: Bewertet alle Schwellenwert-Kombinationen parallel auf `worker_threads` CPU-Workern,
        während ein dedizierter Monitoring-Thread den einzeiligen Live-Fortschritt anzeigt.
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

        cache_status = ["проверка SQLite-кэша"]
        cache_frac = [0.0]
        if self.progress:
            self.progress.start_stage(
                "cache_prep",
                f"Кэш истории ({win.spec.raw_spec}, потоков сети: {exec_cfg.max_concurrent_network_requests})",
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
                        cache_status.__setitem__(0, f"котировки {i}/{tot} ({tk})"),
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
                        cache_status.__setitem__(0, f"новости {ti}/{ttot} ({tk}) окно {wi}/{wtot}"),
                        cache_frac.__setitem__(0, 0.25 + 0.75 * (((ti - 1) + (wi / max(1, wtot))) / max(1, ttot))),
                    ),
                )
            finally:
                p_cache.close()
                n_cache.close()

        if self.progress:
            self.progress.complete_stage(
                f"идей: {len(candidates)}, воркеров CPU: {exec_cfg.worker_threads}, мониторинг: {exec_cfg.monitoring_threads}"
            )

        self.workspace_dir.mkdir(parents=True, exist_ok=True)
        candidates_root = self.workspace_dir / "candidates"
        if candidates_root.exists():
            shutil.rmtree(candidates_root, ignore_errors=True)
        candidates_root.mkdir(parents=True, exist_ok=True)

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
                }
            )

        total_cands = max(1, len(tasks))
        active_workers = min(exec_cfg.worker_threads, len(tasks)) if tasks else 0
        completed_cnt = [0]
        current_label = [f"готово: 0/{len(tasks)} | в работе: {active_workers} воркеров"]
        grid_frac = [0.0]

        if self.progress:
            self.progress.start_stage(
                "grid_sweep",
                f"Параллельный перебор {len(tasks)} идей ({exec_cfg.worker_threads} CPU + {exec_cfg.monitoring_threads} монитор)",
                status_fn=lambda: current_label[0],
                progress_fraction_fn=lambda: grid_frac[0],
            )

        evaluated: List[Dict[str, Any]] = []
        try:
            if exec_cfg.use_process_pool and active_workers > 1:
                loop = asyncio.get_running_loop()
                with ProcessPoolExecutor(max_workers=active_workers) as pool:
                    futures = [loop.run_in_executor(pool, _evaluate_candidate_worker, t) for t in tasks]
                    for fut in asyncio.as_completed(futures):
                        item = await fut
                        evaluated.append(item)
                        completed_cnt[0] += 1
                        rem = len(tasks) - completed_cnt[0]
                        in_flight = min(active_workers, rem)
                        c_id = item["candidate"]["idea_id"]
                        current_label[0] = f"готово: {completed_cnt[0]}/{len(tasks)} (последняя: {c_id}) | в работе: {in_flight}"
                        grid_frac[0] = completed_cnt[0] / total_cands
            else:
                for task in tasks:
                    c_id = task["candidate"]["idea_id"]
                    current_label[0] = f"готово: {completed_cnt[0]}/{len(tasks)} | текущая: {c_id}"
                    item = _evaluate_candidate_worker(task)
                    evaluated.append(item)
                    completed_cnt[0] += 1
                    grid_frac[0] = completed_cnt[0] / total_cands
                    await asyncio.sleep(0)
        finally:
            total_tokens_spent = sum(int(x.get("tokens_spent", 0)) for x in evaluated)
            if self.progress:
                self.progress.complete_stage(f"проверено идей: {len(evaluated)}, токенов LLM: {total_tokens_spent}")

        if self.progress:
            self.progress.start_stage("ranking", "Ранжирование идей по Out-of-Sample Test и экспорт победителя")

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
                "version": "0.3.12",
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
            self.progress.complete_stage(f"лидер: {win_label}")

        return {
            "version": "0.3.12",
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
