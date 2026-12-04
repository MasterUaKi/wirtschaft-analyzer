# File: src/wirtschaft_analyzer/idea_lab_helpers.py
# Version: 0.3.25 | Release Date: 2026-12-04
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Config loaders, candidate grid builders, scoring, and checkpoint persistence for StrategyIdeaLab.
# DE: Konfigurationslader, Raster-Builder, Bewertung und Checkpoint-Persistenz fuer StrategyIdeaLab.

from __future__ import annotations

import itertools
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class ExecutionConfig:
    worker_threads: int = 2
    monitoring_threads: int = 1
    use_process_pool: bool = True
    in_memory_workers: bool = True
    checkpoint_interval_days: int = 25
    auto_resume: bool = True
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

    sec = source_raw.get("execution") if isinstance(source_raw, dict) and isinstance(source_raw.get("execution"), dict) else {}
    workers = int(worker_override) if worker_override is not None else int(sec.get("worker_threads", 2))
    workers = max(1, min(32, workers))
    mon = max(1, int(sec.get("monitoring_threads", 1)))
    net_req = max(1, int(sec.get("max_concurrent_network_requests", 5)))
    ckpt_days = max(1, int(sec.get("checkpoint_interval_days", 25)))
    return ExecutionConfig(
        worker_threads=workers,
        monitoring_threads=mon,
        use_process_pool=bool(sec.get("use_process_pool", True)),
        in_memory_workers=bool(sec.get("in_memory_workers", True)),
        checkpoint_interval_days=ckpt_days,
        auto_resume=bool(sec.get("auto_resume", True)),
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

    sec = source_raw.get("idea_lab") if isinstance(source_raw, dict) and isinstance(source_raw.get("idea_lab"), dict) else {}
    w_sec = sec.get("ranking_weights") if isinstance(sec.get("ranking_weights"), dict) else {}

    prob_grid = [round(float(x), 4) for x in (sec.get("min_calibrated_probability_grid") or [0.52, 0.55, 0.58])]
    delta_grid = [round(float(x), 4) for x in (sec.get("min_buy_delta_pct_grid") or [0.20, 0.35, 0.50])]
    hl_grid = [max(0, int(x)) for x in (sec.get("min_matched_headlines_grid") or [3, 6, 10])]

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


def build_candidate_grid(lab_cfg: IdeaLabConfig, *, base_sell_delta_pct: float = -0.35) -> List[StrategyIdeaCandidate]:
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


def make_worker_slot_names(worker_count: int) -> List[str]:
    count = max(1, int(worker_count))
    pad = 2 if count >= 10 else 1
    return [f"W{i:0{pad}d}" for i in range(1, count + 1)]


def format_compact_worker_summary(
    worker_map: Any,
    slot_names: List[str],
    *,
    done_count: int,
    total_count: int,
) -> str:
    try:
        snapshot = dict(worker_map)
    except Exception:
        snapshot = {}

    active_entries: List[tuple[str, int, int, int, str]] = []
    for slot in slot_names:
        info = snapshot.get(slot)
        if isinstance(info, dict) and info.get("state") == "RUN":
            pct = int(round(max(0.0, min(1.0, float(info.get("frac") or 0.0))) * 100))
            step = int(info.get("step") or 0)
            tot = int(info.get("total") or 0)
            idea = str(info.get("idea") or "")
            active_entries.append((slot, pct, step, tot, idea))

    total_slots = len(slot_names)
    if not active_entries:
        return f"Done:{done_count}/{total_count} | Act:0/{total_slots}"

    if len(active_entries) == 1:
        sl, pc, st, tt, idea = active_entries[0]
        day_part = f" Day {st}/{tt}" if tt > 1 else ""
        return f"Done:{done_count}/{total_count} | {sl} {idea} ({pc}%{day_part})"

    valid_days = [(st, tt) for _, _, st, tt, _ in active_entries if tt > 1]
    day_txt = ""
    if valid_days:
        avg_st = int(round(sum(s for s, _ in valid_days) / len(valid_days)))
        max_tt = max(t for _, t in valid_days)
        day_txt = f" Day~{avg_st}/{max_tt}"

    first_two = " ".join(f"{sl}:{pc}%" for sl, pc, _, _, _ in active_entries[:2])
    last_one = f"{active_entries[-1][0]}:{active_entries[-1][1]}%"
    w_str = first_two if len(active_entries) <= 2 else f"{first_two}..{last_one}"
    return f"Done:{done_count}/{total_count} | Act:{len(active_entries)}/{total_slots}{day_txt} ({w_str})"


def save_idea_lab_checkpoint(
    checkpoint_path: Path,
    *,
    run_signature: Dict[str, Any],
    completed_by_id: Dict[str, Dict[str, Any]],
    status: str,
) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": "0.3.25",
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "status": status,
        "run_signature": run_signature,
        "completed_count": len(completed_by_id),
        "completed_by_id": completed_by_id,
    }
    tmp_path = checkpoint_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(checkpoint_path)


def load_idea_lab_checkpoint(
    checkpoint_path: Path,
    *,
    expected_signature: Dict[str, Any],
    candidates: List[StrategyIdeaCandidate],
) -> Dict[str, Dict[str, Any]]:
    if not checkpoint_path.exists():
        return {}
    try:
        raw = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or raw.get("run_signature") != expected_signature:
            return {}
        saved_map = raw.get("completed_by_id")
        if not isinstance(saved_map, dict):
            return {}
    except Exception:
        return {}

    valid_completed: Dict[str, Dict[str, Any]] = {}
    for cand in candidates:
        entry = saved_map.get(cand.idea_id)
        if isinstance(entry, dict) and entry.get("candidate") == asdict(cand):
            valid_completed[cand.idea_id] = entry
    return valid_completed
