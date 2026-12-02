# File: src/wirtschaft_analyzer/rule_synthesizer.py
# Version: 0.3.10 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: [https://github.com/MasterUaKi/wirtschaft-analyzer](https://github.com/MasterUaKi/wirtschaft-analyzer)
# EN: Config-driven System 2 rule and System 1 skill synthesizer adapting min_prob inside configured corridor.
# DE: Konfigurationsgesteuerter System-2-Regel- und System-1-Skill-Synthesizer für min_prob im Korridor.

from __future__ import annotations

import copy
import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from pydantic import BaseModel, Field

from wirtschaft_analyzer.llm_threshold_advisor import (
    LLMThresholdAdvisor,
    clamp_min_prob_corridor,
    load_threshold_adaptation_config,
)
from wirtschaft_analyzer.retrospective import MonthlyRetrospectiveReport
from wirtschaft_analyzer.strategy_signals import StrategyConfig, load_strategy_config


class System1RuleSpec(BaseModel):
    """
    EN: Versioned executable rule and parameter specification synthesized by System 2 for System 1.
    DE: Versionierte ausführbare Regel- und Parameterspezifikation, synthetisiert von System 2 für System 1.
    """

    rule_id: str = "sys1_adaptive_sentiment_policy"
    version: str = "1.0.0"
    synthesized_at: str
    source_period_start: str
    source_period_end: str
    min_calibrated_probability: float = 0.62
    min_buy_delta_pct: float = 0.50
    max_sell_delta_pct: float = -0.50
    min_matched_headlines: int = 3
    sentiment_shift_threshold: float = 0.25
    block_fallback_signals: bool = False
    up_direction_shrinkage_factor: float = 1.0
    down_direction_shrinkage_factor: float = 1.0
    calibration_min_samples: int = 3
    calibration_learning_rate: float = 0.35
    hold_on_low_headline_count: bool = True
    tuned_by_llm: bool = False
    advisor_model: Optional[str] = None
    skill_source_code: str = ""
    rationale: List[str] = Field(default_factory=list)


class RuleSynthesisResult(BaseModel):
    rule_spec: System1RuleSpec
    updated_config: Dict[str, Any]
    artifact_path: Optional[str] = None


def _clamp(value: float, low: float, high: float) -> float:
    if not math.isfinite(value):
        return low
    return max(low, min(high, value))


def extract_min_prob_from_skill_code(source_code: str) -> Optional[float]:
    """
    EN: Extracts `min_prob = <float>` from an existing System 1 skill source string if present.
    DE: Liest `min_prob = <float>` aus dem Quellcode eines bestehenden System-1-Skills aus.
    """
    if not source_code:
        return None
    match = re.search(r"^\s*min_prob\s*=\s*([0-9]+(?:\.[0-9]+)?)", source_code, flags=re.MULTILINE)
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def _obs_to_dict(obs: Any) -> Dict[str, Any]:
    if hasattr(obs, "model_dump"):
        return obs.model_dump()
    if isinstance(obs, dict):
        return dict(obs)
    return {
        "record_id": getattr(obs, "record_id", ""),
        "subject_id": getattr(obs, "subject_id", ""),
        "predicted_direction": getattr(obs, "predicted_direction", "FLAT"),
        "actual_direction": getattr(obs, "actual_direction", "FLAT"),
        "action_signal": getattr(obs, "action_signal", "HOLD"),
        "predicted_delta_pct": getattr(obs, "predicted_delta_pct", 0.0),
        "actual_delta_pct": getattr(obs, "actual_delta_pct", 0.0),
        "calibrated_probability": getattr(obs, "calibrated_probability", 0.0),
        "matched_headlines_count": getattr(obs, "matched_headlines_count", 0),
        "used_fallback": getattr(obs, "used_fallback", False),
        "observed_at": getattr(obs, "observed_at", None),
        "decided_at": getattr(obs, "decided_at", None),
        "verified_at": getattr(obs, "verified_at", None),
    }


def _extract_obs_timestamp(row: Dict[str, Any]) -> Optional[datetime]:
    for key in ("verified_at", "observed_at", "decided_at", "timestamp"):
        val = row.get(key)
        if isinstance(val, datetime):
            return val.astimezone(timezone.utc) if val.tzinfo else val.replace(tzinfo=timezone.utc)
        if isinstance(val, str) and val.strip():
            try:
                parsed = datetime.fromisoformat(val.strip())
                return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
            except ValueError:
                continue
    return None


def select_recent_mismatches(
    observations: Sequence[Any],
    *,
    max_recent: int = 12,
    recent_days: int = 4,
) -> List[Dict[str, Any]]:
    """
    EN: Selects only the most recent mismatch observations (by timestamp window and tail cap)
        so stale historical misses do not cause cumulative threshold ratchet drift.
    DE: Wählt nur die aktuellsten Abweichungen (nach Zeitfenster und Maximalanzahl),
        damit veraltete historische Fehlschläge keinen Ratchet-Drift verursachen.
    """
    rows = [_obs_to_dict(o) for o in observations]
    if not rows:
        return []

    dated_pairs = [(r, _extract_obs_timestamp(r)) for r in rows]
    valid_ts = [ts for _, ts in dated_pairs if ts is not None]
    if valid_ts:
        latest_ts = max(valid_ts)
        cutoff = latest_ts - timedelta(days=max(1, int(recent_days)))
        rows = [r for r, ts in dated_pairs if ts is None or ts >= cutoff]

    return rows[-max(1, int(max_recent)) :]


class System2RuleSynthesizer:
    """
    EN: Synthesizes updated System 1 parameters and executable `run_system1(ctx)` skill code
        using config-defined `threshold_adaptation` corridor and window settings.
    DE: Synthetisiert aktualisierte System-1-Parameter und ausführbaren `run_system1(ctx)`-Skill-Code
        auf Basis der konfigurierten `threshold_adaptation`-Parameter.
    """

    def __init__(
        self,
        base_config: Optional[StrategyConfig] = None,
        artifacts_dir: Optional[Path | str] = None,
        threshold_advisor: Optional[LLMThresholdAdvisor] = None,
    ) -> None:
        self.base_config = base_config or load_strategy_config()
        self.artifacts_dir = Path(artifacts_dir) if artifacts_dir is not None else None
        if self.artifacts_dir is not None:
            self.artifacts_dir.mkdir(parents=True, exist_ok=True)

        raw = self.base_config.raw if isinstance(self.base_config.raw, dict) else {}
        fc_cfg = raw.get("forecasting") if isinstance(raw.get("forecasting"), dict) else {}
        model_name = str(fc_cfg.get("semantic_model") or "deepseek-reasoner")
        self.enable_llm_tuning = bool(fc_cfg.get("enable_llm_threshold_tuning", True))
        self.adaptation = load_threshold_adaptation_config(raw_config=raw)
        self.threshold_advisor = threshold_advisor or LLMThresholdAdvisor(
            model_name=model_name,
            adaptation_config=self.adaptation,
        )

    @staticmethod
    def render_system1_skill_code(
        *,
        min_calibrated_probability: float,
        min_matched_headlines: int = 3,
        sentiment_shift_threshold: float = 0.25,
        block_fallback_signals: bool = False,
        corridor_low: float = 0.62,
        corridor_high: float = 0.68,
    ) -> str:
        """
        EN: Generates AST-safe executable Python source code for System 1 embedding `min_prob` gating.
        DE: Erzeugt AST-sicheren Python-Quellcode für System 1 inklusive `min_prob`-Wahrscheinlichkeitsschwelle.
        """
        min_prob_val = clamp_min_prob_corridor(float(min_calibrated_probability), corridor_low, corridor_high)
        min_hl_val = max(0, int(min_matched_headlines))
        shift_val = round(_clamp(float(sentiment_shift_threshold), 0.05, 2.0), 4)
        block_fb_literal = "True" if bool(block_fallback_signals) else "False"

        return "\n".join(
            [
                "def run_system1(ctx):",
                f"    min_prob = {min_prob_val:.4f}",
                f"    min_hl = {min_hl_val}",
                f"    shift_thr = {shift_val:.4f}",
                f"    block_fallback = {block_fb_literal}",
                "    sig = str(ctx.get('default_signal') or 'HOLD').upper()",
                "    prob = float(ctx.get('calibrated_probability') or 0.0)",
                "    if sig in ('BUY', 'SELL') and prob < min_prob:",
                "        return {'signal': 'HOLD', 'reason': 'system1_skill_overconfidence_prob_guard'}",
                "    hl = int(ctx.get('matched_headlines_count') or 0)",
                "    if hl < min_hl:",
                "        return {'signal': 'HOLD', 'reason': 'system1_skill_low_headlines'}",
                "    if block_fallback and bool(ctx.get('used_fallback')):",
                "        return {'signal': 'HOLD', 'reason': 'system1_skill_fallback_blocked'}",
                "    prev_s = ctx.get('prev_sentiment_score')",
                "    curr_s = ctx.get('curr_sentiment_score')",
                "    if prev_s is not None and curr_s is not None:",
                "        shift = float(curr_s) - float(prev_s)",
                "        if sig == 'BUY' and shift <= -shift_thr:",
                "            return {'signal': 'HOLD', 'reason': 'system1_skill_bearish_sentiment_reversal'}",
                "        if sig == 'SELL' and shift >= shift_thr:",
                "            return {'signal': 'HOLD', 'reason': 'system1_skill_bullish_sentiment_reversal'}",
                "    return {'signal': sig, 'reason': 'system1_skill_confirmed'}",
                "",
            ]
        )

    @staticmethod
    def detect_overconfidence_mismatches(
        observations: Sequence[Any],
        *,
        current_min_prob: float = 0.60,
    ) -> List[Dict[str, Any]]:
        flagged: List[Dict[str, Any]] = []
        floor_prob = max(0.55, float(current_min_prob) - 0.02)
        for obs in observations:
            row = _obs_to_dict(obs)
            pred_dir = str(row.get("predicted_direction") or "FLAT").upper()
            act_dir = str(row.get("actual_direction") or "FLAT").upper()
            action_sig = str(row.get("action_signal") or "HOLD").upper()
            cal_prob = float(row.get("calibrated_probability") or 0.0)

            if pred_dir not in {"UP", "DOWN"} or pred_dir == act_dir:
                continue

            if (action_sig in {"BUY", "SELL"} and cal_prob >= float(current_min_prob)) or cal_prob >= floor_prob:
                flagged.append(row)
        return flagged

    def synthesize_skill_from_mismatches(
        self,
        observations: Sequence[Any],
        *,
        current_min_prob: Optional[float] = None,
        current_min_headlines: Optional[int] = None,
        current_shift_threshold: float = 0.25,
        block_fallback_signals: bool = False,
        rule_id: str = "sys1_market_signal_skill",
        rule_version: str = "1.2.0",
        recent_actionable_signals: Optional[int] = None,
        max_recent_observations: Optional[int] = None,
        recent_window_days: Optional[int] = None,
    ) -> Optional[System1RuleSpec]:
        """
        EN: Adapts `min_calibrated_probability` inside configured corridor using recent mismatch slices,
            preserving low-headline-coverage guards when misses had insufficient headlines.
        DE: Passt `min_calibrated_probability` im konfigurierten Korridor an und erhält den Schutz gegen
            zu geringe Schlagzeilenabdeckung bei Fehlschlägen mit wenigen Nachrichten.
        """
        raw_cfg = self.base_config.raw if isinstance(self.base_config.raw, dict) else {}
        policy = raw_cfg.get("signal_policy") if isinstance(raw_cfg.get("signal_policy"), dict) else {}
        adapt = load_threshold_adaptation_config(raw_config=raw_cfg) if raw_cfg else self.adaptation
        self.adaptation = adapt
        self.threshold_advisor.adaptation = adapt

        base_prob = float(
            current_min_prob if current_min_prob is not None else policy.get("min_calibrated_probability", 0.60)
        )
        base_hl = int(
            current_min_headlines if current_min_headlines is not None else policy.get("min_matched_headlines", 3)
        )
        min_buy_delta = float(policy.get("min_buy_delta_pct", 0.50))
        max_sell_delta = float(policy.get("max_sell_delta_pct", -0.50))

        recent_rows = select_recent_mismatches(
            observations,
            max_recent=max_recent_observations if max_recent_observations is not None else adapt.max_recent_observations,
            recent_days=recent_window_days if recent_window_days is not None else adapt.recent_window_days,
        )
        inferred_actionable = recent_actionable_signals
        if inferred_actionable is None and len(recent_rows) >= 3:
            inferred_actionable = sum(
                1 for r in recent_rows if str(r.get("action_signal") or "HOLD").upper() in {"BUY", "SELL"}
            )

        overconf_rows = self.detect_overconfidence_mismatches(recent_rows, current_min_prob=base_prob)
        can_relax = inferred_actionable == 0 and base_prob > adapt.min_prob_corridor_low
        if not overconf_rows and not can_relax:
            return None

        if self.enable_llm_tuning:
            advice = self.threshold_advisor.recommend_min_probability(
                current_min_prob=base_prob,
                overconf_rows=overconf_rows,
                total_observations=len(recent_rows),
                recent_actionable_signals=inferred_actionable,
            )
        else:
            advice = self.threshold_advisor._deterministic_adjustment(
                current_min_prob=base_prob,
                overconf_rows=overconf_rows,
                total_observations=len(recent_rows),
                recent_actionable_signals=inferred_actionable,
            )

        adapted_min_prob = clamp_min_prob_corridor(
            advice.min_calibrated_probability,
            adapt.min_prob_corridor_low,
            adapt.min_prob_corridor_high,
        )
        low_hl_floor = adapt.min_headlines_on_low_coverage_miss
        has_low_hl_miss = any(int(r.get("matched_headlines_count") or 0) < low_hl_floor for r in overconf_rows)
        effective_min_hl = max(base_hl, low_hl_floor) if has_low_hl_miss else base_hl

        if (
            abs(adapted_min_prob - base_prob) < 1e-4
            and adapt.min_prob_corridor_low <= base_prob <= adapt.min_prob_corridor_high
            and effective_min_hl == base_hl
        ):
            return None

        skill_code = self.render_system1_skill_code(
            min_calibrated_probability=adapted_min_prob,
            min_matched_headlines=effective_min_hl,
            sentiment_shift_threshold=current_shift_threshold,
            block_fallback_signals=block_fallback_signals,
            corridor_low=adapt.min_prob_corridor_low,
            corridor_high=adapt.min_prob_corridor_high,
        )

        now_iso = datetime.now(timezone.utc).isoformat()
        today_iso = now_iso[:10]
        return System1RuleSpec(
            rule_id=rule_id,
            version=rule_version,
            synthesized_at=now_iso,
            source_period_start=today_iso,
            source_period_end=today_iso,
            min_calibrated_probability=adapted_min_prob,
            min_buy_delta_pct=round(min_buy_delta, 4),
            max_sell_delta_pct=round(max_sell_delta, 4),
            min_matched_headlines=effective_min_hl,
            sentiment_shift_threshold=round(float(current_shift_threshold), 4),
            block_fallback_signals=bool(block_fallback_signals),
            tuned_by_llm=advice.used_llm,
            advisor_model=advice.model_name,
            skill_source_code=skill_code,
            rationale=[advice.rationale],
        )

    def synthesize_from_report(
        self,
        report: MonthlyRetrospectiveReport,
        *,
        rule_id: str = "sys1_adaptive_sentiment_policy",
        rule_version: str = "1.1.0",
        write_artifact: bool = True,
    ) -> RuleSynthesisResult:
        cfg = copy.deepcopy(self.base_config.raw) if isinstance(self.base_config.raw, dict) else {}
        adapt = load_threshold_adaptation_config(raw_config=cfg)
        low, high = adapt.min_prob_corridor_low, adapt.min_prob_corridor_high

        forecasting = cfg.setdefault("forecasting", {})
        calibration = cfg.setdefault("calibration", {})
        signal_policy = cfg.setdefault("signal_policy", {})
        retro_cfg = cfg.setdefault("retrospective", {})

        min_prob = float(signal_policy.get("min_calibrated_probability", low))
        min_buy_delta = float(signal_policy.get("min_buy_delta_pct", 0.50))
        max_sell_delta = float(signal_policy.get("max_sell_delta_pct", -0.50))
        min_headlines = int(
            signal_policy.get("min_matched_headlines", forecasting.get("min_matched_headlines_for_directional", 3))
        )
        up_shrink = float(calibration.get("up_direction_shrinkage_factor", 1.0))
        down_shrink = float(calibration.get("down_direction_shrinkage_factor", 1.0))
        cal_min_samples = int(calibration.get("min_samples", 3))
        cal_lr = float(calibration.get("learning_rate", 0.35))
        hold_low_hl = bool(signal_policy.get("hold_on_low_headline_count", True))

        rationale: List[str] = []
        min_verified = int(retro_cfg.get("min_verified_for_tuning", 10))
        target_acc = float(retro_cfg.get("target_direction_accuracy", 0.60))
        max_gap = float(retro_cfg.get("max_up_down_accuracy_gap", 0.10))
        max_brier_lift = float(retro_cfg.get("max_brier_degradation_lift", 0.01))

        if report.verified_decisions < min_verified:
            min_prob = clamp_min_prob_corridor(min_prob, low, high)
            rationale.append(
                f"EN: Verified decisions ({report.verified_decisions}) < {min_verified}; keeping baseline thresholds."
            )
        else:
            if report.overall_direction_accuracy is not None:
                if report.overall_direction_accuracy < 0.52:
                    min_prob = clamp_min_prob_corridor(min_prob + adapt.tighten_step * 2.0, low, high)
                    min_buy_delta = _clamp(min_buy_delta + 0.25, 0.10, 5.0)
                    max_sell_delta = _clamp(max_sell_delta - 0.25, -5.0, -0.10)
                    rationale.append(f"EN: Direction accuracy < 52%; tightened min_prob={min_prob:.2f}.")
                elif report.overall_direction_accuracy >= target_acc + 0.08 and (
                    report.overall_mean_brier_score is None or report.overall_mean_brier_score <= 0.22
                ):
                    min_prob = clamp_min_prob_corridor(min_prob - adapt.relax_step, low, high)
                    rationale.append(f"EN: Strong accuracy; relaxed min_prob={min_prob:.2f}.")

            up_slice = next((s for s in report.by_direction if s.slice_key == "UP"), None)
            down_slice = next((s for s in report.by_direction if s.slice_key == "DOWN"), None)
            if (
                up_slice
                and down_slice
                and up_slice.direction_accuracy is not None
                and down_slice.direction_accuracy is not None
                and (down_slice.direction_accuracy - up_slice.direction_accuracy) > max_gap
            ):
                up_shrink = _clamp(up_shrink - 0.10, 0.50, 1.0)
                min_buy_delta = _clamp(min_buy_delta + 0.15, 0.10, 5.0)
                rationale.append("EN: DOWN accuracy exceeds UP; applied UP shrinkage.")

            buy_slice = next((s for s in report.by_action_signal if s.slice_key == "BUY"), None)
            if buy_slice and buy_slice.mean_signal_return_pct is not None and buy_slice.mean_signal_return_pct < 0.0:
                min_buy_delta = _clamp(min_buy_delta + 0.20, 0.10, 5.0)
                rationale.append(f"EN: BUY mean return negative; raised min_buy_delta_pct={min_buy_delta:.2f}%.")

            sell_slice = next((s for s in report.by_action_signal if s.slice_key == "SELL"), None)
            if sell_slice and sell_slice.mean_signal_return_pct is not None and sell_slice.mean_signal_return_pct < 0.0:
                max_sell_delta = _clamp(max_sell_delta - 0.20, -5.0, -0.10)
                rationale.append(f"EN: SELL mean return negative; tightened max_sell_delta_pct={max_sell_delta:.2f}%.")

            if report.calibration_brier_lift is not None and report.calibration_brier_lift > max_brier_lift:
                cal_lr = _clamp(cal_lr * 0.80, 0.05, 0.80)
                cal_min_samples = min(20, cal_min_samples + 2)
                min_prob = clamp_min_prob_corridor(min_prob + adapt.tighten_step, low, high)
                rationale.append(f"EN: Calibration Brier degraded; damped learning_rate={cal_lr:.3f}, min_prob={min_prob:.2f}.")

        if not rationale:
            rationale.append("EN: No adverse drift detected; preserving current System 1 parameters.")

        min_prob = clamp_min_prob_corridor(min_prob, low, high)
        skill_code = self.render_system1_skill_code(
            min_calibrated_probability=min_prob,
            min_matched_headlines=min_headlines,
            sentiment_shift_threshold=0.25,
            block_fallback_signals=False,
            corridor_low=low,
            corridor_high=high,
        )

        now_iso = datetime.now(timezone.utc).isoformat()
        spec = System1RuleSpec(
            rule_id=rule_id,
            version=rule_version,
            synthesized_at=now_iso,
            source_period_start=report.period_start,
            source_period_end=report.period_end,
            min_calibrated_probability=min_prob,
            min_buy_delta_pct=round(min_buy_delta, 4),
            max_sell_delta_pct=round(max_sell_delta, 4),
            min_matched_headlines=min_headlines,
            up_direction_shrinkage_factor=round(up_shrink, 4),
            down_direction_shrinkage_factor=round(down_shrink, 4),
            calibration_min_samples=cal_min_samples,
            calibration_learning_rate=round(cal_lr, 4),
            hold_on_low_headline_count=hold_low_hl,
            skill_source_code=skill_code,
            rationale=rationale,
        )

        forecasting["min_matched_headlines_for_directional"] = spec.min_matched_headlines
        calibration["min_samples"] = spec.calibration_min_samples
        calibration["learning_rate"] = spec.calibration_learning_rate
        calibration["up_direction_shrinkage_factor"] = spec.up_direction_shrinkage_factor
        calibration["down_direction_shrinkage_factor"] = spec.down_direction_shrinkage_factor
        signal_policy["min_calibrated_probability"] = spec.min_calibrated_probability
        signal_policy["min_buy_delta_pct"] = spec.min_buy_delta_pct
        signal_policy["max_sell_delta_pct"] = spec.max_sell_delta_pct
        signal_policy["min_matched_headlines"] = spec.min_matched_headlines
        signal_policy["hold_on_low_headline_count"] = spec.hold_on_low_headline_count
        cfg["active_system1_rule"] = spec.model_dump()

        artifact_path: Optional[str] = None
        if write_artifact and self.artifacts_dir is not None:
            stamp = datetime.now(timezone.utc).strftime("%Y_%m_%d")
            out_file = self.artifacts_dir / f"sys1_rule_{rule_id}_v{rule_version}_{stamp}.json"
            out_file.write_text(
                json.dumps({"rule_spec": spec.model_dump(), "updated_config": cfg}, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            artifact_path = str(out_file)

        return RuleSynthesisResult(rule_spec=spec, updated_config=cfg, artifact_path=artifact_path)


RuleSynthesizer = System2RuleSynthesizer
