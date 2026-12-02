# File: src/wirtschaft_analyzer/rule_synthesizer.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: System 2 rule and System 1 skill code synthesizer adapting thresholds and min_prob on overconfidence mismatches.
# DE: System-2-Regel- und System-1-Skill-Synthesizer mit Anpassung von min_prob bei Überkonfidenz-Abweichungen.

from __future__ import annotations

import copy
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from pydantic import BaseModel, Field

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
    min_calibrated_probability: float = 0.60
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


class System2RuleSynthesizer:
    """
    EN: Synthesizes updated System 1 parameters and executable `run_system1(ctx)` skill code
        from monthly retrospective reports and overconfidence mismatch observations.
    DE: Synthetisiert aktualisierte System-1-Parameter und ausführbaren `run_system1(ctx)`-Skill-Code
        aus Monatsretrospektiven und Überkonfidenz-Abweichungen.
    """

    def __init__(
        self,
        base_config: Optional[StrategyConfig] = None,
        artifacts_dir: Optional[Path | str] = None,
    ) -> None:
        self.base_config = base_config or load_strategy_config()
        self.artifacts_dir = Path(artifacts_dir) if artifacts_dir is not None else None
        if self.artifacts_dir is not None:
            self.artifacts_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def render_system1_skill_code(
        *,
        min_calibrated_probability: float,
        min_matched_headlines: int = 3,
        sentiment_shift_threshold: float = 0.25,
        block_fallback_signals: bool = False,
    ) -> str:
        """
        EN: Generates AST-safe executable Python source code for System 1 embedding `min_prob` gating.
        DE: Erzeugt AST-sicheren Python-Quellcode für System 1 inklusive `min_prob`-Wahrscheinlichkeitsschwelle.
        """
        min_prob_val = round(_clamp(float(min_calibrated_probability), 0.50, 0.90), 4)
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
        """
        EN: Filters mismatch observations where directional forecasts failed despite high calibrated probability.
        DE: Filtert Abweichungen heraus, bei denen Richtungsprognosen trotz hoher kalibrierter Wahrscheinlichkeit fehlgingen.
        """
        flagged: List[Dict[str, Any]] = []
        floor_prob = max(0.55, float(current_min_prob) - 0.02)
        for obs in observations:
            if hasattr(obs, "model_dump"):
                row = obs.model_dump()
            elif isinstance(obs, dict):
                row = dict(obs)
            else:
                row = {
                    "subject_id": getattr(obs, "subject_id", ""),
                    "predicted_direction": getattr(obs, "predicted_direction", "FLAT"),
                    "actual_direction": getattr(obs, "actual_direction", "FLAT"),
                    "action_signal": getattr(obs, "action_signal", "HOLD"),
                    "calibrated_probability": getattr(obs, "calibrated_probability", 0.0),
                    "matched_headlines_count": getattr(obs, "matched_headlines_count", 0),
                    "used_fallback": getattr(obs, "used_fallback", False),
                }

            pred_dir = str(row.get("predicted_direction") or "FLAT").upper()
            act_dir = str(row.get("actual_direction") or "FLAT").upper()
            action_sig = str(row.get("action_signal") or "HOLD").upper()
            cal_prob = float(row.get("calibrated_probability") or 0.0)

            if pred_dir not in {"UP", "DOWN"} or pred_dir == act_dir:
                continue

            is_actionable_overconf = action_sig in {"BUY", "SELL"} and cal_prob >= float(current_min_prob)
            is_directional_overconf = cal_prob >= floor_prob
            if is_actionable_overconf or is_directional_overconf:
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
    ) -> Optional[System1RuleSpec]:
        """
        EN: Synthesizes an updated System1RuleSpec and executable `run_system1(ctx)` code when
            overconfident probability mismatches are detected; returns None if no overconfidence is found.
        DE: Synthetisiert eine aktualisierte System1RuleSpec samt ausführbarem `run_system1(ctx)`-Code bei
            Überkonfidenz-Abweichungen; gibt None zurück, falls keine Überkonfidenz vorliegt.
        """
        raw_cfg = self.base_config.raw if isinstance(self.base_config.raw, dict) else {}
        policy = raw_cfg.get("signal_policy") if isinstance(raw_cfg.get("signal_policy"), dict) else {}

        base_prob = float(
            current_min_prob
            if current_min_prob is not None
            else policy.get("min_calibrated_probability", 0.60)
        )
        base_hl = int(
            current_min_headlines
            if current_min_headlines is not None
            else policy.get("min_matched_headlines", 3)
        )
        min_buy_delta = float(policy.get("min_buy_delta_pct", 0.50))
        max_sell_delta = float(policy.get("max_sell_delta_pct", -0.50))

        overconf_rows = self.detect_overconfidence_mismatches(observations, current_min_prob=base_prob)
        if not overconf_rows:
            return None

        total_obs = max(1, len(observations))
        overconf_ratio = len(overconf_rows) / total_obs
        mean_overconf_prob = sum(float(r.get("calibrated_probability") or 0.0) for r in overconf_rows) / len(overconf_rows)

        step = 0.02
        if overconf_ratio >= 0.50 or len(overconf_rows) >= 5:
            step = 0.03
        if mean_overconf_prob >= base_prob + 0.05:
            step = 0.04

        raised_min_prob = round(_clamp(max(base_prob + step, mean_overconf_prob + 0.01), 0.55, 0.85), 4)
        skill_code = self.render_system1_skill_code(
            min_calibrated_probability=raised_min_prob,
            min_matched_headlines=base_hl,
            sentiment_shift_threshold=current_shift_threshold,
            block_fallback_signals=block_fallback_signals,
        )

        now_iso = datetime.now(timezone.utc).isoformat()
        today_iso = now_iso[:10]
        rationale = [
            (
                f"EN: Detected {len(overconf_rows)}/{total_obs} overconfidence mismatches "
                f"(mean calibrated_probability={mean_overconf_prob:.3f}); raised embedded skill "
                f"min_prob from {base_prob:.4f} to {raised_min_prob:.4f}. "
                f"DE: {len(overconf_rows)}/{total_obs} Überkonfidenz-Abweichungen erkannt "
                f"(mittlere Wahrscheinlichkeit={mean_overconf_prob:.3f}); Skill-Schwelle min_prob "
                f"von {base_prob:.4f} auf {raised_min_prob:.4f} erhöht."
            )
        ]

        return System1RuleSpec(
            rule_id=rule_id,
            version=rule_version,
            synthesized_at=now_iso,
            source_period_start=today_iso,
            source_period_end=today_iso,
            min_calibrated_probability=raised_min_prob,
            min_buy_delta_pct=round(min_buy_delta, 4),
            max_sell_delta_pct=round(max_sell_delta, 4),
            min_matched_headlines=base_hl,
            sentiment_shift_threshold=round(float(current_shift_threshold), 4),
            block_fallback_signals=bool(block_fallback_signals),
            skill_source_code=skill_code,
            rationale=rationale,
        )

    def synthesize_from_report(
        self,
        report: MonthlyRetrospectiveReport,
        *,
        rule_id: str = "sys1_adaptive_sentiment_policy",
        rule_version: str = "1.1.0",
        write_artifact: bool = True,
    ) -> RuleSynthesisResult:
        """
        EN: Builds a System1RuleSpec (including executable System 1 skill source code) and merged config
            dictionary from a MonthlyRetrospectiveReport.
        DE: Erstellt aus einem MonthlyRetrospectiveReport eine System1RuleSpec (samt ausführbarem Skill-Code)
            und ein aktualisiertes Config-Dict.
        """
        cfg = copy.deepcopy(self.base_config.raw) if isinstance(self.base_config.raw, dict) else {}
        forecasting = cfg.setdefault("forecasting", {})
        calibration = cfg.setdefault("calibration", {})
        signal_policy = cfg.setdefault("signal_policy", {})
        retro_cfg = cfg.setdefault("retrospective", {})

        min_prob = float(signal_policy.get("min_calibrated_probability", 0.60))
        min_buy_delta = float(signal_policy.get("min_buy_delta_pct", 0.50))
        max_sell_delta = float(signal_policy.get("max_sell_delta_pct", -0.50))
        min_headlines = int(
            signal_policy.get(
                "min_matched_headlines",
                forecasting.get("min_matched_headlines_for_directional", 3),
            )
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
            rationale.append(
                f"EN: Verified decisions ({report.verified_decisions}) < {min_verified}; keeping conservative baseline thresholds. "
                f"DE: Verifizierte Entscheidungen ({report.verified_decisions}) < {min_verified}; Basiswerte bleiben erhalten."
            )
        else:
            if report.overall_direction_accuracy is not None:
                if report.overall_direction_accuracy < 0.52:
                    min_prob = _clamp(min_prob + 0.05, 0.50, 0.85)
                    min_buy_delta = _clamp(min_buy_delta + 0.25, 0.10, 5.0)
                    max_sell_delta = _clamp(max_sell_delta - 0.25, -5.0, -0.10)
                    rationale.append(
                        f"EN: Direction accuracy ({report.overall_direction_accuracy:.2%}) < 52%; tightened min_prob={min_prob:.2f} and delta bands. "
                        f"DE: Trefferquote ({report.overall_direction_accuracy:.2%}) < 52 %; min_prob={min_prob:.2f} und Delta-Schwellen verschärft."
                    )
                elif report.overall_direction_accuracy >= target_acc + 0.08 and (
                    report.overall_mean_brier_score is None or report.overall_mean_brier_score <= 0.22
                ):
                    min_prob = _clamp(min_prob - 0.02, 0.52, 0.85)
                    rationale.append(
                        f"EN: Strong accuracy ({report.overall_direction_accuracy:.2%}) with controlled Brier; slightly lowered min_prob={min_prob:.2f}. "
                        f"DE: Starke Trefferquote ({report.overall_direction_accuracy:.2%}) bei gutem Brier; min_prob leicht auf {min_prob:.2f} gesenkt."
                    )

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
                rationale.append(
                    "EN: DOWN accuracy exceeds UP by more than threshold; applied UP shrinkage and raised min_buy_delta_pct. "
                    "DE: DOWN-Trefferquote liegt deutlich über UP; UP-Shrinkage erhöht und min_buy_delta_pct angehoben."
                )

            buy_slice = next((s for s in report.by_action_signal if s.slice_key == "BUY"), None)
            if buy_slice and buy_slice.mean_signal_return_pct is not None and buy_slice.mean_signal_return_pct < 0.0:
                min_buy_delta = _clamp(min_buy_delta + 0.20, 0.10, 5.0)
                rationale.append(
                    f"EN: BUY mean return ({buy_slice.mean_signal_return_pct:+.2f}%) negative; raised min_buy_delta_pct={min_buy_delta:.2f}%. "
                    f"DE: BUY-Durchschnittsrendite ({buy_slice.mean_signal_return_pct:+.2f}%) negativ; min_buy_delta_pct auf {min_buy_delta:.2f}% erhöht."
                )

            sell_slice = next((s for s in report.by_action_signal if s.slice_key == "SELL"), None)
            if sell_slice and sell_slice.mean_signal_return_pct is not None and sell_slice.mean_signal_return_pct < 0.0:
                max_sell_delta = _clamp(max_sell_delta - 0.20, -5.0, -0.10)
                rationale.append(
                    f"EN: SELL mean return ({sell_slice.mean_signal_return_pct:+.2f}%) negative; tightened max_sell_delta_pct={max_sell_delta:.2f}%. "
                    f"DE: SELL-Durchschnittsrendite ({sell_slice.mean_signal_return_pct:+.2f}%) negativ; max_sell_delta_pct auf {max_sell_delta:.2f}% verschärft."
                )

            if report.calibration_brier_lift is not None and report.calibration_brier_lift > max_brier_lift:
                cal_lr = _clamp(cal_lr * 0.80, 0.05, 0.80)
                cal_min_samples = min(20, cal_min_samples + 2)
                min_prob = _clamp(min_prob + 0.02, 0.50, 0.85)
                rationale.append(
                    f"EN: Calibration Brier lift ({report.calibration_brier_lift:+.4f}) degraded; damped learning_rate={cal_lr:.3f} and raised min_prob={min_prob:.2f}. "
                    f"DE: Kalibrierungs-Brier verschlechtert ({report.calibration_brier_lift:+.4f}); learning_rate auf {cal_lr:.3f} gedämpft und min_prob={min_prob:.2f} erhöht."
                )

            if report.top_root_causes.get("STALE_DATA", 0) > 0:
                min_headlines = max(min_headlines, 3)
                hold_low_hl = True
                rationale.append(
                    "EN: STALE_DATA observed in errors; keeping headline gating and conservative signal hold enabled. "
                    "DE: STALE_DATA bei Fehlern erkannt; Headline-Filter und konservative HOLD-Regel beibehalten."
                )

        if not rationale:
            rationale.append(
                "EN: No adverse drift detected; preserving current System 1 parameters. "
                "DE: Keine ungünstige Drift erkannt; aktuelle System-1-Parameter beibehalten."
            )

        skill_code = self.render_system1_skill_code(
            min_calibrated_probability=min_prob,
            min_matched_headlines=min_headlines,
            sentiment_shift_threshold=0.25,
            block_fallback_signals=False,
        )

        now_iso = datetime.now(timezone.utc).isoformat()
        spec = System1RuleSpec(
            rule_id=rule_id,
            version=rule_version,
            synthesized_at=now_iso,
            source_period_start=report.period_start,
            source_period_end=report.period_end,
            min_calibrated_probability=round(min_prob, 4),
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
                json.dumps(
                    {
                        "rule_spec": spec.model_dump(),
                        "updated_config": cfg,
                    },
                    indent=2,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            artifact_path = str(out_file)

        return RuleSynthesisResult(
            rule_spec=spec,
            updated_config=cfg,
            artifact_path=artifact_path,
        )


RuleSynthesizer = System2RuleSynthesizer
