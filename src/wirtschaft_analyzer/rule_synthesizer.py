# File: src/wirtschaft_analyzer/rule_synthesizer.py
# Version: 0.3.2 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: System 2 rule and parameter synthesizer deriving System 1 specifications from MonthlyRetrospectiveReport.
# DE: System-2-Regel- und Parametersynthesizer zur Ableitung von System-1-Spezifikationen aus MonthlyRetrospectiveReport.

from __future__ import annotations

import copy
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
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
    up_direction_shrinkage_factor: float = 1.0
    down_direction_shrinkage_factor: float = 1.0
    calibration_min_samples: int = 3
    calibration_learning_rate: float = 0.35
    hold_on_low_headline_count: bool = True
    rationale: List[str] = Field(default_factory=list)


class RuleSynthesisResult(BaseModel):
    rule_spec: System1RuleSpec
    updated_config: Dict[str, Any]
    artifact_path: Optional[str] = None


def _clamp(value: float, low: float, high: float) -> float:
    if not math.isfinite(value):
        return low
    return max(low, min(high, value))


class System2RuleSynthesizer:
    """
    EN: Synthesizes updated System 1 parameters and rule specifications from monthly retrospective metrics.
    DE: Synthetisiert aktualisierte System-1-Parameter und Regelspezifikationen aus monatlichen Retrospektivwerten.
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

    def synthesize_from_report(
        self,
        report: MonthlyRetrospectiveReport,
        *,
        rule_id: str = "sys1_adaptive_sentiment_policy",
        rule_version: str = "1.1.0",
        write_artifact: bool = True,
    ) -> RuleSynthesisResult:
        """
        EN: Builds a System1RuleSpec and merged config dictionary from a MonthlyRetrospectiveReport.
        DE: Erstellt aus einem MonthlyRetrospectiveReport eine System1RuleSpec und ein aktualisiertes Config-Dict.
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
                rationale.append(
                    f"EN: Calibration Brier lift ({report.calibration_brier_lift:+.4f}) degraded; damped learning_rate={cal_lr:.3f}. "
                    f"DE: Kalibrierungs-Brier verschlechtert ({report.calibration_brier_lift:+.4f}); learning_rate auf {cal_lr:.3f} gedämpft."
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
