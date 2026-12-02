# File: src/wirtschaft_analyzer/llm_threshold_advisor.py
# Version: 0.3.10 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Config-driven bidirectional DeepSeek LLM threshold advisor adapting min_prob inside configured corridor.
# DE: Konfigurationsgesteuerter bidirektionaler DeepSeek-LLM-Advisor für die Anpassung von min_prob im Korridor.

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional, Sequence
import httpx

DEFAULT_DEEPSEEK_BASE_URL = "https://api.deepseek.com/v1"
DEFAULT_ADVISOR_MODEL = "deepseek-reasoner"
FALLBACK_ADVISOR_MODEL = "deepseek-chat"


@dataclass(frozen=True)
class ThresholdAdaptationConfig:
    """
    EN: Declarative threshold adaptation parameters loaded from `threshold_adaptation` in strategy JSON.
    DE: Deklarative Schwellenwert-Anpassungsparameter geladen aus `threshold_adaptation` der Strategie-JSON.
    """

    min_prob_corridor_low: float = 0.62
    min_prob_corridor_high: float = 0.68
    tighten_step: float = 0.02
    relax_step: float = 0.02
    max_recent_observations: int = 12
    recent_window_days: int = 4
    min_headlines_on_low_coverage_miss: int = 3


@dataclass
class ThresholdAdvice:
    """
    EN: Structured bidirectional threshold recommendation within configured corridor bounds.
    DE: Strukturierte bidirektionale Schwellenwertempfehlung innerhalb des konfigurierten Korridors.
    """

    min_calibrated_probability: float
    rationale: str
    used_llm: bool
    model_name: str
    adjustment_direction: str = "hold"  # tighten | relax | hold


def load_threshold_adaptation_config(
    *,
    config_path: str | Path = "config/strategy_and_retrospective.json",
    raw_config: Optional[Dict[str, Any]] = None,
) -> ThresholdAdaptationConfig:
    """
    EN: Reads `threshold_adaptation` settings from strategy config dict or JSON file.
    DE: Liest `threshold_adaptation`-Einstellungen aus dem Strategie-Dict oder der JSON-Datei.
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
        source_raw.get("threshold_adaptation")
        if isinstance(source_raw, dict) and isinstance(source_raw.get("threshold_adaptation"), dict)
        else {}
    )
    low = float(sec.get("min_prob_corridor_low", 0.62))
    high = float(sec.get("min_prob_corridor_high", 0.68))
    if high < low:
        low, high = high, low

    return ThresholdAdaptationConfig(
        min_prob_corridor_low=round(low, 4),
        min_prob_corridor_high=round(high, 4),
        tighten_step=max(0.005, float(sec.get("tighten_step", 0.02))),
        relax_step=max(0.005, float(sec.get("relax_step", 0.02))),
        max_recent_observations=max(1, int(sec.get("max_recent_observations", 12))),
        recent_window_days=max(1, int(sec.get("recent_window_days", 4))),
        min_headlines_on_low_coverage_miss=max(1, int(sec.get("min_headlines_on_low_coverage_miss", 3))),
    )


def clamp_min_prob_corridor(val: float, low: float = 0.62, high: float = 0.68) -> float:
    """
    EN: Clamps min_calibrated_probability into the configured `[low, high]` working corridor.
    DE: Begrenzt min_calibrated_probability auf den konfigurierten Arbeitskorridor `[low, high]`.
    """
    if not math.isfinite(val):
        return round(float(low), 4)
    return round(max(float(low), min(float(high), float(val))), 4)


def _extract_json_object(raw_text: str) -> Optional[Dict[str, Any]]:
    text = raw_text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        parsed = json.loads(text[start : end + 1])
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


class LLMThresholdAdvisor:
    """
    EN: Calls DeepSeek (deepseek-reasoner with fallback to deepseek-chat) to calibrate
        `min_calibrated_probability` inside the configured `ThresholdAdaptationConfig` corridor.
    DE: Ruft DeepSeek (deepseek-reasoner mit Fallback auf deepseek-chat) auf, um
        `min_calibrated_probability` innerhalb des konfigurierten Korridors anzupassen.
    """

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_ADVISOR_MODEL,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout_seconds: float = 20.0,
        adaptation_config: Optional[ThresholdAdaptationConfig] = None,
        config_path: str | Path = "config/strategy_and_retrospective.json",
    ) -> None:
        self.model_name = model_name or DEFAULT_ADVISOR_MODEL
        self.api_key = api_key if api_key is not None else os.getenv("DEEPSEEK_API_KEY", "").strip()
        self.base_url = (base_url or os.getenv("DEEPSEEK_BASE_URL") or DEFAULT_DEEPSEEK_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.adaptation = adaptation_config or load_threshold_adaptation_config(config_path=config_path)

    def _deterministic_adjustment(
        self,
        *,
        current_min_prob: float,
        overconf_rows: Sequence[Dict[str, Any]],
        total_observations: int,
        recent_actionable_signals: Optional[int] = None,
    ) -> ThresholdAdvice:
        low = self.adaptation.min_prob_corridor_low
        high = self.adaptation.min_prob_corridor_high
        base_in_corridor = clamp_min_prob_corridor(current_min_prob, low, high)
        n_total = max(1, int(total_observations))
        n_over = len(overconf_rows)

        if recent_actionable_signals is not None and int(recent_actionable_signals) == 0 and n_over <= 1:
            relaxed = clamp_min_prob_corridor(base_in_corridor - self.adaptation.relax_step, low, high)
            direction = "relax" if relaxed < current_min_prob else "hold"
            return ThresholdAdvice(
                min_calibrated_probability=relaxed,
                rationale=(
                    f"EN: Trade drought detected (0 actionable BUY/SELL signals); relaxed min_prob "
                    f"from {current_min_prob:.4f} to {relaxed:.4f} within [{low:.2f}, {high:.2f}]. "
                    f"DE: Handelsflaute erkannt (0 BUY/SELL-Signale); min_prob auf {relaxed:.4f} gesenkt."
                ),
                used_llm=False,
                model_name=self.model_name,
                adjustment_direction=direction,
            )

        if n_over == 0:
            return ThresholdAdvice(
                min_calibrated_probability=base_in_corridor,
                rationale=(
                    f"EN: No recent overconfidence mismatches; holding min_prob at {base_in_corridor:.4f}. "
                    f"DE: Keine aktuellen Überkonfidenz-Abweichungen; min_prob bleibt bei {base_in_corridor:.4f}."
                ),
                used_llm=False,
                model_name=self.model_name,
                adjustment_direction="hold",
            )

        ratio = n_over / n_total
        mean_prob = sum(float(r.get("calibrated_probability") or 0.0) for r in overconf_rows) / n_over
        step = self.adaptation.tighten_step
        if ratio >= 0.50 or n_over >= 4:
            step = round(self.adaptation.tighten_step * 1.5, 4)
        if mean_prob >= base_in_corridor + 0.04 and n_over >= 5:
            step = round(self.adaptation.tighten_step * 2.0, 4)

        target = max(base_in_corridor + step, min(high, mean_prob + 0.01))
        new_prob = clamp_min_prob_corridor(target, low, high)
        direction = "tighten" if new_prob > current_min_prob else ("relax" if new_prob < current_min_prob else "hold")
        return ThresholdAdvice(
            min_calibrated_probability=new_prob,
            rationale=(
                f"EN: Deterministic advisor calibrated min_prob from {current_min_prob:.4f} to {new_prob:.4f} "
                f"within [{low:.2f}, {high:.2f}] ({n_over}/{n_total} recent misses). "
                f"DE: Deterministischer Advisor passte min_prob von {current_min_prob:.4f} auf {new_prob:.4f} an."
            ),
            used_llm=False,
            model_name=self.model_name,
            adjustment_direction=direction,
        )

    def recommend_min_probability(
        self,
        *,
        current_min_prob: float,
        overconf_rows: Sequence[Dict[str, Any]],
        total_observations: int,
        recent_actionable_signals: Optional[int] = None,
    ) -> ThresholdAdvice:
        """
        EN: Queries DeepSeek LLM to adapt `min_calibrated_probability` bidirectionally inside configured corridor;
            can raise on recent overconfidence or lower when actionable trades dry up.
        DE: Fragt DeepSeek LLM zur bidirektionalen Anpassung von `min_calibrated_probability` im Korridor;
            kann bei Überkonfidenz erhöhen oder bei Handelsflaute absenken.
        """
        low = self.adaptation.min_prob_corridor_low
        high = self.adaptation.min_prob_corridor_high
        trade_starved = recent_actionable_signals is not None and int(recent_actionable_signals) == 0
        if not overconf_rows and not trade_starved:
            held = clamp_min_prob_corridor(current_min_prob, low, high)
            return ThresholdAdvice(
                min_calibrated_probability=held,
                rationale=f"No recent overconfidence or trade drought; holding min_prob={held:.4f}.",
                used_llm=False,
                model_name=self.model_name,
                adjustment_direction="hold",
            )

        if not self.api_key:
            return self._deterministic_adjustment(
                current_min_prob=current_min_prob,
                overconf_rows=overconf_rows,
                total_observations=total_observations,
                recent_actionable_signals=recent_actionable_signals,
            )

        compact_cases = [
            {
                "ticker": r.get("subject_id"),
                "signal": r.get("action_signal"),
                "pred_dir": r.get("predicted_direction"),
                "actual_dir": r.get("actual_direction"),
                "calibrated_probability": round(float(r.get("calibrated_probability") or 0.0), 4),
                "pred_delta_pct": round(float(r.get("predicted_delta_pct") or 0.0), 3),
                "actual_delta_pct": round(float(r.get("actual_delta_pct") or 0.0), 3),
                "headlines": int(r.get("matched_headlines_count") or 0),
            }
            for r in list(overconf_rows)[: self.adaptation.max_recent_observations]
        ]

        system_prompt = (
            "You are a quantitative risk calibration module for a neuro-symbolic stock signal pipeline. "
            f"Calibrate `min_calibrated_probability` strictly inside the configured corridor [{low:.2f}, {high:.2f}]. "
            f"Rules: (1) If recent overconfident misses are frequent, raise min_prob (up to {high:.2f}). "
            f"(2) If recent_actionable_signals is 0 or min_prob is near {high:.2f} with few misses, lower min_prob "
            f"(down toward {low:.2f}) so high-conviction BUY/SELL trades can execute. Never exceed [{low:.2f}, {high:.2f}]. "
            'Respond ONLY with valid JSON: {"min_calibrated_probability": <float>, "rationale": "<concise explanation>"}.'
        )
        user_payload = json.dumps(
            {
                "current_min_calibrated_probability": round(float(current_min_prob), 4),
                "allowed_corridor": [low, high],
                "recent_observations_count": int(total_observations),
                "recent_overconfidence_count": len(overconf_rows),
                "recent_actionable_buy_sell_count": recent_actionable_signals,
                "recent_overconfidence_cases": compact_cases,
            },
            ensure_ascii=False,
        )

        candidate_models = [self.model_name]
        if self.model_name != FALLBACK_ADVISOR_MODEL:
            candidate_models.append(FALLBACK_ADVISOR_MODEL)

        with httpx.Client(timeout=self.timeout_seconds) as client:
            for candidate_model in candidate_models:
                try:
                    resp = client.post(
                        f"{self.base_url}/chat/completions",
                        headers={
                            "Authorization": f"Bearer {self.api_key}",
                            "Content-Type": "application/json",
                        },
                        json={
                            "model": candidate_model,
                            "messages": [
                                {"role": "system", "content": system_prompt},
                                {"role": "user", "content": user_payload},
                            ],
                        },
                    )
                    resp.raise_for_status()
                    body = resp.json()
                    content = str(body["choices"][0]["message"]["content"] or "")
                    parsed = _extract_json_object(content)
                    if parsed is not None and "min_calibrated_probability" in parsed:
                        suggested = clamp_min_prob_corridor(float(parsed["min_calibrated_probability"]), low, high)
                        direction = (
                            "tighten"
                            if suggested > current_min_prob
                            else ("relax" if suggested < current_min_prob else "hold")
                        )
                        reason_text = str(parsed.get("rationale") or "").strip()
                        return ThresholdAdvice(
                            min_calibrated_probability=suggested,
                            rationale=(
                                f"EN: LLM advisor ({candidate_model}) adapted min_prob from "
                                f"{current_min_prob:.4f} to {suggested:.4f} [{direction}]: {reason_text} "
                                f"DE: LLM-Advisor ({candidate_model}) passte min_prob von "
                                f"{current_min_prob:.4f} auf {suggested:.4f} an."
                            ),
                            used_llm=True,
                            model_name=candidate_model,
                            adjustment_direction=direction,
                        )
                except Exception:
                    continue

        return self._deterministic_adjustment(
            current_min_prob=current_min_prob,
            overconf_rows=overconf_rows,
            total_observations=total_observations,
            recent_actionable_signals=recent_actionable_signals,
        )
