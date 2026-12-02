# File: src/wirtschaft_analyzer/llm_threshold_advisor.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Delegates System 1 probability threshold (min_prob, e.g. 0.60 -> 0.62-0.65) tuning to DeepSeek LLM.
# DE: Delegiert die Anpassung der System-1-Wahrscheinlichkeitsschwelle (min_prob, z. B. 0.60 -> 0.62-0.65) an DeepSeek.

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, Optional, Sequence
import httpx

DEFAULT_DEEPSEEK_BASE_URL = "https://api.deepseek.com/v1"
DEFAULT_ADVISOR_MODEL = "deepseek-reasoner"
FALLBACK_ADVISOR_MODEL = "deepseek-chat"


@dataclass
class ThresholdAdvice:
    """
    EN: Structured threshold recommendation produced by the LLM advisor or deterministic fallback.
    DE: Strukturierte Schwellenwertempfehlung des LLM-Advisors oder des deterministischen Fallbacks.
    """

    min_calibrated_probability: float
    rationale: str
    used_llm: bool
    model_name: str


def _clamp_prob(val: float, low: float = 0.55, high: float = 0.85) -> float:
    if not math.isfinite(val):
        return 0.62
    return round(max(low, min(high, float(val))), 4)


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
    EN: Calls DeepSeek (deepseek-reasoner with fallback to deepseek-chat) to analyze overconfidence
        mismatches and recommend an updated `min_calibrated_probability` threshold (0.60 -> 0.62-0.65).
    DE: Ruft DeepSeek (deepseek-reasoner mit Fallback auf deepseek-chat) auf, um Überkonfidenz-Abweichungen
        zu analysieren und einen aktualisierten `min_calibrated_probability`-Wert (0.60 -> 0.62-0.65) vorzuschlagen.
    """

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_ADVISOR_MODEL,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.model_name = model_name or DEFAULT_ADVISOR_MODEL
        self.api_key = api_key if api_key is not None else os.getenv("DEEPSEEK_API_KEY", "").strip()
        self.base_url = (base_url or os.getenv("DEEPSEEK_BASE_URL") or DEFAULT_DEEPSEEK_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)

    def _deterministic_fallback(
        self,
        *,
        current_min_prob: float,
        overconf_rows: Sequence[Dict[str, Any]],
        total_observations: int,
    ) -> ThresholdAdvice:
        n_total = max(1, int(total_observations))
        ratio = len(overconf_rows) / n_total
        mean_prob = (
            sum(float(r.get("calibrated_probability") or 0.0) for r in overconf_rows) / max(1, len(overconf_rows))
        )
        step = 0.02
        if ratio >= 0.50 or len(overconf_rows) >= 5:
            step = 0.03
        if mean_prob >= current_min_prob + 0.05:
            step = 0.04
        new_prob = _clamp_prob(max(current_min_prob + step, mean_prob + 0.01))
        return ThresholdAdvice(
            min_calibrated_probability=new_prob,
            rationale=(
                f"EN: Deterministic fallback raised min_prob from {current_min_prob:.4f} to {new_prob:.4f} "
                f"across {len(overconf_rows)}/{n_total} overconfident mismatches. "
                f"DE: Deterministischer Fallback erhöhte min_prob von {current_min_prob:.4f} auf {new_prob:.4f}."
            ),
            used_llm=False,
            model_name=self.model_name,
        )

    def recommend_min_probability(
        self,
        *,
        current_min_prob: float,
        overconf_rows: Sequence[Dict[str, Any]],
        total_observations: int,
    ) -> ThresholdAdvice:
        """
        EN: Queries DeepSeek LLM to calibrate `min_calibrated_probability` based on observed mismatches;
            falls back cleanly if offline or if no API key is configured.
        DE: Fragt DeepSeek LLM zur Kalibrierung von `min_calibrated_probability` anhand von Abweichungen;
            wechselt im Offline-Betrieb sauber auf den deterministischen Fallback.
        """
        if not overconf_rows:
            return ThresholdAdvice(
                min_calibrated_probability=_clamp_prob(current_min_prob),
                rationale="No overconfidence mismatches detected; keeping current min_prob.",
                used_llm=False,
                model_name=self.model_name,
            )

        if not self.api_key:
            return self._deterministic_fallback(
                current_min_prob=current_min_prob,
                overconf_rows=overconf_rows,
                total_observations=total_observations,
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
            for r in list(overconf_rows)[:15]
        ]

        system_prompt = (
            "You are a quantitative risk calibration module for a neuro-symbolic stock signal pipeline. "
            "Analyze directional forecast mismatches where calibrated_probability was overconfident. "
            "Choose an updated `min_calibrated_probability` threshold (typically moving from 0.60 into 0.62-0.65, "
            "strictly within [0.55, 0.85]) that filters borderline false signals without starving valid trades. "
            "Respond ONLY with valid JSON: "
            '{"min_calibrated_probability": <float>, "rationale": "<concise technical explanation>"}.'
        )
        user_payload = json.dumps(
            {
                "current_min_calibrated_probability": round(float(current_min_prob), 4),
                "total_reconciled_mismatches": int(total_observations),
                "overconfidence_mismatches_count": len(overconf_rows),
                "overconfidence_cases": compact_cases,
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
                        suggested = _clamp_prob(float(parsed["min_calibrated_probability"]))
                        if suggested < current_min_prob:
                            suggested = _clamp_prob(current_min_prob + 0.02)
                        reason_text = str(parsed.get("rationale") or "").strip()
                        return ThresholdAdvice(
                            min_calibrated_probability=suggested,
                            rationale=(
                                f"EN: LLM advisor ({candidate_model}) tuned min_prob from "
                                f"{current_min_prob:.4f} to {suggested:.4f}: {reason_text} "
                                f"DE: LLM-Advisor ({candidate_model}) passte min_prob von "
                                f"{current_min_prob:.4f} auf {suggested:.4f} an."
                            ),
                            used_llm=True,
                            model_name=candidate_model,
                        )
                except Exception:
                    continue

        return self._deterministic_fallback(
            current_min_prob=current_min_prob,
            overconf_rows=overconf_rows,
            total_observations=total_observations,
        )
