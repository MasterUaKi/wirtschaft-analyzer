# File: src/wirtschaft_analyzer/strategy_signals.py
# Version: 0.3.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Analytical signal policy engine reading strategy_and_retrospective.json to classify BUY, SELL, and HOLD signals.
# DE: Analytische Signal-Policy-Engine, die strategy_and_retrospective.json liest und BUY-, SELL- und HOLD-Signale berechnet.

from __future__ import annotations

import json
from enum import Enum
from pathlib import Path
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field


class ActionSignal(str, Enum):
    """
    EN: Analytical action signal derived from forecast direction, probability, and evidence thresholds.
    DE: Analytisches Handlungssignal aus Prognoserichtung, Wahrscheinlichkeit und Evidenzschwellen.
    """

    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"


class SignalPolicyConfig(BaseModel):
    min_calibrated_probability: float = 0.60
    min_buy_delta_pct: float = 0.50
    max_sell_delta_pct: float = -0.50
    min_matched_headlines: int = 3
    allow_fallback_assisted_signals: bool = True
    hold_on_stale_data: bool = True
    hold_on_low_headline_count: bool = True


class StrategyConfig(BaseModel):
    version: str = "0.3.0"
    release_date: str = "2026-11-30"
    author: str = "Oleh Riabtsev (MasterUaKi)"
    signal_policy: SignalPolicyConfig = Field(default_factory=SignalPolicyConfig)
    raw: Dict[str, Any] = Field(default_factory=dict)


class SignalEvaluation(BaseModel):
    signal: ActionSignal
    reason: str
    ticker: Optional[str] = None
    direction: str
    predicted_delta_pct: float
    calibrated_probability: float
    matched_headlines_count: int = 0
    used_fallback: bool = False
    stale_data: bool = False
    thresholds_used: Dict[str, Any] = Field(default_factory=dict)


def load_strategy_config(config_path: Optional[Path | str] = None) -> StrategyConfig:
    """
    EN: Loads StrategyConfig from config/strategy_and_retrospective.json or returns defaults if absent.
    DE: Lädt StrategyConfig aus config/strategy_and_retrospective.json oder nutzt Standardwerte.
    """
    target = Path(config_path) if config_path is not None else Path("config/strategy_and_retrospective.json")
    if not target.exists():
        return StrategyConfig()

    payload = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        return StrategyConfig()

    forecasting = payload.get("forecasting") if isinstance(payload.get("forecasting"), dict) else {}
    policy_raw = payload.get("signal_policy") if isinstance(payload.get("signal_policy"), dict) else {}

    min_hl = policy_raw.get("min_matched_headlines")
    if min_hl is None:
        min_hl = forecasting.get("min_matched_headlines_for_directional", 3)

    policy = SignalPolicyConfig(
        min_calibrated_probability=float(policy_raw.get("min_calibrated_probability", 0.60)),
        min_buy_delta_pct=float(policy_raw.get("min_buy_delta_pct", 0.50)),
        max_sell_delta_pct=float(policy_raw.get("max_sell_delta_pct", -0.50)),
        min_matched_headlines=int(min_hl),
        allow_fallback_assisted_signals=bool(policy_raw.get("allow_fallback_assisted_signals", True)),
        hold_on_stale_data=bool(policy_raw.get("hold_on_stale_data", True)),
        hold_on_low_headline_count=bool(policy_raw.get("hold_on_low_headline_count", True)),
    )
    return StrategyConfig(
        version=str(payload.get("version", "0.3.0")),
        release_date=str(payload.get("release_date", "2026-11-30")),
        author=str(payload.get("author", "Oleh Riabtsev (MasterUaKi)")),
        signal_policy=policy,
        raw=payload,
    )


class StrategySignalEngine:
    """
    EN: Evaluates hypotheses or forecast snapshots against StrategyConfig to emit BUY, SELL, or HOLD.
    DE: Bewertet Hypothesen oder Prognose-Snapshots anhand von StrategyConfig für BUY, SELL oder HOLD.
    """

    def __init__(self, config: Optional[StrategyConfig] = None) -> None:
        self.config = config or load_strategy_config()

    @classmethod
    def from_json_file(cls, config_path: Path | str) -> "StrategySignalEngine":
        return cls(config=load_strategy_config(config_path))

    def evaluate(
        self,
        *,
        direction: str,
        predicted_delta_pct: float,
        calibrated_probability: float,
        matched_headlines_count: int = 0,
        used_fallback: bool = False,
        stale_data: bool = False,
        ticker: Optional[str] = None,
    ) -> SignalEvaluation:
        """
        EN: Computes an analytical BUY, SELL, or HOLD evaluation with an explicit rationale.
        DE: Berechnet eine analytische BUY-, SELL- oder HOLD-Bewertung mit nachvollziehbarer Begründung.
        """
        pol = self.config.signal_policy
        norm_dir = str(direction or "FLAT").upper()
        delta = float(predicted_delta_pct)
        prob = float(calibrated_probability)
        hl_count = int(matched_headlines_count)
        thresholds = {
            "min_calibrated_probability": pol.min_calibrated_probability,
            "min_buy_delta_pct": pol.min_buy_delta_pct,
            "max_sell_delta_pct": pol.max_sell_delta_pct,
            "min_matched_headlines": pol.min_matched_headlines,
        }

        if pol.hold_on_stale_data and stale_data:
            return SignalEvaluation(
                signal=ActionSignal.HOLD,
                reason="EN: Stale quote/graph data detected; holding position. DE: Veraltete Kurs-/Graphendaten; Signal auf HOLD.",
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        if used_fallback and not pol.allow_fallback_assisted_signals:
            return SignalEvaluation(
                signal=ActionSignal.HOLD,
                reason="EN: Fallback-assisted feed disallowed by policy; holding. DE: Fallback-Feeds durch Policy gesperrt; Signal auf HOLD.",
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        if pol.hold_on_low_headline_count and hl_count < pol.min_matched_headlines:
            return SignalEvaluation(
                signal=ActionSignal.HOLD,
                reason=(
                    f"EN: Matched headlines ({hl_count}) below threshold ({pol.min_matched_headlines}); holding. "
                    f"DE: Passende Schlagzeilen ({hl_count}) unter Schwellenwert ({pol.min_matched_headlines}); Signal auf HOLD."
                ),
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        if prob < pol.min_calibrated_probability:
            return SignalEvaluation(
                signal=ActionSignal.HOLD,
                reason=(
                    f"EN: Calibrated probability ({prob:.4f}) below minimum ({pol.min_calibrated_probability:.4f}); holding. "
                    f"DE: Kalibrierte Wahrscheinlichkeit ({prob:.4f}) unter Minimum ({pol.min_calibrated_probability:.4f}); Signal auf HOLD."
                ),
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        if norm_dir == "UP" and delta >= pol.min_buy_delta_pct:
            return SignalEvaluation(
                signal=ActionSignal.BUY,
                reason=(
                    f"EN: Direction UP with delta {delta:+.2f}% >= {pol.min_buy_delta_pct:+.2f}% and prob {prob:.4f}. "
                    f"DE: Richtung UP mit Delta {delta:+.2f}% >= {pol.min_buy_delta_pct:+.2f}% und Prob {prob:.4f}."
                ),
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        if norm_dir == "DOWN" and delta <= pol.max_sell_delta_pct:
            return SignalEvaluation(
                signal=ActionSignal.SELL,
                reason=(
                    f"EN: Direction DOWN with delta {delta:+.2f}% <= {pol.max_sell_delta_pct:+.2f}% and prob {prob:.4f}. "
                    f"DE: Richtung DOWN mit Delta {delta:+.2f}% <= {pol.max_sell_delta_pct:+.2f}% und Prob {prob:.4f}."
                ),
                ticker=ticker,
                direction=norm_dir,
                predicted_delta_pct=delta,
                calibrated_probability=prob,
                matched_headlines_count=hl_count,
                used_fallback=used_fallback,
                stale_data=stale_data,
                thresholds_used=thresholds,
            )

        return SignalEvaluation(
            signal=ActionSignal.HOLD,
            reason=(
                f"EN: Direction {norm_dir} or delta {delta:+.2f}% outside BUY/SELL thresholds; holding. "
                f"DE: Richtung {norm_dir} oder Delta {delta:+.2f}% außerhalb der BUY/SELL-Schwellen; Signal auf HOLD."
            ),
            ticker=ticker,
            direction=norm_dir,
            predicted_delta_pct=delta,
            calibrated_probability=prob,
            matched_headlines_count=hl_count,
            used_fallback=used_fallback,
            stale_data=stale_data,
            thresholds_used=thresholds,
        )
