# File: src/wirtschaft_analyzer/rules.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: System 1 symbolic forecasting rules with v0.6.2 exponential time-decay weighting
#     (H=24h half-life), safe EntityNode/edge timestamp extraction, optional 48h/96h window
#     filtering factory, and full diagnostic metadata compatibility.
# DE: Symbolische System-1-Prognoseregeln mit exponentieller v0.6.2-Time-Decay-Gewichtung
#     (H=24h Halbwertszeit), sicherer EntityNode-/Kanten-Zeitstempel-Extraktion, optionaler
#     48h/96h-Fenster-Factory und voller Metadaten-Kompatibilitaet.

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, List, Optional, Tuple

from pycognition.prediction.hypothesis import Hypothesis, PredictionDirection
from pycognition.prediction.predictor import PredictionContext

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"

DEFAULT_HALF_LIFE_HOURS = 24.0
DEFAULT_WEEKEND_FALLBACK_HOURS = 96.0
DEFAULT_MIN_HEADLINES_BEFORE_FALLBACK = 3
DEFAULT_MIN_ABS_SENTIMENT = 0.15
DEFAULT_DELTA_MULTIPLIER = 1.25

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "DEFAULT_HALF_LIFE_HOURS",
    "DEFAULT_WEEKEND_FALLBACK_HOURS",
    "DEFAULT_MIN_HEADLINES_BEFORE_FALLBACK",
    "DEFAULT_MIN_ABS_SENTIMENT",
    "DEFAULT_DELTA_MULTIPLIER",
    "sentiment_momentum_rule",
    "make_sentiment_momentum_rule",
]


@dataclass(frozen=True)
class _SentimentObservation:
    score: float
    ts_utc: Optional[datetime]
    source_kind: str


def _safe_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _ensure_utc(value: Any) -> Optional[datetime]:
    """
    EN: Parses a datetime or ISO-8601 string (including trailing 'Z') into UTC-aware datetime.
    DE: Parst ein datetime oder einen ISO-8601-String (inkl. 'Z') in ein UTC-bewusstes datetime.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError:
            return None
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return None


def _extract_node_timestamp(node: Any, attrs: dict[str, Any]) -> Optional[datetime]:
    return (
        _ensure_utc(attrs.get("published_at"))
        or _ensure_utc(getattr(node, "last_seen", None))
        or _ensure_utc(getattr(node, "first_seen", None))
    )


def _extract_edge_timestamp(edge: Any) -> Optional[datetime]:
    for attr_name in ("valid_time", "published_at", "timestamp", "occurred_at", "transaction_time"):
        ts = _ensure_utc(getattr(edge, attr_name, None))
        if ts is not None:
            return ts
    return None


def _collect_observations(ctx: PredictionContext) -> List[_SentimentObservation]:
    observations: List[_SentimentObservation] = []

    for rnode in getattr(ctx, "related_nodes", None) or ():
        attrs = getattr(rnode, "attributes", None)
        if not isinstance(attrs, dict):
            continue
        score = _safe_float(attrs.get("sentiment_score"))
        if score is None:
            continue
        observations.append(
            _SentimentObservation(
                score=score,
                ts_utc=_extract_node_timestamp(rnode, attrs),
                source_kind="node",
            )
        )

    for edge in getattr(ctx, "related_edges", None) or ():
        raw_delta = getattr(edge, "delta", None)
        if not isinstance(raw_delta, dict) or "sentiment_score" not in raw_delta:
            continue
        pair = raw_delta["sentiment_score"]
        if not isinstance(pair, (tuple, list)) or len(pair) < 2:
            continue
        new_val = _safe_float(pair[1])
        if new_val is None:
            continue
        observations.append(
            _SentimentObservation(
                score=new_val,
                ts_utc=_extract_edge_timestamp(edge),
                source_kind="edge",
            )
        )

    return observations


def _apply_optional_window(
    observations: List[_SentimentObservation],
    ref_utc: Optional[datetime],
    *,
    primary_window_hours: Optional[float],
    weekend_fallback_hours: float,
    min_headlines_before_fallback: int,
) -> Tuple[List[_SentimentObservation], Optional[float], bool]:
    """
    EN: Applies primary_window_hours (with optional expansion to weekend_fallback_hours) when
        explicitly requested. Undated observations are preserved for legacy compatibility.
    DE: Wendet primary_window_hours (optional erweitert auf weekend_fallback_hours) an, falls
        explizit gesetzt. Zeitstempellose Eintraege bleiben kompatibel erhalten.
    """
    if primary_window_hours is None or ref_utc is None:
        return observations, None, False

    primary_h = max(1.0, float(primary_window_hours))
    fallback_h = max(primary_h, float(weekend_fallback_hours))
    min_hl = max(1, int(min_headlines_before_fallback))

    primary_cutoff = ref_utc - timedelta(hours=primary_h)
    filtered = [
        obs
        for obs in observations
        if obs.ts_utc is None or (primary_cutoff <= obs.ts_utc <= ref_utc)
    ]
    window_used = primary_h
    used_fallback = False

    if fallback_h > primary_h and len(filtered) < min_hl:
        fallback_cutoff = ref_utc - timedelta(hours=fallback_h)
        filtered = [
            obs
            for obs in observations
            if obs.ts_utc is None or (fallback_cutoff <= obs.ts_utc <= ref_utc)
        ]
        window_used = fallback_h
        used_fallback = True

    return filtered, window_used, used_fallback


def sentiment_momentum_rule(
    ctx: PredictionContext,
    horizon_seconds: int,
    *,
    half_life_hours: float = DEFAULT_HALF_LIFE_HOURS,
    enable_time_decay: bool = True,
    primary_window_hours: Optional[float] = None,
    weekend_fallback_hours: float = DEFAULT_WEEKEND_FALLBACK_HOURS,
    min_headlines_before_fallback: int = DEFAULT_MIN_HEADLINES_BEFORE_FALLBACK,
    min_abs_sentiment: float = DEFAULT_MIN_ABS_SENTIMENT,
    delta_multiplier: float = DEFAULT_DELTA_MULTIPLIER,
) -> Optional[Hypothesis]:
    """
    EN: Evaluates sentiment scores from related graph nodes and transition deltas against current
        price using exponential time-decay weighting (w = 0.5 ** (age_hours / half_life_hours)).
        Hard 48h/96h windowing stays in pipeline.py by default unless primary_window_hours is set.
    DE: Bewertet Sentiment-Werte aus verknuepften Graphenknoten und Deltas gegen den aktuellen
        Kurs mit exponentieller Time-Decay-Gewichtung (w = 0.5 ** (age_hours / half_life_hours)).
    """
    target_attrs = getattr(ctx.target_node, "attributes", None)
    if not isinstance(target_attrs, dict):
        return None
    baseline_price = _safe_float(target_attrs.get("price"))
    if baseline_price is None:
        return None

    observations = _collect_observations(ctx)
    if not observations:
        return None

    ref_raw = getattr(ctx, "reference_time", None)
    ref_utc = _ensure_utc(ref_raw)
    half_life_h = max(1.0, float(half_life_hours))

    kept, window_used, used_weekend_fallback = _apply_optional_window(
        observations,
        ref_utc,
        primary_window_hours=primary_window_hours,
        weekend_fallback_hours=weekend_fallback_hours,
        min_headlines_before_fallback=min_headlines_before_fallback,
    )
    if not kept:
        return None

    fresh_24h_cutoff = (ref_utc - timedelta(hours=24.0)) if ref_utc is not None else None
    raw_sum = 0.0
    weighted_sum = 0.0
    weight_sum = 0.0
    timestamped_count = 0
    unweighted_count = 0
    fresh_24h_count = 0

    for obs in kept:
        raw_sum += obs.score
        if enable_time_decay and ref_utc is not None and obs.ts_utc is not None:
            timestamped_count += 1
            if fresh_24h_cutoff is not None and obs.ts_utc >= fresh_24h_cutoff:
                fresh_24h_count += 1
            age_h = max(0.0, (ref_utc - obs.ts_utc).total_seconds() / 3600.0)
            weight = math.pow(0.5, age_h / half_life_h)
        else:
            unweighted_count += 1
            weight = 1.0

        weighted_sum += obs.score * weight
        weight_sum += weight

    raw_avg_sentiment = raw_sum / len(kept)
    if enable_time_decay and weight_sum > 0.0:
        avg_sentiment = weighted_sum / weight_sum
    else:
        avg_sentiment = raw_avg_sentiment

    if abs(avg_sentiment) < max(0.0, float(min_abs_sentiment)):
        return None

    direction = PredictionDirection.UP if avg_sentiment > 0 else PredictionDirection.DOWN
    expected_delta_pct = round(avg_sentiment * float(delta_multiplier), 4)
    predicted_price = round(baseline_price * (1.0 + expected_delta_pct / 100.0), 4)
    prob = min(0.85, round(0.55 + 0.25 * min(1.0, abs(avg_sentiment)), 4))

    effective_n = (
        weight_sum
        if (enable_time_decay and timestamped_count > 0 and weight_sum > 0.0)
        else float(len(kept))
    )
    conf = min(0.90, round(0.65 + 0.20 * min(1.0, effective_n / 3.0), 4))

    decay_tag = f"H={half_life_h:.0f}h, eff_n={effective_n:.2f}" if enable_time_decay else "decay=off"
    window_tag = f", win={window_used:.0f}h" if window_used is not None else ""
    issued_at = ref_utc if ref_utc is not None else datetime.now(timezone.utc)

    return Hypothesis.create(
        target_canonical_id=ctx.target_node.canonical_id,
        target_metric="price",
        direction=direction,
        predicted_delta_pct=expected_delta_pct,
        predicted_value=predicted_price,
        baseline_value=baseline_price,
        probability=prob,
        confidence=conf,
        horizon_seconds=horizon_seconds,
        issued_at=issued_at,
        rationale=(
            f"EN: Symbolic rule sentiment_momentum v{VERSION} "
            f"(avg={avg_sentiment:+.3f}, raw={raw_avg_sentiment:+.3f}, n={len(kept)}, "
            f"{decay_tag}{window_tag}, base={baseline_price:.4f}). "
            f"DE: Symbolische Regel sentiment_momentum v{VERSION}."
        ),
        metadata={
            "avg_sentiment": avg_sentiment,
            "raw_avg_sentiment": round(raw_avg_sentiment, 6),
            "decayed_avg_sentiment": round(avg_sentiment, 6),
            "news_count": len(kept),
            "time_decay_enabled": bool(enable_time_decay),
            "half_life_hours": round(half_life_h, 2),
            "effective_weight_sum": round(weight_sum, 4),
            "timestamped_count": timestamped_count,
            "unweighted_count": unweighted_count,
            "fresh_24h_count": fresh_24h_count,
            "window_hours_applied": round(window_used, 2) if window_used is not None else None,
            "used_weekend_fallback": used_weekend_fallback,
        },
    )


def make_sentiment_momentum_rule(
    *,
    half_life_hours: float = DEFAULT_HALF_LIFE_HOURS,
    enable_time_decay: bool = True,
    primary_window_hours: Optional[float] = 48.0,
    weekend_fallback_hours: float = DEFAULT_WEEKEND_FALLBACK_HOURS,
    min_headlines_before_fallback: int = DEFAULT_MIN_HEADLINES_BEFORE_FALLBACK,
    min_abs_sentiment: float = DEFAULT_MIN_ABS_SENTIMENT,
    delta_multiplier: float = DEFAULT_DELTA_MULTIPLIER,
) -> Callable[[PredictionContext, int], Optional[Hypothesis]]:
    """
    EN: Builds a configured sentiment_momentum rule callable with explicit time-decay and
        48h/96h window parameters compatible with NeuroSymbolicPredictor.
    DE: Erstellt eine konfigurierte sentiment_momentum-Regelfunktion mit expliziten Time-Decay-
        und 48h/96h-Fensterparametern kompatibel zu NeuroSymbolicPredictor.
    """

    def _configured_rule(ctx: PredictionContext, horizon_seconds: int) -> Optional[Hypothesis]:
        return sentiment_momentum_rule(
            ctx,
            horizon_seconds,
            half_life_hours=half_life_hours,
            enable_time_decay=enable_time_decay,
            primary_window_hours=primary_window_hours,
            weekend_fallback_hours=weekend_fallback_hours,
            min_headlines_before_fallback=min_headlines_before_fallback,
            min_abs_sentiment=min_abs_sentiment,
            delta_multiplier=delta_multiplier,
        )

    _configured_rule.__name__ = "sentiment_momentum_rule"
    return _configured_rule
