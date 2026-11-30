# File: src/wirtschaft_analyzer/rules.py
# Version: 0.1.2 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: System 1 symbolic forecasting rules over bitemporal graph nodes and edges.
# DE: Symbolische System-1-Prognoseregeln über Knoten und Kanten des bitemporalen Ereignisgraphen.

from __future__ import annotations

from typing import List, Optional

from pycognition.prediction.hypothesis import Hypothesis, PredictionDirection
from pycognition.prediction.predictor import PredictionContext


def sentiment_momentum_rule(ctx: PredictionContext, horizon_seconds: int) -> Optional[Hypothesis]:
    """
    EN: Evaluates sentiment scores from related graph nodes and transition deltas against current price.
    DE: Bewertet Sentiment-Werte aus verknüpften Graphenknoten und Deltas gegen den aktuellen Kurs.
    """
    raw_price = ctx.target_node.attributes.get("price")
    if raw_price is None:
        return None
    try:
        baseline_price = float(raw_price)
    except (TypeError, ValueError):
        return None

    sentiments: List[float] = []

    for rnode in ctx.related_nodes:
        raw_sent = rnode.attributes.get("sentiment_score")
        if raw_sent is not None:
            try:
                sentiments.append(float(raw_sent))
            except (TypeError, ValueError):
                continue

    for edge in ctx.related_edges:
        if "sentiment_score" in edge.delta:
            _, new_val = edge.delta["sentiment_score"]
            try:
                sentiments.append(float(new_val))
            except (TypeError, ValueError):
                continue

    if not sentiments:
        return None

    avg_sentiment = sum(sentiments) / len(sentiments)
    if abs(avg_sentiment) < 0.15:
        return None

    direction = PredictionDirection.UP if avg_sentiment > 0 else PredictionDirection.DOWN
    expected_delta_pct = round(avg_sentiment * 1.25, 4)
    predicted_price = round(baseline_price * (1.0 + expected_delta_pct / 100.0), 4)
    prob = min(0.85, round(0.55 + 0.25 * min(1.0, abs(avg_sentiment)), 4))
    conf = min(0.90, round(0.65 + 0.20 * min(1.0, len(sentiments) / 3.0), 4))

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
        issued_at=ctx.reference_time,
        rationale=(
            f"EN: Symbolic rule sentiment_momentum (avg={avg_sentiment:+.3f}, n={len(sentiments)}, "
            f"base={baseline_price:.4f}). DE: Symbolische Regel sentiment_momentum."
        ),
        metadata={"avg_sentiment": avg_sentiment, "news_count": len(sentiments)},
    )
