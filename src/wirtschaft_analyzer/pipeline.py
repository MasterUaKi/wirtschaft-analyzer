# File: src/wirtschaft_analyzer/pipeline.py
# Version: 0.1.1 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Closed-loop market forecast pipeline integrating PyCognition temporal, prediction, and verification layers.
# DE: Geschlossene Marktprognose-Pipeline mit PyCognition (Temporal-, Prediction- und Verification-Schicht).

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import httpx

from pycognition.prediction.hypothesis import Hypothesis, HypothesisStore
from pycognition.prediction.predictor import NeuroSymbolicPredictor
from pycognition.temporal.graph import EntityObservation, TemporalEventGraph
from pycognition.temporal.resolver import AliasMemoryStore, NeuroSymbolicEntityResolver
from pycognition.verification.evaluator import EvaluationSummary, HypothesisEvaluator
from pycognition.verification.root_cause import HealingDirective, RootCauseAnalyzer

from wirtschaft_analyzer.feeds import fetch_news_events, fetch_quote_tick
from wirtschaft_analyzer.models import InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.rules import sentiment_momentum_rule


class MarketForecastPipeline:
    """
    EN: Closed-loop testbed orchestrating entity resolution, bitemporal graph ingestion,
        hypothesis prediction, due verification, and root-cause diagnostics.
    DE: Geschlossenes Testbed für Entitätsauflösung, bitemporale Graphenaufnahme,
        Hypothesenprognose, Verifikation und Ursachenanalyse.
    """

    def __init__(
        self,
        instruments: List[InstrumentConfig],
        data_dir: Path | str = "data",
        default_horizon_seconds: int = 3600,
    ) -> None:
        self.instruments = instruments
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.default_horizon_seconds = default_horizon_seconds

        self.graph = TemporalEventGraph(self.data_dir / "temporal_graph.db")
        self.alias_store = AliasMemoryStore(self.data_dir / "alias_memory.db")
        self.resolver = NeuroSymbolicEntityResolver(alias_store=self.alias_store)
        self.hypothesis_store = HypothesisStore(self.data_dir / "hypotheses.db")
        self.evaluator = HypothesisEvaluator(
            graph=self.graph,
            hypothesis_store=self.hypothesis_store,
            db_path=self.data_dir / "verification.db",
        )
        self.root_cause = RootCauseAnalyzer()
        self.predictor = NeuroSymbolicPredictor(
            graph=self.graph,
            hypothesis_store=self.hypothesis_store,
            symbolic_rules=[sentiment_momentum_rule],
        )
        self._ticker_to_canonical: Dict[str, str] = {}

    @classmethod
    def from_config_file(cls, config_path: Path | str, data_dir: Path | str = "data") -> "MarketForecastPipeline":
        raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
        items = [InstrumentConfig.model_validate(item) for item in raw.get("instruments", [])]
        horizon = int(raw.get("default_horizon_seconds", 3600))
        return cls(instruments=items, data_dir=data_dir, default_horizon_seconds=horizon)

    async def ingest_quote(self, tick: QuoteTick) -> str:
        """
        EN: Resolves a ticker into the graph and ingests a quote observation.
        DE: Löst einen Ticker im Graphen auf und speichert eine Kursbeobachtung.
        """
        decision = await self.resolver.resolve_async(
            title=tick.ticker,
            source_id=tick.source_id,
            raw_uri=tick.raw_uri,
            existing_nodes=self.graph.list_nodes(),
            attributes={"ticker": tick.ticker, "price": tick.price},
        )
        self._ticker_to_canonical[tick.ticker] = decision.canonical_id
        self.graph.ingest_observation(
            EntityObservation(
                canonical_id=decision.canonical_id,
                source_id=tick.source_id,
                raw_uri=tick.raw_uri,
                title=tick.ticker,
                attributes={
                    "ticker": tick.ticker,
                    "price": tick.price,
                    "open_price": tick.open_price,
                    "high_price": tick.high_price,
                    "low_price": tick.low_price,
                    "volume": tick.volume,
                },
                valid_time=tick.valid_time,
                transaction_time=tick.transaction_time,
            )
        )
        return decision.canonical_id

    async def ingest_news(self, event: NewsEvent) -> str:
        """
        EN: Resolves a news headline into the graph and records its sentiment score.
        DE: Löst eine Schlagzeile im Graphen auf und erfasst ihren Sentiment-Wert.
        """
        decision = await self.resolver.resolve_async(
            title=event.headline,
            source_id=event.source_id,
            raw_uri=event.raw_uri,
            existing_nodes=self.graph.list_nodes(),
            attributes={
                "headline": event.headline,
                "sentiment_score": event.sentiment_score,
                "matched_ticker": event.matched_ticker,
            },
        )
        self.graph.ingest_observation(
            EntityObservation(
                canonical_id=decision.canonical_id,
                source_id=event.source_id,
                raw_uri=event.raw_uri,
                title=event.headline,
                attributes={
                    "headline": event.headline,
                    "sentiment_score": event.sentiment_score,
                    "matched_ticker": event.matched_ticker,
                },
                valid_time=event.valid_time,
                transaction_time=event.transaction_time,
            )
        )
        return decision.canonical_id

    async def collect_live_cycle(self) -> Dict[str, int]:
        """
        EN: Executes a live collection cycle for quotes and news across all configured instruments.
        DE: Führt einen Live-Erfassungszyklus für Kurse und Nachrichten über alle Instrumente aus.
        """
        quotes_ingested = 0
        news_ingested = 0
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            for inst in self.instruments:
                if inst.quote_url:
                    tick = await fetch_quote_tick(inst.ticker, inst.quote_url, client=client)
                    if tick is not None:
                        await self.ingest_quote(tick)
                        quotes_ingested += 1
                if inst.news_rss_url:
                    events = await fetch_news_events(inst.news_rss_url, ticker=inst.ticker, client=client)
                    for ev in events:
                        await self.ingest_news(ev)
                        news_ingested += 1
        return {"quotes_ingested": quotes_ingested, "news_ingested": news_ingested}

    async def generate_hypotheses(
        self,
        horizon_seconds: Optional[int] = None,
        reference_time: Optional[datetime] = None,
    ) -> List[Hypothesis]:
        """
        EN: Generates forecasts for all tracked instruments over the specified horizon.
        DE: Erzeugt Prognosen für alle verfolgten Instrumente über den angegebenen Horizont.
        """
        h = horizon_seconds or self.default_horizon_seconds
        ref = reference_time or datetime.now(timezone.utc)
        created: List[Hypothesis] = []

        news_ids = [
            n.canonical_id for n in self.graph.list_nodes()
            if "sentiment_score" in n.attributes
        ]

        for _, cid in self._ticker_to_canonical.items():
            hyp = await self.predictor.predict(
                target_canonical_id=cid,
                horizon_seconds=h,
                related_canonical_ids=news_ids,
                reference_time=ref,
                persist=True,
            )
            if hyp is not None:
                created.append(hyp)
        return created

    def verify_and_diagnose(self, reference_time: Optional[datetime] = None) -> Tuple[EvaluationSummary, List[HealingDirective]]:
        """
        EN: Evaluates due hypotheses against actual graph observations and emits healing directives.
        DE: Prüft fällige Hypothesen gegen aktuelle Graphenwerte und erstellt Healing-Direktiven.
        """
        now = reference_time or datetime.now(timezone.utc)
        summary = self.evaluator.evaluate_due(reference_time=now)
        directives: List[HealingDirective] = []
        for rec in summary.records:
            hyp = self.hypothesis_store.get(rec.hypothesis_id)
            node = self.graph.get_node(rec.target_canonical_id)
            if hyp is not None:
                directives.append(
                    self.root_cause.diagnose(hypothesis=hyp, record=rec, node=node, reference_time=now)
                )
        return summary, directives

    def close(self) -> None:
        self.graph.close()
        self.alias_store.close()
        self.hypothesis_store.close()
        self.evaluator.close()
