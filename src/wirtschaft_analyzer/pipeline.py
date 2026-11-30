# File: src/wirtschaft_analyzer/pipeline.py
# Version: 0.2.9 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Closed-loop market pipeline with Stooq CSV and Yahoo Finance JSON fallback quote parsing.
# DE: Geschlossene Markt-Pipeline mit Parsing von Stooq-CSV und Yahoo-Finance-JSON für Fallback-Kurse.

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import httpx

from pycognition.prediction import DeepSeekSemanticPredictor
from pycognition.prediction.hypothesis import Hypothesis, HypothesisStore
from pycognition.prediction.predictor import NeuroSymbolicPredictor
from pycognition.temporal.graph import EntityObservation, TemporalEventGraph
from pycognition.temporal.resolver import AliasMemoryStore, NeuroSymbolicEntityResolver
from pycognition.verification import (
    CalibrationReport,
    ClosedLoopCycleResult,
    ClosedLoopOrchestrator,
    EvaluationSummary,
    HealingDirective,
    HypothesisEvaluator,
    ProbabilityCalibrator,
    RootCauseAnalyzer,
)

from wirtschaft_analyzer.feeds import (
    DEFAULT_HEADERS,
    fetch_news_events_with_diag,
    fetch_quote_tick_with_diag,
)
from wirtschaft_analyzer.healing import FeedSelfHealingService, parse_fallback_quote_payload
from wirtschaft_analyzer.models import FeedDiagnostic, InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.rules import sentiment_momentum_rule


class MarketForecastPipeline:
    """
    EN: Closed-loop testbed orchestrating entity resolution, bitemporal graph ingestion,
        System 1/2 neuro-symbolic prediction, probability calibration, cached feed self-healing
        with Stooq CSV / Yahoo JSON fallback parsing, due verification, and diagnostics.
    DE: Geschlossenes Testbed für Entitätsauflösung, bitemporale Graphenaufnahme,
        System-1/2-Prognose, Wahrscheinlichkeitskalibrierung, gecachten Feed-Self-Healing
        inkl. Stooq-CSV/Yahoo-JSON-Parsing, Verifikation und Ursachenanalyse.
    """

    def __init__(
        self,
        instruments: List[InstrumentConfig],
        data_dir: Path | str = "data",
        default_horizon_seconds: int = 3600,
        enable_semantic_predictor: bool = True,
        enable_calibration: bool = True,
        enable_self_healing: bool = True,
    ) -> None:
        self.instruments = instruments
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.default_horizon_seconds = default_horizon_seconds
        self.enable_calibration = enable_calibration
        self.enable_self_healing = enable_self_healing

        self.graph = TemporalEventGraph(self.data_dir / "temporal_graph.db")
        self.alias_store = AliasMemoryStore(self.data_dir / "alias_memory.db")
        self.resolver = NeuroSymbolicEntityResolver(alias_store=self.alias_store)
        self.hypothesis_store = HypothesisStore(self.data_dir / "hypotheses.db")
        self.evaluator = HypothesisEvaluator(
            graph=self.graph,
            hypothesis_store=self.hypothesis_store,
            db_path=self.data_dir / "verification.db",
        )
        self.calibrator = ProbabilityCalibrator(min_samples=3, learning_rate=0.35)
        self.root_cause = RootCauseAnalyzer()
        self.self_healing = FeedSelfHealingService() if enable_self_healing else None
        self.semantic_predictor = DeepSeekSemanticPredictor() if enable_semantic_predictor else None
        self.predictor = NeuroSymbolicPredictor(
            graph=self.graph,
            hypothesis_store=self.hypothesis_store,
            symbolic_rules=[sentiment_momentum_rule],
            semantic_forecaster=(
                self.semantic_predictor.predict_semantic
                if self.semantic_predictor and self.semantic_predictor.api_key
                else None
            ),
        )
        self.loop_orchestrator = ClosedLoopOrchestrator(
            graph=self.graph,
            predictor=self.predictor,
            evaluator=self.evaluator,
            root_cause_analyzer=self.root_cause,
        )
        self._ticker_to_canonical: Dict[str, str] = {}
        self._cached_fallback_urls: Dict[Tuple[str, str], str] = {}
        self.last_diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports: List[Dict[str, Any]] = []

    @classmethod
    def from_config_file(
        cls,
        config_path: Path | str,
        data_dir: Path | str = "data",
        enable_semantic_predictor: bool = True,
        enable_calibration: bool = True,
        enable_self_healing: bool = True,
    ) -> "MarketForecastPipeline":
        raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
        items = [InstrumentConfig.model_validate(item) for item in raw.get("instruments", [])]
        horizon = int(raw.get("default_horizon_seconds", 3600))
        return cls(
            instruments=items,
            data_dir=data_dir,
            default_horizon_seconds=horizon,
            enable_semantic_predictor=enable_semantic_predictor,
            enable_calibration=enable_calibration,
            enable_self_healing=enable_self_healing,
        )

    def sync_calibration(self) -> CalibrationReport:
        """
        EN: Synchronizes ProbabilityCalibrator with existing verification records and returns report.
        DE: Synchronisiert den ProbabilityCalibrator mit vorhandenen Verifikationsdaten und liefert den Bericht.
        """
        self.calibrator._records.clear()
        self.calibrator.ingest_records(self.evaluator.list_records())
        return self.calibrator.compute_report()

    def _apply_calibration_if_enabled(self, hyp: Hypothesis, report: CalibrationReport) -> Hypothesis:
        if not self.enable_calibration:
            return hyp
        calibrated = self.calibrator.calibrate_hypothesis(hyp, report=report)
        if calibrated.probability != hyp.probability:
            self.hypothesis_store.save(calibrated)
        return calibrated

    def _get_cached_fallback(self, ticker: str, feed_kind: str) -> Optional[str]:
        """
        EN: Returns cached verified fallback URL for (ticker, feed_kind) if available.
        DE: Liefert die gecachte geprüfte Fallback-URL für (ticker, feed_kind), falls vorhanden.
        """
        return self._cached_fallback_urls.get((ticker, feed_kind))

    def _cache_fallback(self, ticker: str, feed_kind: str, fallback_url: str) -> None:
        """
        EN: Stores a verified working fallback URL for subsequent collection cycles.
        DE: Speichert eine geprüfte funktionierende Fallback-URL für nachfolgende Zyklen.
        """
        if fallback_url:
            self._cached_fallback_urls[(ticker, feed_kind)] = fallback_url

    async def _fetch_quote_with_fallback_parsers(
        self,
        ticker: str,
        url: str,
        client: httpx.AsyncClient,
    ) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
        """
        EN: Fetches a quote via fetch_quote_tick_with_diag and falls back to Stooq CSV or
            Yahoo Finance chart JSON parsing when needed.
        DE: Ruft einen Kurs über fetch_quote_tick_with_diag ab und nutzt bei Bedarf
            Stooq-CSV- oder Yahoo-Finance-JSON-Parsing.
        """
        tick, diag = await fetch_quote_tick_with_diag(ticker, url, client=client)
        if tick is not None:
            return tick, diag
        try:
            resp = await client.get(url)
            if 200 <= resp.status_code < 300:
                parsed = parse_fallback_quote_payload(ticker=ticker, url=url, text=resp.text)
                if parsed is not None:
                    now = datetime.now(timezone.utc)
                    ok_diag = FeedDiagnostic(
                        ticker=ticker,
                        feed_kind="quote",
                        source_id=parsed.source_id,
                        url=url,
                        ok=True,
                        status_code=resp.status_code,
                        fetched_at=now,
                    )
                    return parsed, ok_diag
        except Exception:
            pass
        return None, diag

    async def _heal_failed_feed(
        self,
        inst: InstrumentConfig,
        kind: str,
        url: str,
        diag: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        EN: Triggers FeedSelfHealingService when a quote or news RSS feed fails or yields no items.
        DE: Löst FeedSelfHealingService aus, wenn ein Kurs- oder News-RSS-Feed fehlschlägt.
        """
        if not self.enable_self_healing or self.self_healing is None:
            return None
        try:
            res = await self.self_healing.heal_feed(
                ticker=inst.ticker,
                feed_kind=kind,
                url=url,
                diagnostic=diag,
                client=client,
            )
            fb_url = res.get("fallback_url") if isinstance(res, dict) else None
            if isinstance(fb_url, str) and fb_url:
                self._cache_fallback(inst.ticker, kind, fb_url)
            report_entry: Dict[str, Any] = {
                "ticker": inst.ticker,
                "feed_kind": kind,
                "url": url,
                "error": diag.error,
                "result": res,
                "retried_items": 0,
                "used_cache": False,
            }
            self.last_healing_reports.append(report_entry)
            return report_entry
        except Exception as exc:
            err_entry: Dict[str, Any] = {
                "ticker": inst.ticker,
                "feed_kind": kind,
                "url": url,
                "error": diag.error,
                "healing_exception": str(exc),
                "retried_items": 0,
                "used_cache": False,
            }
            self.last_healing_reports.append(err_entry)
            return err_entry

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
        EN: Executes a live collection cycle for quotes and news feeds, preferring cached
            fallback URLs and parsing Stooq CSV / Yahoo Finance JSON quote fallbacks.
        DE: Führt einen Live-Erfassungszyklus für Kurse und News-Feeds aus, nutzt gecachte
            Fallback-URLs vorrangig und parst Stooq-CSV / Yahoo-JSON für Kurs-Fallbacks.
        """
        quotes_ingested = 0
        news_ingested = 0
        healed_retries = 0
        cached_hits = 0
        diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports = []

        async with httpx.AsyncClient(
            timeout=15.0,
            follow_redirects=True,
            headers=DEFAULT_HEADERS,
        ) as client:
            for inst in self.instruments:
                tick: Optional[QuoteTick] = None
                primary_diag: Optional[FeedDiagnostic] = None
                cached_quote_url = self._get_cached_fallback(inst.ticker, "quote") if self.enable_self_healing else None

                if cached_quote_url:
                    tick, c_diag = await self._fetch_quote_with_fallback_parsers(
                        inst.ticker, cached_quote_url, client=client
                    )
                    diagnostics.append(c_diag)
                    if tick is not None:
                        await self.ingest_quote(tick)
                        quotes_ingested += 1
                        cached_hits += 1
                        self.last_healing_reports.append(
                            {
                                "ticker": inst.ticker,
                                "feed_kind": "quote",
                                "url": cached_quote_url,
                                "error": None,
                                "result": {
                                    "healed": True,
                                    "strategy": "cached_fallback_endpoint",
                                    "fallback_url": cached_quote_url,
                                    "price": tick.price,
                                },
                                "retried_items": 1,
                                "used_cache": True,
                            }
                        )
                    else:
                        self._cached_fallback_urls.pop((inst.ticker, "quote"), None)

                if tick is None and inst.quote_url:
                    tick, primary_diag = await fetch_quote_tick_with_diag(inst.ticker, inst.quote_url, client=client)
                    diagnostics.append(primary_diag)
                    if tick is not None:
                        await self.ingest_quote(tick)
                        quotes_ingested += 1

                if tick is None and inst.fallback_quote_url:
                    tick, fb_diag = await self._fetch_quote_with_fallback_parsers(
                        inst.ticker, inst.fallback_quote_url, client=client
                    )
                    diagnostics.append(fb_diag)
                    if tick is not None:
                        await self.ingest_quote(tick)
                        quotes_ingested += 1

                if tick is None and inst.quote_url and primary_diag is not None and not primary_diag.ok:
                    rep = await self._heal_failed_feed(inst, "quote", inst.quote_url, primary_diag, client=client)
                    fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                    if fb_url:
                        rtick, rdiag = await self._fetch_quote_with_fallback_parsers(inst.ticker, fb_url, client=client)
                        diagnostics.append(rdiag)
                        if rtick is not None:
                            await self.ingest_quote(rtick)
                            quotes_ingested += 1
                            healed_retries += 1
                            if isinstance(rep, dict):
                                rep["retried_items"] = 1
                                rep["parsed_price"] = rtick.price

                if inst.news_rss_url:
                    cached_rss_url = (
                        self._get_cached_fallback(inst.ticker, "news_rss") if self.enable_self_healing else None
                    )
                    if cached_rss_url:
                        revents, cr_diag = await fetch_news_events_with_diag(
                            cached_rss_url,
                            ticker=inst.ticker,
                            client=client,
                        )
                        diagnostics.append(cr_diag)
                        if cr_diag.ok and len(revents) > 0:
                            for rev in revents:
                                await self.ingest_news(rev)
                                news_ingested += 1
                            cached_hits += 1
                            self.last_healing_reports.append(
                                {
                                    "ticker": inst.ticker,
                                    "feed_kind": "news_rss",
                                    "url": cached_rss_url,
                                    "error": None,
                                    "result": {
                                        "healed": True,
                                        "strategy": "cached_fallback_endpoint",
                                        "fallback_url": cached_rss_url,
                                    },
                                    "retried_items": len(revents),
                                    "used_cache": True,
                                }
                            )
                            continue
                        self._cached_fallback_urls.pop((inst.ticker, "news_rss"), None)

                    events, n_diag = await fetch_news_events_with_diag(
                        inst.news_rss_url,
                        ticker=inst.ticker,
                        client=client,
                    )
                    diagnostics.append(n_diag)
                    for ev in events:
                        await self.ingest_news(ev)
                        news_ingested += 1
                    if not n_diag.ok or len(events) == 0:
                        rep = await self._heal_failed_feed(inst, "news_rss", inst.news_rss_url, n_diag, client=client)
                        fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                        if fb_url:
                            revents, rdiag = await fetch_news_events_with_diag(
                                fb_url,
                                ticker=inst.ticker,
                                client=client,
                            )
                            diagnostics.append(rdiag)
                            for rev in revents:
                                await self.ingest_news(rev)
                                news_ingested += 1
                            if isinstance(rep, dict):
                                rep["retried_items"] = len(revents)
                            if revents:
                                healed_retries += 1

        self.last_diagnostics = diagnostics
        return {
            "quotes_ingested": quotes_ingested,
            "news_ingested": news_ingested,
            "healing_attempts": len(self.last_healing_reports),
            "healed_retries": healed_retries,
            "cached_hits": cached_hits,
        }

    async def generate_hypotheses(
        self,
        horizon_seconds: Optional[int] = None,
        reference_time: Optional[datetime] = None,
    ) -> List[Hypothesis]:
        """
        EN: Generates and optionally calibrates forecasts for all tracked instruments.
        DE: Erzeugt und kalibriert Prognosen für alle verfolgten Instrumente.
        """
        h = horizon_seconds or self.default_horizon_seconds
        ref = reference_time or datetime.now(timezone.utc)
        report = self.sync_calibration()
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
                created.append(self._apply_calibration_if_enabled(hyp, report))
        return created

    async def run_closed_loop(
        self,
        horizon_seconds: Optional[int] = None,
        reference_time: Optional[datetime] = None,
        emit_new_hypotheses: bool = True,
    ) -> ClosedLoopCycleResult:
        """
        EN: Executes a full PyCognition ClosedLoopOrchestrator cycle with probability calibration.
        DE: Führt einen vollständigen PyCognition-ClosedLoopOrchestrator-Zyklus mit Kalibrierung aus.
        """
        h = horizon_seconds or self.default_horizon_seconds
        ref = reference_time or datetime.now(timezone.utc)
        report = self.sync_calibration()
        news_ids = [
            n.canonical_id for n in self.graph.list_nodes()
            if "sentiment_score" in n.attributes
        ]
        target_ids = list(self._ticker_to_canonical.values())
        result = await self.loop_orchestrator.run_cycle(
            target_canonical_ids=target_ids,
            horizon_seconds=h,
            related_canonical_ids=news_ids,
            reference_time=ref,
            emit_new_hypotheses=emit_new_hypotheses,
        )
        if result.generated_hypotheses:
            calibrated_list = [
                self._apply_calibration_if_enabled(h_item, report)
                for h_item in result.generated_hypotheses
            ]
            result = result.model_copy(update={"generated_hypotheses": calibrated_list})
        return result

    def verify_and_diagnose(
        self,
        reference_time: Optional[datetime] = None,
    ) -> Tuple[EvaluationSummary, List[HealingDirective]]:
        """
        EN: Evaluates due hypotheses against actual graph observations and emits healing directives.
        DE: Prüft fällige Hypothesen gegen aktuelle Graphenwerte und erstellt Healing-Direktiven.
        """
        now = reference_time or datetime.now(timezone.utc)
        summary = self.evaluator.evaluate_due(reference_time=now)
        self.sync_calibration()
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
