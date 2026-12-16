# File: src/wirtschaft_analyzer/pipeline.py
# Version: 0.6.0 | Release Date: 2026-12-14
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Closed-loop market pipeline with :memory: SQLite mode, RAM news index, Top-K batch ranking, and snapshots.
# DE: Geschlossene Markt-Pipeline mit :memory:-SQLite-Modus, RAM-News-Index, Top-K-Batch-Ranking und Snapshots.

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
import httpx

from pycognition.prediction import DeepSeekSemanticPredictor
from pycognition.prediction.hypothesis import Hypothesis, HypothesisStore
from pycognition.prediction.predictor import NeuroSymbolicPredictor
from pycognition.skill_evolution import EvolutionSynthesisOutcome, SkillEvolutionEngine
from pycognition.skill_versioning import SkillVersionRecord, VersionedSkillRegistry
from pycognition.temporal.graph import TemporalEventGraph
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

from wirtschaft_analyzer.feed_collector import MarketFeedCollector
from wirtschaft_analyzer.healing import FeedSelfHealingService
from wirtschaft_analyzer.journal import DecisionJournalStore
from wirtschaft_analyzer.models import FeedDiagnostic, InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.reconciliation_engine import SkillReconciliationManager
from wirtschaft_analyzer.retrospective import MonthlyRetrospectiveAnalyzer, MonthlyRetrospectiveReport
from wirtschaft_analyzer.rule_synthesizer import RuleSynthesisResult, System2RuleSynthesizer
from wirtschaft_analyzer.rules import sentiment_momentum_rule
from wirtschaft_analyzer.snapshot_utils import load_replay_checkpoint_files, save_replay_checkpoint_files
from wirtschaft_analyzer.strategy_signals import (
    SignalEvaluation,
    SignalPolicyConfig,
    StrategyConfig,
    StrategySignalEngine,
    load_strategy_config,
)


class MarketForecastPipeline:
    """
    EN: Closed-loop orchestrator supporting disk SQLite, :memory: RAM mode, and checkpoint snapshots.
    DE: Geschlossener Orchestrator mit Datei-SQLite, :memory:-RAM-Modus und Checkpoint-Snapshots.
    """

    DEFAULT_SYSTEM1_SKILL_ID = "sys1_market_signal_skill"

    def __init__(
        self,
        instruments: List[InstrumentConfig],
        data_dir: Path | str = "data",
        default_horizon_seconds: int = 3600,
        enable_semantic_predictor: bool = True,
        enable_calibration: bool = True,
        enable_self_healing: bool = True,
        strategy_config: Optional[StrategyConfig] = None,
        strategy_config_path: Optional[Path | str] = None,
        in_memory: bool = False,
    ) -> None:
        self.instruments = instruments
        self.in_memory = bool(in_memory)
        self.data_dir = Path(data_dir)
        if not self.in_memory:
            self.data_dir.mkdir(parents=True, exist_ok=True)
        self.strategy_config_path = Path(strategy_config_path) if strategy_config_path is not None else None
        self.strategy_config = strategy_config or load_strategy_config(self.strategy_config_path)
        self.signal_engine = StrategySignalEngine(config=self.strategy_config)
        self.default_horizon_seconds = default_horizon_seconds
        self.enable_calibration = enable_calibration
        self.enable_self_healing = enable_self_healing

        graph_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "temporal_graph.db")
        alias_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "alias_memory.db")
        hyp_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "hypotheses.db")
        ver_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "verification.db")
        journal_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "decision_journal.db")

        self.graph = TemporalEventGraph(graph_db)
        self.alias_store = AliasMemoryStore(alias_db)
        self.resolver = NeuroSymbolicEntityResolver(alias_store=self.alias_store)
        self.hypothesis_store = HypothesisStore(hyp_db)
        self.evaluator = HypothesisEvaluator(graph=self.graph, hypothesis_store=self.hypothesis_store, db_path=ver_db)
        self.journal = DecisionJournalStore(journal_db)
        retro_sub = str((self.strategy_config.raw.get("retrospective") or {}).get("reports_subdir", "retrospectives"))
        self.retrospective = MonthlyRetrospectiveAnalyzer(journal=self.journal, reports_dir=self.data_dir / retro_sub)
        self.rule_synthesizer = System2RuleSynthesizer(
            base_config=self.strategy_config, artifacts_dir=self.data_dir / "synthesized_rules"
        )
        self.skill_registry = VersionedSkillRegistry(self.data_dir / "skill_registry")
        self.skill_evolution = SkillEvolutionEngine(
            registry=self.skill_registry, default_skill_id=self.DEFAULT_SYSTEM1_SKILL_ID
        )
        self.calibrator = ProbabilityCalibrator(min_samples=3, learning_rate=0.35)
        self.root_cause = RootCauseAnalyzer()
        self.self_healing = FeedSelfHealingService() if enable_self_healing else None
        self.semantic_predictor = DeepSeekSemanticPredictor() if enable_semantic_predictor else None
        sem_fn = self.semantic_predictor.predict_semantic if (self.semantic_predictor and self.semantic_predictor.api_key) else None
        self.predictor = NeuroSymbolicPredictor(
            graph=self.graph,
            hypothesis_store=self.hypothesis_store,
            symbolic_rules=[sentiment_momentum_rule],
            semantic_forecaster=sem_fn,
        )
        self.loop_orchestrator = ClosedLoopOrchestrator(
            graph=self.graph, predictor=self.predictor, evaluator=self.evaluator, root_cause_analyzer=self.root_cause
        )

        self._ticker_to_canonical: Dict[str, str] = {}
        self._canonical_to_ticker: Dict[str, str] = {}
        self._latest_price_by_ticker: Dict[str, float] = {}
        self._fallback_used_by_ticker: Dict[str, Dict[str, bool]] = {}
        self._cached_fallback_urls: Dict[Tuple[str, str], str] = {}
        self._ticker_news_index: Dict[str, List[Tuple[datetime, str]]] = {}
        self._indexed_news_cids: Set[str] = set()
        self._news_index_populated: bool = False

        self.feed_collector = MarketFeedCollector(
            instruments=self.instruments, graph=self.graph, resolver=self.resolver,
            self_healing=self.self_healing, enable_self_healing=self.enable_self_healing,
            ticker_to_canonical=self._ticker_to_canonical, canonical_to_ticker=self._canonical_to_ticker,
            latest_price_by_ticker=self._latest_price_by_ticker, fallback_used_by_ticker=self._fallback_used_by_ticker,
            cached_fallback_urls=self._cached_fallback_urls,
        )
        self.reconciler = SkillReconciliationManager(
            graph=self.graph, journal=self.journal, skill_registry=self.skill_registry,
            skill_evolution=self.skill_evolution, signal_engine=self.signal_engine,
            default_skill_id=self.DEFAULT_SYSTEM1_SKILL_ID, canonical_to_ticker=self._canonical_to_ticker,
            latest_price_by_ticker=self._latest_price_by_ticker, fallback_used_by_ticker=self._fallback_used_by_ticker,
            cached_fallback_urls=self._cached_fallback_urls,
        )
        self.last_signals = self.reconciler.last_signals
        self.last_rule_synthesis: Optional[RuleSynthesisResult] = None

    @property
    def last_diagnostics(self) -> List[FeedDiagnostic]:
        return self.feed_collector.last_diagnostics

    @last_diagnostics.setter
    def last_diagnostics(self, value: List[FeedDiagnostic]) -> None:
        self.feed_collector.last_diagnostics = value

    @property
    def last_healing_reports(self) -> List[Dict[str, Any]]:
        return self.feed_collector.last_healing_reports

    @last_healing_reports.setter
    def last_healing_reports(self, value: List[Dict[str, Any]]) -> None:
        self.feed_collector.last_healing_reports = value

    @property
    def last_evolution_outcome(self) -> Optional[EvolutionSynthesisOutcome]:
        return self.reconciler.last_evolution_outcome

    @last_evolution_outcome.setter
    def last_evolution_outcome(self, value: Optional[EvolutionSynthesisOutcome]) -> None:
        self.reconciler.last_evolution_outcome = value

    @classmethod
    def from_config_file(
        cls,
        config_path: Path | str,
        data_dir: Path | str = "data",
        enable_semantic_predictor: Optional[bool] = None,
        enable_calibration: Optional[bool] = None,
        enable_self_healing: Optional[bool] = None,
        strategy_config_path: Optional[Path | str] = None,
        in_memory: bool = False,
    ) -> "MarketForecastPipeline":
        resolved_strat_path = strategy_config_path or Path("config/strategy_and_retrospective.json")
        strat_cfg = load_strategy_config(resolved_strat_path)
        forecast_cfg = strat_cfg.raw.get("forecasting") if isinstance(strat_cfg.raw.get("forecasting"), dict) else {}
        calib_cfg = strat_cfg.raw.get("calibration") if isinstance(strat_cfg.raw.get("calibration"), dict) else {}
        heal_cfg = strat_cfg.raw.get("self_healing") if isinstance(strat_cfg.raw.get("self_healing"), dict) else {}

        raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
        items = [InstrumentConfig.model_validate(item) for item in raw.get("instruments", [])]
        horizon = int(raw.get("default_horizon_seconds") or forecast_cfg.get("default_horizon_seconds") or 3600)
        use_sem = bool(forecast_cfg.get("enable_semantic_predictor", True)) if enable_semantic_predictor is None else enable_semantic_predictor
        use_cal = bool(calib_cfg.get("enabled", True)) if enable_calibration is None else enable_calibration
        use_heal = bool(heal_cfg.get("enabled", True)) if enable_self_healing is None else enable_self_healing

        pipe = cls(
            instruments=items, data_dir=data_dir, default_horizon_seconds=horizon,
            enable_semantic_predictor=use_sem, enable_calibration=use_cal, enable_self_healing=use_heal,
            strategy_config=strat_cfg, strategy_config_path=resolved_strat_path, in_memory=in_memory,
        )
        pipe.calibrator = ProbabilityCalibrator(
            min_samples=int(calib_cfg.get("min_samples", 3)), learning_rate=float(calib_cfg.get("learning_rate", 0.35))
        )
        return pipe

    def _snapshot_stores(self, extra_stores: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        stores: Dict[str, Any] = {
            "temporal_graph": self.graph,
            "alias_memory": self.alias_store,
            "hypotheses": self.hypothesis_store,
            "verification": self.evaluator,
            "decision_journal": self.journal,
        }
        if extra_stores:
            stores.update(extra_stores)
        return stores

    def save_checkpoint_snapshot(
        self, snapshot_dir: Path, *, meta: Dict[str, Any], extra_stores: Optional[Dict[str, Any]] = None
    ) -> None:
        save_replay_checkpoint_files(
            snapshot_dir=snapshot_dir, stores=self._snapshot_stores(extra_stores), meta=meta
        )

    def restore_checkpoint_snapshot(
        self, snapshot_dir: Path, *, extra_stores: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        meta = load_replay_checkpoint_files(snapshot_dir=snapshot_dir, stores=self._snapshot_stores(extra_stores))
        if meta is not None:
            self.rebuild_news_index_from_graph()
        return meta

    def rebuild_news_index_from_graph(self) -> None:
        self._ticker_news_index.clear()
        self._indexed_news_cids.clear()
        for node in self.graph.list_nodes():
            attrs = node.attributes if isinstance(node.attributes, dict) else {}
            if "sentiment_score" not in attrs:
                continue
            tkr = str(attrs.get("matched_ticker") or attrs.get("ticker") or "").strip().upper()
            raw_pub = attrs.get("published_at")
            if tkr and isinstance(raw_pub, str) and raw_pub.strip():
                try:
                    self.register_news_index(tkr, datetime.fromisoformat(raw_pub.strip()), node.canonical_id)
                except ValueError:
                    continue

    def register_news_index(self, ticker: str, published_at: datetime, canonical_id: str) -> None:
        t_up = str(ticker or "").strip().upper()
        if not t_up or not canonical_id:
            return
        self._news_index_populated = True
        dedup_key = f"{t_up}:{canonical_id}"
        if dedup_key in self._indexed_news_cids:
            return
        self._indexed_news_cids.add(dedup_key)
        ts_utc = published_at.astimezone(timezone.utc) if published_at.tzinfo else published_at.replace(tzinfo=timezone.utc)
        self._ticker_news_index.setdefault(t_up, []).append((ts_utc, canonical_id))

    def register_system1_skill(self, **kwargs: Any) -> SkillVersionRecord:
        return self.reconciler.register_system1_skill(**kwargs)

    def rollback_system1_skill(self, **kwargs: Any) -> SkillVersionRecord:
        return self.reconciler.rollback_system1_skill(**kwargs)

    def reconcile_and_evolve(self, **kwargs: Any) -> Dict[str, Any]:
        return self.reconciler.reconcile_and_evolve(**kwargs)

    def evaluate_signal_with_skill_or_engine(self, **kwargs: Any) -> Tuple[SignalEvaluation, Optional[SkillVersionRecord]]:
        return self.reconciler.evaluate_signal_with_skill_or_engine(**kwargs)

    def sync_calibration(self) -> CalibrationReport:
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

    def _mark_fallback_used(self, ticker: str, feed_kind: str) -> None:
        self.feed_collector.mark_fallback_used(ticker, feed_kind)

    def _get_cached_fallback(self, ticker: str, feed_kind: str) -> Optional[str]:
        return self.feed_collector.get_cached_fallback(ticker, feed_kind)

    def _cache_fallback(self, ticker: str, feed_kind: str, fallback_url: str) -> None:
        self.feed_collector.cache_fallback(ticker, feed_kind, fallback_url)

    async def _fetch_quote_with_fallback_parsers(self, ticker: str, url: str, client: httpx.AsyncClient) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
        return await self.feed_collector.fetch_quote_with_fallback_parsers(ticker, url, client)

    async def _heal_failed_feed(self, inst: InstrumentConfig, kind: str, url: str, diag: FeedDiagnostic, client: Optional[httpx.AsyncClient] = None) -> Optional[Dict[str, Any]]:
        self.feed_collector.self_healing = self.self_healing
        self.feed_collector.enable_self_healing = self.enable_self_healing
        return await self.feed_collector.heal_failed_feed(inst, kind, url, diag, client=client)

    async def ingest_quote(self, tick: QuoteTick) -> str:
        return await self.feed_collector.ingest_quote(tick)

    async def ingest_news(self, event: NewsEvent) -> str:
        cid = await self.feed_collector.ingest_news(event)
        tkr = getattr(event, "matched_ticker", None) or getattr(event, "ticker", None)
        vt = getattr(event, "valid_time", None) or datetime.now(timezone.utc)
        if tkr:
            self.register_news_index(str(tkr), vt, cid)
        return cid

    async def collect_live_cycle(self) -> Dict[str, int]:
        self.feed_collector.self_healing = self.self_healing
        self.feed_collector.enable_self_healing = self.enable_self_healing
        self._news_index_populated = False
        return await self.feed_collector.collect_live_cycle()

    def _select_ticker_news_ids(self, ticker: str, reference_time: datetime, lookback_days: int = 7) -> List[str]:
        t_up = ticker.upper()
        ref_utc = reference_time.astimezone(timezone.utc) if reference_time.tzinfo else reference_time.replace(tzinfo=timezone.utc)
        cutoff = ref_utc - timedelta(days=max(1, int(lookback_days)))
        if self._news_index_populated:
            return [cid for ts, cid in self._ticker_news_index.get(t_up, []) if cutoff <= ts <= ref_utc]

        selected: List[str] = []
        for node in self.graph.list_nodes():
            attrs = node.attributes if isinstance(node.attributes, dict) else {}
            if "sentiment_score" not in attrs:
                continue
            matched = str(attrs.get("matched_ticker") or attrs.get("ticker") or "").strip().upper()
            if matched and matched != t_up:
                continue
            raw_pub = attrs.get("published_at")
            ts: Optional[datetime] = None
            if isinstance(raw_pub, str) and raw_pub.strip():
                try:
                    dt_p = datetime.fromisoformat(raw_pub.strip())
                    ts = dt_p.astimezone(timezone.utc) if dt_p.tzinfo else dt_p.replace(tzinfo=timezone.utc)
                except ValueError:
                    ts = None
            if ts is not None and (ts < cutoff or ts > ref_utc):
                continue
            selected.append(node.canonical_id)
        return selected

    async def generate_hypotheses(self, horizon_seconds: Optional[int] = None, reference_time: Optional[datetime] = None) -> List[Hypothesis]:
        h = int(horizon_seconds or self.default_horizon_seconds)
        ref = reference_time or datetime.now(timezone.utc)
        report = self.sync_calibration()
        created: List[Hypothesis] = []
        pending_decisions: List[Tuple[Hypothesis, float]] = []
        for tkr, cid in self._ticker_to_canonical.items():
            ticker_news_ids = self._select_ticker_news_ids(tkr, ref, lookback_days=7)
            hyp = await self.predictor.predict(
                target_canonical_id=cid, horizon_seconds=h, related_canonical_ids=ticker_news_ids, reference_time=ref, persist=True
            )
            if hyp is not None:
                raw_prob = float(getattr(hyp, "probability", 0.5) or 0.5)
                final_hyp = self._apply_calibration_if_enabled(hyp, report)
                pending_decisions.append((final_hyp, raw_prob))
                created.append(final_hyp)
        if pending_decisions:
            self.reconciler.log_hypothesis_decisions_batch(
                items=pending_decisions,
                report=report,
                horizon_seconds=h,
                decided_at=ref,
            )
        return created

    async def run_closed_loop(self, horizon_seconds: Optional[int] = None, reference_time: Optional[datetime] = None, emit_new_hypotheses: bool = True) -> ClosedLoopCycleResult:
        h = int(horizon_seconds or self.default_horizon_seconds)
        ref = reference_time or datetime.now(timezone.utc)
        report = self.sync_calibration()
        news_ids: List[str] = []
        for tkr in self._ticker_to_canonical:
            news_ids.extend(self._select_ticker_news_ids(tkr, ref, lookback_days=7))
        result = await self.loop_orchestrator.run_cycle(
            target_canonical_ids=list(self._ticker_to_canonical.values()),
            horizon_seconds=h, related_canonical_ids=news_ids, reference_time=ref, emit_new_hypotheses=emit_new_hypotheses,
        )
        if result.generated_hypotheses:
            calibrated_list: List[Hypothesis] = []
            pending_decisions: List[Tuple[Hypothesis, float]] = []
            for h_item in result.generated_hypotheses:
                raw_prob = float(getattr(h_item, "probability", 0.5) or 0.5)
                cal_item = self._apply_calibration_if_enabled(h_item, report)
                pending_decisions.append((cal_item, raw_prob))
                calibrated_list.append(cal_item)
            self.reconciler.log_hypothesis_decisions_batch(
                items=pending_decisions,
                report=report,
                horizon_seconds=h,
                decided_at=ref,
            )
            result = result.model_copy(update={"generated_hypotheses": calibrated_list})
        return result

    def verify_and_diagnose(self, reference_time: Optional[datetime] = None) -> Tuple[EvaluationSummary, List[HealingDirective]]:
        now = reference_time or datetime.now(timezone.utc)
        summary = self.evaluator.evaluate_due(reference_time=now)
        self.sync_calibration()
        directives: List[HealingDirective] = []
        for rec in summary.records:
            hyp_id = str(getattr(rec, "hypothesis_id", ""))
            hyp = self.hypothesis_store.get(hyp_id) if hyp_id else None
            cid = str(getattr(rec, "target_canonical_id", "") or (getattr(hyp, "target_canonical_id", "") if hyp else ""))
            node = self.graph.get_node(cid) if cid else None
            directive: Optional[HealingDirective] = None
            if hyp is not None:
                directive = self.root_cause.diagnose(hypothesis=hyp, record=rec, node=node, reference_time=now)
                directives.append(directive)
            actual_px = getattr(rec, "actual_value", None)
            if actual_px is None and node and isinstance(node.attributes, dict):
                actual_px = node.attributes.get("price")
            if actual_px is not None and hyp_id:
                self.journal.record_outcome(
                    hypothesis_id=hyp_id, actual_price=float(actual_px),
                    actual_direction=str(getattr(rec, "actual_direction", "") or "") or None,
                    actual_delta_pct=float(getattr(rec, "actual_delta_pct")) if getattr(rec, "actual_delta_pct", None) is not None else None,
                    direction_correct=bool(getattr(rec, "direction_correct")) if getattr(rec, "direction_correct", None) is not None else None,
                    brier_score=float(getattr(rec, "brier_score")) if getattr(rec, "brier_score", None) is not None else None,
                    absolute_error=float(getattr(rec, "absolute_error")) if getattr(rec, "absolute_error", None) is not None else None,
                    root_cause=str(getattr(directive, "cause", None) or getattr(rec, "root_cause", "NONE") or "NONE"),
                    healing_action=str(getattr(directive, "action", None) or "NO_ACTION"),
                    diagnostic_notes=str(getattr(directive, "notes", "") or "") or None,
                    verified_at=now,
                )
        return summary, directives

    def run_monthly_retrospective(self, days: int = 30, end_time: Optional[datetime] = None, write_files: bool = True) -> MonthlyRetrospectiveReport:
        return self.retrospective.analyze_period(days=days, end_time=end_time, write_files=write_files)

    def synthesize_system1_rule(
        self, *, days: int = 30, report: Optional[MonthlyRetrospectiveReport] = None,
        rule_id: str = "sys1_adaptive_sentiment_policy", rule_version: str = "1.1.0",
        write_artifact: bool = True, persist_config_path: Optional[Path | str] = None, apply_to_pipeline: bool = True,
    ) -> RuleSynthesisResult:
        retro_report = report or self.run_monthly_retrospective(days=days, write_files=False)
        self.rule_synthesizer.base_config = self.strategy_config
        synthesis = self.rule_synthesizer.synthesize_from_report(retro_report, rule_id=rule_id, rule_version=rule_version, write_artifact=write_artifact)
        if persist_config_path is not None:
            target_cfg_path = Path(persist_config_path)
            target_cfg_path.parent.mkdir(parents=True, exist_ok=True)
            target_cfg_path.write_text(json.dumps(synthesis.updated_config, indent=2, ensure_ascii=False), encoding="utf-8")
        if apply_to_pipeline:
            pol_raw = synthesis.updated_config.get("signal_policy") if isinstance(synthesis.updated_config.get("signal_policy"), dict) else {}
            fc_raw = synthesis.updated_config.get("forecasting") if isinstance(synthesis.updated_config.get("forecasting"), dict) else {}
            min_hl = pol_raw.get("min_matched_headlines", fc_raw.get("min_matched_headlines_for_directional", 3))
            updated_policy = SignalPolicyConfig(
                min_calibrated_probability=float(pol_raw.get("min_calibrated_probability", 0.60)),
                min_buy_delta_pct=float(pol_raw.get("min_buy_delta_pct", 0.50)),
                max_sell_delta_pct=float(pol_raw.get("max_sell_delta_pct", -0.50)),
                min_matched_headlines=int(min_hl),
                allow_fallback_assisted_signals=bool(pol_raw.get("allow_fallback_assisted_signals", True)),
                hold_on_stale_data=bool(pol_raw.get("hold_on_stale_data", True)),
                hold_on_low_headline_count=bool(pol_raw.get("hold_on_low_headline_count", True)),
            )
            self.strategy_config = StrategyConfig(
                version=str(synthesis.updated_config.get("version", self.strategy_config.version)),
                release_date=str(synthesis.updated_config.get("release_date", self.strategy_config.release_date)),
                author=str(synthesis.updated_config.get("author", self.strategy_config.author)),
                signal_policy=updated_policy,
                raw=synthesis.updated_config,
            )
            self.signal_engine = StrategySignalEngine(config=self.strategy_config)
            self.reconciler.signal_engine = self.signal_engine
        self.last_rule_synthesis = synthesis
        return synthesis

    def close(self) -> None:
        self.graph.close()
        self.alias_store.close()
        self.hypothesis_store.close()
        self.evaluator.close()
        self.journal.close()
