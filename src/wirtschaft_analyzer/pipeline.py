# File: src/wirtschaft_analyzer/pipeline.py
# Version: 0.3.5 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Closed-loop market pipeline with reconcile_and_evolve() comparing prior signals against today's prices/news and evolving System 1 skills.
# DE: Geschlossene Markt-Pipeline mit reconcile_and_evolve() zum Abgleich früherer Signale mit aktuellen Kursen/News und Skill-Evolution.

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import httpx

from pycognition.prediction import DeepSeekSemanticPredictor
from pycognition.prediction.hypothesis import Hypothesis, HypothesisStore
from pycognition.prediction.predictor import NeuroSymbolicPredictor
from pycognition.skill_evolution import EvolutionSynthesisOutcome, MismatchObservation, SkillEvolutionEngine
from pycognition.skill_versioning import SkillVersionRecord, VersionedSkillRegistry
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
from wirtschaft_analyzer.journal import DecisionJournalStore, _parse_dt
from wirtschaft_analyzer.models import FeedDiagnostic, InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.retrospective import MonthlyRetrospectiveAnalyzer, MonthlyRetrospectiveReport
from wirtschaft_analyzer.rule_synthesizer import RuleSynthesisResult, System2RuleSynthesizer
from wirtschaft_analyzer.rules import sentiment_momentum_rule
from wirtschaft_analyzer.strategy_signals import (
    ActionSignal,
    SignalEvaluation,
    SignalPolicyConfig,
    StrategyConfig,
    StrategySignalEngine,
    load_strategy_config,
)


class MarketForecastPipeline:
    """
    EN: Closed-loop testbed orchestrating entity resolution, bitemporal graph ingestion,
        System 1/2 neuro-symbolic prediction, probability calibration, cached feed self-healing,
        BUY/SELL/HOLD signal evaluation, versioned System 1 skills with rollback and evolution,
        decision journaling, due verification, retrospectives, and System 2 rule synthesis.
    DE: Geschlossenes Testbed für Entitätsauflösung, bitemporale Graphenaufnahme,
        System-1/2-Prognose, Wahrscheinlichkeitskalibrierung, gecachten Feed-Self-Healing,
        BUY/SELL/HOLD-Signale, versionierte System-1-Skills inkl. Rollback und Evolution,
        Entscheidungsjournal, Verifikation, Retrospektiven und System-2-Regelsynthese.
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
    ) -> None:
        self.instruments = instruments
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.strategy_config_path = Path(strategy_config_path) if strategy_config_path is not None else None
        self.strategy_config = strategy_config or load_strategy_config(self.strategy_config_path)
        self.signal_engine = StrategySignalEngine(config=self.strategy_config)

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
        self.journal = DecisionJournalStore(self.data_dir / "decision_journal.db")
        self.retrospective = MonthlyRetrospectiveAnalyzer(
            journal=self.journal,
            reports_dir=self.data_dir / str(
                (self.strategy_config.raw.get("retrospective") or {}).get("reports_subdir", "retrospectives")
            ),
        )
        self.rule_synthesizer = System2RuleSynthesizer(
            base_config=self.strategy_config,
            artifacts_dir=self.data_dir / "synthesized_rules",
        )
        self.skill_registry = VersionedSkillRegistry(self.data_dir / "skill_registry")
        self.skill_evolution = SkillEvolutionEngine(
            registry=self.skill_registry,
            default_skill_id=self.DEFAULT_SYSTEM1_SKILL_ID,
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
        self._canonical_to_ticker: Dict[str, str] = {}
        self._latest_price_by_ticker: Dict[str, float] = {}
        self._fallback_used_by_ticker: Dict[str, Dict[str, bool]] = {}
        self._cached_fallback_urls: Dict[Tuple[str, str], str] = {}
        self.last_diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports: List[Dict[str, Any]] = []
        self.last_signals: Dict[str, Dict[str, Any]] = {}
        self.last_rule_synthesis: Optional[RuleSynthesisResult] = None
        self.last_evolution_outcome: Optional[EvolutionSynthesisOutcome] = None

    @classmethod
    def from_config_file(
        cls,
        config_path: Path | str,
        data_dir: Path | str = "data",
        enable_semantic_predictor: Optional[bool] = None,
        enable_calibration: Optional[bool] = None,
        enable_self_healing: Optional[bool] = None,
        strategy_config_path: Optional[Path | str] = None,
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
            instruments=items,
            data_dir=data_dir,
            default_horizon_seconds=horizon,
            enable_semantic_predictor=use_sem,
            enable_calibration=use_cal,
            enable_self_healing=use_heal,
            strategy_config=strat_cfg,
            strategy_config_path=resolved_strat_path,
        )
        pipe.calibrator = ProbabilityCalibrator(
            min_samples=int(calib_cfg.get("min_samples", 3)),
            learning_rate=float(calib_cfg.get("learning_rate", 0.35)),
        )
        return pipe

    def register_system1_skill(
        self,
        *,
        version: str,
        source_code: str,
        skill_id: Optional[str] = None,
        entrypoint: str = "run_system1",
        activate_immediately: bool = True,
        retrospective_ref: Optional[str] = None,
        notes: Optional[str] = None,
    ) -> SkillVersionRecord:
        """
        EN: Registers a validated System 1 skill version and optionally activates it.
        DE: Registriert eine AST-geprüfte System-1-Skill-Version und aktiviert sie optional.
        """
        sid = skill_id or self.DEFAULT_SYSTEM1_SKILL_ID
        rec = self.skill_registry.register_candidate(
            skill_id=sid,
            version=version,
            source_code=source_code,
            entrypoint=entrypoint,
            retrospective_ref=retrospective_ref,
            notes=notes,
        )
        if activate_immediately:
            rec = self.skill_registry.activate(sid, version)
        return rec

    def rollback_system1_skill(
        self,
        *,
        skill_id: Optional[str] = None,
        target_version: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> SkillVersionRecord:
        """
        EN: Rolls back a System 1 skill to a prior or specified version.
        DE: Führt ein Rollback eines System-1-Skills auf eine vorherige oder angegebene Version aus.
        """
        sid = skill_id or self.DEFAULT_SYSTEM1_SKILL_ID
        return self.skill_registry.rollback(sid, target_version=target_version, reason=reason)

    def _current_ticker_news_stats(self, ticker: str) -> Tuple[int, Optional[float]]:
        """
        EN: Computes current matched headline count and average sentiment score for `ticker` from graph nodes.
        DE: Berechnet aktuelle Trefferzahl und mittleres Sentiment für `ticker` aus den Graphenknoten.
        """
        t_upper = str(ticker or "").upper()
        base_sym = t_upper.split(".")[0] if "." in t_upper else t_upper
        scores: List[float] = []
        for node in self.graph.list_nodes():
            attrs = node.attributes if isinstance(node.attributes, dict) else {}
            if "sentiment_score" not in attrs:
                continue
            matched = str(attrs.get("matched_ticker") or "").upper()
            headline = str(attrs.get("headline") or getattr(node, "canonical_name", "") or "").upper()
            if (t_upper and (t_upper == matched or t_upper in headline)) or (
                base_sym and (base_sym == matched or base_sym in headline)
            ):
                try:
                    scores.append(float(attrs["sentiment_score"]))
                except (TypeError, ValueError):
                    pass
        if not scores:
            return 0, None
        return len(scores), round(sum(scores) / len(scores), 4)

    def reconcile_and_evolve(
        self,
        *,
        reference_time: Optional[datetime] = None,
        next_skill_version: str = "1.1.0",
        evolve_on_mismatch: bool = True,
        activate_if_improved: bool = True,
        rollback_on_regression: bool = True,
        skill_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        EN: Reconciles prior/yesterday's decisions against today's prices and news sentiment,
            records verified outcomes, and evolves a System 1 skill when discrepancies occur.
        DE: Gleicht frühere/gestrige Entscheidungen mit heutigen Kursen und News-Sentiment ab,
            protokolliert Ergebnisse und entwickelt bei Abweichungen einen System-1-Skill weiter.
        """
        now = _parse_dt(reference_time) or datetime.now(timezone.utc)
        rows = self.journal.list_decisions_with_outcomes()
        mismatches: List[MismatchObservation] = []
        reconciled_count = 0

        for row in rows:
            ticker = str(row.get("ticker") or "")
            hyp_id = str(row.get("hypothesis_id") or "")
            base_px = float(row.get("baseline_price") or 0.0)
            pred_dir = str(row.get("predicted_direction") or "FLAT").upper()
            pred_delta = float(row.get("predicted_delta_pct") or 0.0)
            cal_prob = float(row.get("calibrated_probability") or 0.5)
            action_sig = str(row.get("action_signal") or "HOLD").upper()
            prev_sent = row.get("avg_sentiment_score")
            prev_sent_f = float(prev_sent) if prev_sent is not None else None

            curr_px = self._latest_price_by_ticker.get(ticker)
            if curr_px is None and row.get("actual_price") is not None:
                curr_px = float(row["actual_price"])
            if curr_px is None:
                cid = str(row.get("canonical_id") or "")
                node = self.graph.get_node(cid) if cid else None
                if node and isinstance(node.attributes, dict) and node.attributes.get("price") is not None:
                    curr_px = float(node.attributes["price"])

            curr_hl_count, curr_sent = self._current_ticker_news_stats(ticker)
            hl_for_obs = curr_hl_count if curr_hl_count > 0 else int(row.get("matched_headlines_count") or 0)
            used_fb = bool(row.get("used_fallback_quote")) or bool(row.get("used_fallback_news"))

            if curr_px is not None and base_px > 0:
                actual_delta = ((curr_px - base_px) / base_px) * 100.0
                if actual_delta > 0.15:
                    actual_dir = "UP"
                elif actual_delta < -0.15:
                    actual_dir = "DOWN"
                else:
                    actual_dir = "FLAT"

                if pred_dir == "UP":
                    is_ok = actual_delta > 0.0
                elif pred_dir == "DOWN":
                    is_ok = actual_delta < 0.0
                else:
                    is_ok = actual_dir == "FLAT"

                if row.get("direction_correct") is None and hyp_id:
                    self.journal.record_outcome(
                        hypothesis_id=hyp_id,
                        actual_price=curr_px,
                        actual_direction=actual_dir,
                        actual_delta_pct=round(actual_delta, 4),
                        direction_correct=is_ok,
                        brier_score=round((cal_prob - (1.0 if is_ok else 0.0)) ** 2, 4),
                        absolute_error=round(abs(float(row.get("predicted_price") or base_px) - curr_px), 4),
                        root_cause="NONE" if is_ok else "DIRECTION_MISMATCH",
                        healing_action="NO_ACTION" if is_ok else "EVOLVE_SYSTEM1_SKILL",
                        diagnostic_notes="Reconciled against latest observed quote and news sentiment.",
                        verified_at=now,
                    )
                reconciled_count += 1

                if not is_ok:
                    mismatches.append(
                        MismatchObservation(
                            record_id=str(row.get("decision_id") or hyp_id),
                            subject_id=ticker,
                            predicted_direction=pred_dir,
                            actual_direction=actual_dir,
                            action_signal=action_sig,
                            predicted_delta_pct=pred_delta,
                            actual_delta_pct=round(actual_delta, 4),
                            calibrated_probability=cal_prob,
                            matched_headlines_count=hl_for_obs,
                            prev_sentiment_score=prev_sent_f,
                            curr_sentiment_score=curr_sent,
                            used_fallback=used_fb,
                            extra_context={
                                "baseline_price": base_px,
                                "current_price": curr_px,
                                "decided_at": row.get("decided_at"),
                            },
                        )
                    )

        evolution_outcome: Optional[EvolutionSynthesisOutcome] = None
        if evolve_on_mismatch and mismatches:
            evolution_outcome = self.skill_evolution.evolve_skill(
                observations=mismatches,
                version=next_skill_version,
                skill_id=skill_id or self.DEFAULT_SYSTEM1_SKILL_ID,
                activate_if_improved=activate_if_improved,
                rollback_on_regression=rollback_on_regression,
                retrospective_ref=f"reconcile_{now.strftime('%Y_%m_%d')}",
            )
            self.last_evolution_outcome = evolution_outcome

        return {
            "reconciled_count": reconciled_count,
            "mismatch_count": len(mismatches),
            "mismatches": [m.model_dump() for m in mismatches],
            "evolution": evolution_outcome.model_dump() if evolution_outcome is not None else None,
        }

    def evaluate_signal_with_skill_or_engine(
        self,
        *,
        direction: str,
        predicted_delta_pct: float,
        calibrated_probability: float,
        matched_headlines_count: int = 0,
        used_fallback: bool = False,
        stale_data: bool = False,
        ticker: Optional[str] = None,
        avg_sentiment_score: Optional[float] = None,
        skill_id: Optional[str] = None,
    ) -> Tuple[SignalEvaluation, Optional[SkillVersionRecord]]:
        """
        EN: Evaluates BUY/SELL/HOLD using the active versioned System 1 skill when available,
            falling back safely to StrategySignalEngine on missing or failing skills.
        DE: Bewertet BUY/SELL/HOLD über den aktiven versionierten System-1-Skill mit sicherem
            Fallback auf StrategySignalEngine bei fehlendem oder fehlerhaftem Skill.
        """
        sid = skill_id or self.DEFAULT_SYSTEM1_SKILL_ID
        base_eval = self.signal_engine.evaluate(
            direction=direction,
            predicted_delta_pct=predicted_delta_pct,
            calibrated_probability=calibrated_probability,
            matched_headlines_count=matched_headlines_count,
            used_fallback=used_fallback,
            stale_data=stale_data,
            ticker=ticker,
        )
        active_skill = self.skill_registry.get_active(sid)
        if active_skill is None:
            return base_eval, None

        _, curr_sent = self._current_ticker_news_stats(ticker or "")
        ctx: Dict[str, Any] = {
            "ticker": ticker,
            "direction": str(direction or "FLAT").upper(),
            "predicted_delta_pct": float(predicted_delta_pct),
            "calibrated_probability": float(calibrated_probability),
            "matched_headlines_count": int(matched_headlines_count),
            "used_fallback": bool(used_fallback),
            "stale_data": bool(stale_data),
            "prev_sentiment_score": avg_sentiment_score,
            "curr_sentiment_score": curr_sent if curr_sent is not None else avg_sentiment_score,
            "avg_sentiment_score": avg_sentiment_score,
            "default_signal": base_eval.signal.value,
            "thresholds": base_eval.thresholds_used,
        }
        try:
            fn = self.skill_registry.load_active_callable(sid)
            raw_out = fn(ctx)
            if isinstance(raw_out, dict):
                sig_val = str(raw_out.get("signal") or base_eval.signal.value).upper()
                reason_val = str(raw_out.get("reason") or base_eval.reason)
            else:
                sig_val = str(raw_out or base_eval.signal.value).upper()
                reason_val = (
                    f"EN: Skill {sid}@{active_skill.version} emitted {sig_val}. "
                    f"DE: Skill {sid}@{active_skill.version} lieferte {sig_val}."
                )
            action = ActionSignal(sig_val) if sig_val in {s.value for s in ActionSignal} else base_eval.signal
            return (
                base_eval.model_copy(update={"signal": action, "reason": reason_val}),
                active_skill,
            )
        except Exception as exc:
            fallback_reason = (
                f"{base_eval.reason} | EN: Skill {sid}@{active_skill.version} fallback ({exc}). "
                f"DE: Skill-{sid}@{active_skill.version}-Fallback ({exc})."
            )
            return base_eval.model_copy(update={"reason": fallback_reason}), active_skill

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

    def _mark_fallback_used(self, ticker: str, feed_kind: str) -> None:
        entry = self._fallback_used_by_ticker.setdefault(ticker, {"quote": False, "news_rss": False})
        entry[feed_kind] = True

    def _log_hypothesis_decision(
        self,
        hyp: Hypothesis,
        raw_prob: float,
        report: CalibrationReport,
        horizon_seconds: int,
        decided_at: datetime,
    ) -> None:
        cid = str(getattr(hyp, "target_canonical_id", "") or "")
        ticker = self._canonical_to_ticker.get(cid) or cid
        meta = dict(getattr(hyp, "metadata", None) or {})
        src = str(meta.get("source") or getattr(hyp, "source", "") or "neuro_symbolic")
        mode = "system2_semantic" if "semantic" in src.lower() or "deepseek" in src.lower() else "system1_symbolic"

        baseline = float(
            getattr(hyp, "baseline_value", None)
            or meta.get("baseline_price")
            or self._latest_price_by_ticker.get(ticker, 0.0)
            or 0.0
        )
        direction_obj = getattr(hyp, "direction", "FLAT")
        pred_dir = str(getattr(direction_obj, "value", direction_obj) or "FLAT").upper()
        delta_pct = float(getattr(hyp, "predicted_delta_pct", 0.0) or 0.0)
        cal_prob = float(getattr(hyp, "probability", raw_prob) or raw_prob)
        bias_applied = float(getattr(report, "bias_offset", 0.0) or 0.0)
        matched_hl = int(meta.get("target_matched_headlines") or meta.get("matched_headlines") or 0)
        avg_sent = meta.get("avg_sentiment_score")
        fb_flags = self._fallback_used_by_ticker.get(ticker, {})
        used_fb = bool(fb_flags.get("quote", False)) or bool(fb_flags.get("news_rss", False))

        sig_eval, active_skill = self.evaluate_signal_with_skill_or_engine(
            direction=pred_dir,
            predicted_delta_pct=delta_pct,
            calibrated_probability=cal_prob,
            matched_headlines_count=matched_hl,
            used_fallback=used_fb,
            stale_data=False,
            ticker=ticker,
            avg_sentiment_score=float(avg_sent) if avg_sent is not None else None,
        )
        skill_meta = (
            {"skill_id": active_skill.skill_id, "skill_version": active_skill.version, "sha256": active_skill.sha256}
            if active_skill is not None
            else None
        )
        sig_payload = sig_eval.model_dump()
        if skill_meta:
            sig_payload["skill"] = skill_meta
        self.last_signals[str(getattr(hyp, "hypothesis_id", ""))] = sig_payload

        self.journal.record_decision(
            hypothesis_id=str(getattr(hyp, "hypothesis_id", "")),
            ticker=ticker,
            canonical_id=cid,
            horizon_seconds=horizon_seconds,
            decision_mode=mode,
            model_or_rule_id=src,
            baseline_price=baseline,
            predicted_direction=pred_dir,
            predicted_delta_pct=delta_pct,
            raw_probability=raw_prob,
            calibrated_probability=cal_prob,
            action_signal=sig_eval.signal.value,
            signal_reason=sig_eval.reason,
            calibration_bias_applied=bias_applied,
            matched_headlines_count=matched_hl,
            avg_sentiment_score=float(avg_sent) if avg_sent is not None else None,
            used_fallback_quote=bool(fb_flags.get("quote", False)),
            used_fallback_news=bool(fb_flags.get("news_rss", False)),
            evidence_snapshot={
                "source": src,
                "metadata": meta,
                "signal_evaluation": sig_eval.model_dump(),
                "active_skill": skill_meta,
                "cached_fallback_urls": {
                    f"{k[0]}:{k[1]}": v for k, v in self._cached_fallback_urls.items() if k[0] == ticker
                },
            },
            decided_at=decided_at,
        )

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
        self._canonical_to_ticker[decision.canonical_id] = tick.ticker
        self._latest_price_by_ticker[tick.ticker] = float(tick.price)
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
                self._fallback_used_by_ticker[inst.ticker] = {"quote": False, "news_rss": False}
                tick: Optional[QuoteTick] = None
                primary_diag: Optional[FeedDiagnostic] = None
                cached_quote_url = self._get_cached_fallback(inst.ticker, "quote") if self.enable_self_healing else None

                if cached_quote_url:
                    tick, c_diag = await self._fetch_quote_with_fallback_parsers(
                        inst.ticker, cached_quote_url, client=client
                    )
                    diagnostics.append(c_diag)
                    if tick is not None:
                        self._mark_fallback_used(inst.ticker, "quote")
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
                        self._mark_fallback_used(inst.ticker, "quote")
                        await self.ingest_quote(tick)
                        quotes_ingested += 1

                if tick is None and inst.quote_url and primary_diag is not None and not primary_diag.ok:
                    rep = await self._heal_failed_feed(inst, "quote", inst.quote_url, primary_diag, client=client)
                    fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                    if fb_url:
                        rtick, rdiag = await self._fetch_quote_with_fallback_parsers(inst.ticker, fb_url, client=client)
                        diagnostics.append(rdiag)
                        if rtick is not None:
                            self._mark_fallback_used(inst.ticker, "quote")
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
                            self._mark_fallback_used(inst.ticker, "news_rss")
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
                                self._mark_fallback_used(inst.ticker, "news_rss")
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
        EN: Generates, calibrates, evaluates BUY/SELL/HOLD signals, and journals forecasts.
        DE: Erzeugt, kalibriert, bewertet BUY/SELL/HOLD-Signale und protokolliert Prognosen.
        """
        h = int(horizon_seconds or self.default_horizon_seconds)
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
                raw_prob = float(getattr(hyp, "probability", 0.5) or 0.5)
                final_hyp = self._apply_calibration_if_enabled(hyp, report)
                self._log_hypothesis_decision(
                    hyp=final_hyp,
                    raw_prob=raw_prob,
                    report=report,
                    horizon_seconds=h,
                    decided_at=ref,
                )
                created.append(final_hyp)
        return created

    async def run_closed_loop(
        self,
        horizon_seconds: Optional[int] = None,
        reference_time: Optional[datetime] = None,
        emit_new_hypotheses: bool = True,
    ) -> ClosedLoopCycleResult:
        """
        EN: Executes a full PyCognition ClosedLoopOrchestrator cycle with calibration, signals, and journaling.
        DE: Führt einen vollständigen PyCognition-ClosedLoopOrchestrator-Zyklus mit Kalibrierung, Signalen und Journal aus.
        """
        h = int(horizon_seconds or self.default_horizon_seconds)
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
            calibrated_list: List[Hypothesis] = []
            for h_item in result.generated_hypotheses:
                raw_prob = float(getattr(h_item, "probability", 0.5) or 0.5)
                cal_item = self._apply_calibration_if_enabled(h_item, report)
                self._log_hypothesis_decision(
                    hyp=cal_item,
                    raw_prob=raw_prob,
                    report=report,
                    horizon_seconds=h,
                    decided_at=ref,
                )
                calibrated_list.append(cal_item)
            result = result.model_copy(update={"generated_hypotheses": calibrated_list})
        return result

    def verify_and_diagnose(
        self,
        reference_time: Optional[datetime] = None,
    ) -> Tuple[EvaluationSummary, List[HealingDirective]]:
        """
        EN: Evaluates due hypotheses against actual graph observations, journals outcomes,
            and emits root-cause healing directives.
        DE: Prüft fällige Hypothesen gegen aktuelle Graphenwerte, protokolliert Ergebnisse
            im Journal und erstellt Healing-Direktiven.
        """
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
                    hypothesis_id=hyp_id,
                    actual_price=float(actual_px),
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

    def run_monthly_retrospective(
        self,
        days: int = 30,
        end_time: Optional[datetime] = None,
        write_files: bool = True,
    ) -> MonthlyRetrospectiveReport:
        """
        EN: Generates a monthly retrospective report from the decision journal and optionally saves JSON/MD files.
        DE: Erstellt einen monatlichen Retrospektivbericht aus dem Entscheidungsjournal und speichert JSON/MD.
        """
        return self.retrospective.analyze_period(days=days, end_time=end_time, write_files=write_files)

    def synthesize_system1_rule(
        self,
        *,
        days: int = 30,
        report: Optional[MonthlyRetrospectiveReport] = None,
        rule_id: str = "sys1_adaptive_sentiment_policy",
        rule_version: str = "1.1.0",
        write_artifact: bool = True,
        persist_config_path: Optional[Path | str] = None,
        apply_to_pipeline: bool = True,
    ) -> RuleSynthesisResult:
        """
        EN: Synthesizes a System 1 rule specification from a retrospective report, optionally
            persists the updated strategy config JSON, and refreshes active pipeline components.
        DE: Synthetisiert aus einem Retrospektivbericht eine System-1-Regelspezifikation,
            speichert optional die Strategie-Config und aktualisiert aktive Pipeline-Komponenten.
        """
        retro_report = report or self.run_monthly_retrospective(days=days, write_files=False)
        self.rule_synthesizer.base_config = self.strategy_config
        synthesis = self.rule_synthesizer.synthesize_from_report(
            retro_report,
            rule_id=rule_id,
            rule_version=rule_version,
            write_artifact=write_artifact,
        )

        target_cfg_path: Optional[Path] = None
        if persist_config_path is not None:
            target_cfg_path = Path(persist_config_path)

        if target_cfg_path is not None:
            target_cfg_path.parent.mkdir(parents=True, exist_ok=True)
            target_cfg_path.write_text(
                json.dumps(synthesis.updated_config, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )

        if apply_to_pipeline:
            pol_raw = (
                synthesis.updated_config.get("signal_policy")
                if isinstance(synthesis.updated_config.get("signal_policy"), dict)
                else {}
            )
            forecast_raw = (
                synthesis.updated_config.get("forecasting")
                if isinstance(synthesis.updated_config.get("forecasting"), dict)
                else {}
            )
            min_hl = pol_raw.get("min_matched_headlines", forecast_raw.get("min_matched_headlines_for_directional", 3))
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

            calib_raw = (
                synthesis.updated_config.get("calibration")
                if isinstance(synthesis.updated_config.get("calibration"), dict)
                else {}
            )
            self.calibrator.min_samples = int(calib_raw.get("min_samples", self.calibrator.min_samples))
            self.calibrator.learning_rate = float(calib_raw.get("learning_rate", self.calibrator.learning_rate))

        self.last_rule_synthesis = synthesis
        return synthesis

    def close(self) -> None:
        self.graph.close()
        self.alias_store.close()
        self.hypothesis_store.close()
        self.evaluator.close()
        self.journal.close()
