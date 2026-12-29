# File: src/wirtschaft_analyzer/reconciliation_engine.py
# Version: 0.6.2 | Release Date: 2026-12-29
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: System 1 skill execution, rollback, Top-K cross-sectional ranking, decision journaling,
#     and reconciliation with v0.6.2 block_fallback drift sync, boundary-safe ticker news
#     matching, and per-cycle news stats caching.
# DE: System-1-Skill-Ausfuehrung, Rollback, Top-K-Querschnitts-Ranking, Entscheidungsjournal
#     und Abgleich mit v0.6.2-block_fallback-Sync, trennscharfem Ticker-Matching und
#     Zyklus-Cache fuer News-Statistiken.

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pycognition.prediction.hypothesis import Hypothesis
from pycognition.skill_evolution import EvolutionSynthesisOutcome, MismatchObservation, SkillEvolutionEngine
from pycognition.skill_versioning import SkillVersionRecord, VersionedSkillRegistry
from pycognition.temporal.graph import TemporalEventGraph
from pycognition.verification import CalibrationReport

from wirtschaft_analyzer.journal import DecisionJournalStore, _parse_dt
from wirtschaft_analyzer.rule_synthesizer import (
    RuleSynthesizer,
    extract_block_fallback_from_skill_code,
    extract_min_prob_from_skill_code,
)
from wirtschaft_analyzer.strategy_signals import ActionSignal, SignalEvaluation, StrategySignalEngine

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-29"

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "SkillReconciliationManager",
]


class SkillReconciliationManager:
    """
    EN: Manages System 1 versioned skill execution/rollback, BUY/SELL/HOLD evaluation,
        cross-sectional Top-K signal filtering, decision journaling, and reconciliation.
    DE: Verwaltet System-1-Skill-Ausfuehrung/-Rollback, BUY/SELL/HOLD-Bewertung,
        Top-K-Signalfilterung, Entscheidungsjournal und Abgleich.
    """

    def __init__(
        self,
        *,
        graph: TemporalEventGraph,
        journal: DecisionJournalStore,
        skill_registry: VersionedSkillRegistry,
        skill_evolution: SkillEvolutionEngine,
        signal_engine: StrategySignalEngine,
        rule_synthesizer: Optional[RuleSynthesizer] = None,
        default_skill_id: str = "sys1_market_signal_skill",
        canonical_to_ticker: Optional[Dict[str, str]] = None,
        latest_price_by_ticker: Optional[Dict[str, float]] = None,
        fallback_used_by_ticker: Optional[Dict[str, Dict[str, bool]]] = None,
        cached_fallback_urls: Optional[Dict[Tuple[str, str], str]] = None,
    ) -> None:
        self.graph = graph
        self.journal = journal
        self.skill_registry = skill_registry
        self.skill_evolution = skill_evolution
        self.signal_engine = signal_engine
        self.rule_synthesizer = rule_synthesizer or RuleSynthesizer(base_config=signal_engine.config)
        self.default_skill_id = default_skill_id

        self.canonical_to_ticker = canonical_to_ticker if canonical_to_ticker is not None else {}
        self.latest_price_by_ticker = latest_price_by_ticker if latest_price_by_ticker is not None else {}
        self.fallback_used_by_ticker = fallback_used_by_ticker if fallback_used_by_ticker is not None else {}
        self.cached_fallback_urls = cached_fallback_urls if cached_fallback_urls is not None else {}

        self.last_signals: Dict[str, Dict[str, Any]] = {}
        self.last_evolution_outcome: Optional[EvolutionSynthesisOutcome] = None

    def _is_skill_evolution_frozen(self) -> bool:
        raw_cfg = self.signal_engine.config.raw if isinstance(self.signal_engine.config.raw, dict) else {}
        if "freeze_skill_evolution" in raw_cfg:
            return bool(raw_cfg.get("freeze_skill_evolution"))
        for section_key in ("forecasting", "threshold_adaptation"):
            sec = raw_cfg.get(section_key)
            if isinstance(sec, dict) and "freeze_skill_evolution" in sec:
                return bool(sec.get("freeze_skill_evolution"))
        return False

    def _is_zero_price_change_skipped(self) -> bool:
        raw_cfg = self.signal_engine.config.raw if isinstance(self.signal_engine.config.raw, dict) else {}
        if "skip_reconcile_on_zero_delta" in raw_cfg:
            return bool(raw_cfg.get("skip_reconcile_on_zero_delta"))
        forecast_sec = raw_cfg.get("forecasting")
        if isinstance(forecast_sec, dict) and "skip_reconcile_on_zero_delta" in forecast_sec:
            return bool(forecast_sec.get("skip_reconcile_on_zero_delta"))
        return True

    def _get_top_k_config(self) -> Dict[str, Any]:
        raw_cfg = self.signal_engine.config.raw if isinstance(self.signal_engine.config.raw, dict) else {}
        sec = raw_cfg.get("top_k_selection") if isinstance(raw_cfg.get("top_k_selection"), dict) else {}
        sectors_raw = sec.get("ticker_sectors") if isinstance(sec.get("ticker_sectors"), dict) else {}
        ticker_sectors = {
            str(k).strip().upper(): str(v).strip().lower()
            for k, v in sectors_raw.items()
            if str(k).strip() and str(v).strip()
        }
        return {
            "enabled": bool(sec.get("enabled", False)),
            "max_daily_signals": max(0, int(sec.get("max_daily_signals", 2))),
            "max_signals_per_sector": max(1, int(sec.get("max_signals_per_sector", 1))),
            "ranking_metric": str(sec.get("ranking_metric", "prob_x_abs_delta")).strip().lower(),
            "downgrade_signal": str(sec.get("downgrade_signal", "HOLD")).strip().upper(),
            "downgrade_reason": str(sec.get("downgrade_reason", "top_k_rank_cutoff")).strip() or "top_k_rank_cutoff",
            "ticker_sectors": ticker_sectors,
        }

    @staticmethod
    def _compute_rank_score(
        *,
        calibrated_probability: float,
        predicted_delta_pct: float,
        metric: str,
    ) -> float:
        prob = float(calibrated_probability)
        abs_delta = abs(float(predicted_delta_pct))
        if metric in {"calibrated_probability", "prob", "probability"}:
            return prob
        if metric in {"abs_delta", "abs_delta_pct"}:
            return abs_delta
        return prob * abs_delta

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
        sid = skill_id or self.default_skill_id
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
        sid = skill_id or self.default_skill_id
        return self.skill_registry.rollback(sid, target_version=target_version, reason=reason)

    def current_ticker_news_stats(self, ticker: str) -> Tuple[int, Optional[float]]:
        """
        EN: Computes news count and mean sentiment for a ticker using exact metadata matches
            and alphanumeric boundary-safe headline matching (preventing e.g. V->VALUE, LLY->REALLY,
            SAP->DISAPPOINT, AIR->REPAIR false hits).
        DE: Berechnet News-Anzahl und mittleres Sentiment fuer einen Ticker mit exaktem Metadaten-
            und trennscharfem Schlagzeilen-Matching (vermeidet z.B. V->VALUE, LLY->REALLY, SAP->DISAPPOINT).
        """
        t_upper = str(ticker or "").strip().upper()
        base_sym = t_upper.split(".")[0] if "." in t_upper else t_upper
        base_pat = (
            re.compile(rf"(?<![A-Z0-9]){re.escape(base_sym)}(?![A-Z0-9])")
            if base_sym
            else None
        )
        scores: List[float] = []
        for node in self.graph.list_nodes():
            attrs = node.attributes if isinstance(node.attributes, dict) else {}
            if "sentiment_score" not in attrs:
                continue
            matched = str(attrs.get("matched_ticker") or "").strip().upper()
            headline = str(attrs.get("headline") or getattr(node, "canonical_name", "") or "").upper()
            is_match = False
            if t_upper and (t_upper == matched or t_upper in headline):
                is_match = True
            elif base_sym:
                if base_sym == matched:
                    is_match = True
                elif base_pat is not None:
                    is_match = bool(base_pat.search(headline))
            if is_match:
                try:
                    scores.append(float(attrs["sentiment_score"]))
                except (TypeError, ValueError):
                    pass
        if not scores:
            return 0, None
        return len(scores), round(sum(scores) / len(scores), 4)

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
        sid = skill_id or self.default_skill_id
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

        _, curr_sent = self.current_ticker_news_stats(ticker or "")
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

    def log_hypothesis_decisions_batch(
        self,
        *,
        items: Sequence[Tuple[Hypothesis, float]],
        report: CalibrationReport,
        horizon_seconds: int,
        decided_at: datetime,
    ) -> None:
        """
        EN: Evaluates a batch of hypotheses, applies optional cross-sectional Top-K & sector
            selection, updates last_signals, and persists all decisions to DecisionJournalStore.
        DE: Bewertet einen Hypothesen-Batch, wendet optionales Top-K- und Sektor-Filtering an,
            aktualisiert last_signals und speichert alle Entscheidungen im DecisionJournalStore.
        """
        if not items:
            return

        evaluated_entries: List[Dict[str, Any]] = []
        for hyp, raw_prob in items:
            cid = str(getattr(hyp, "target_canonical_id", "") or "")
            ticker = self.canonical_to_ticker.get(cid) or cid
            meta = dict(getattr(hyp, "metadata", None) or {})
            src = str(meta.get("source") or getattr(hyp, "source", "") or "neuro_symbolic")
            mode = "system2_semantic" if "semantic" in src.lower() or "deepseek" in src.lower() else "system1_symbolic"

            baseline = float(
                getattr(hyp, "baseline_value", None)
                or meta.get("baseline_price")
                or self.latest_price_by_ticker.get(ticker, 0.0)
                or 0.0
            )
            direction_obj = getattr(hyp, "direction", "FLAT")
            pred_dir = str(getattr(direction_obj, "value", direction_obj) or "FLAT").upper()
            delta_pct = float(getattr(hyp, "predicted_delta_pct", 0.0) or 0.0)
            cal_prob = float(getattr(hyp, "probability", raw_prob) or raw_prob)
            bias_applied = float(getattr(report, "bias_offset", 0.0) or 0.0)
            ev_list = getattr(hyp, "evidence", None) or []
            ev_news_cnt = sum(
                1
                for ev in ev_list
                if str(getattr(ev, "canonical_id", "") or "").startswith("news:")
                or "news" in str(getattr(ev, "source_id", "") or "").lower()
            )
            matched_hl = int(
                meta.get("target_matched_headlines")
                or meta.get("matched_headlines")
                or meta.get("news_count")
                or meta.get("headlines_count")
                or ev_news_cnt
                or 0
            )
            raw_sent = (
                meta.get("avg_sentiment_score")
                if meta.get("avg_sentiment_score") is not None
                else meta.get("avg_sentiment")
            )
            avg_sent = float(raw_sent) if raw_sent is not None else None
            fb_flags = self.fallback_used_by_ticker.get(ticker, {})
            used_fb = bool(fb_flags.get("quote", False)) or bool(fb_flags.get("news_rss", False))

            sig_eval, active_skill = self.evaluate_signal_with_skill_or_engine(
                direction=pred_dir,
                predicted_delta_pct=delta_pct,
                calibrated_probability=cal_prob,
                matched_headlines_count=matched_hl,
                used_fallback=used_fb,
                stale_data=False,
                ticker=ticker,
                avg_sentiment_score=avg_sent,
            )
            skill_meta = (
                {"skill_id": active_skill.skill_id, "skill_version": active_skill.version, "sha256": active_skill.sha256}
                if active_skill is not None
                else None
            )
            evaluated_entries.append(
                {
                    "hypothesis_id": str(getattr(hyp, "hypothesis_id", "")),
                    "ticker": ticker,
                    "canonical_id": cid,
                    "decision_mode": mode,
                    "model_or_rule_id": src,
                    "baseline_price": baseline,
                    "predicted_direction": pred_dir,
                    "predicted_delta_pct": delta_pct,
                    "raw_probability": raw_prob,
                    "calibrated_probability": cal_prob,
                    "calibration_bias_applied": bias_applied,
                    "matched_headlines_count": matched_hl,
                    "avg_sentiment_score": avg_sent,
                    "fb_flags": fb_flags,
                    "meta": meta,
                    "sig_eval": sig_eval,
                    "skill_meta": skill_meta,
                    "top_k_meta": None,
                }
            )

        topk_cfg = self._get_top_k_config()
        if topk_cfg["enabled"]:
            actionable_indices = [
                idx
                for idx, entry in enumerate(evaluated_entries)
                if entry["sig_eval"].signal in {ActionSignal.BUY, ActionSignal.SELL}
            ]
            scored_indices: List[Tuple[float, int]] = []
            for idx in actionable_indices:
                entry = evaluated_entries[idx]
                score = self._compute_rank_score(
                    calibrated_probability=entry["calibrated_probability"],
                    predicted_delta_pct=entry["predicted_delta_pct"],
                    metric=topk_cfg["ranking_metric"],
                )
                scored_indices.append((score, idx))

            scored_indices.sort(
                key=lambda pair: (
                    pair[0],
                    evaluated_entries[pair[1]]["calibrated_probability"],
                    abs(evaluated_entries[pair[1]]["predicted_delta_pct"]),
                    evaluated_entries[pair[1]]["matched_headlines_count"],
                    -pair[1],
                ),
                reverse=True,
            )

            selected_indices: Set[int] = set()
            sector_counts: Dict[str, int] = {}
            max_daily = int(topk_cfg["max_daily_signals"])
            max_per_sector = int(topk_cfg["max_signals_per_sector"])
            sector_map: Dict[str, str] = topk_cfg["ticker_sectors"]

            for score, idx in scored_indices:
                if len(selected_indices) >= max_daily:
                    continue
                tkr_up = evaluated_entries[idx]["ticker"].upper()
                sector = sector_map.get(tkr_up, f"unclassified:{tkr_up}")
                if sector_counts.get(sector, 0) >= max_per_sector:
                    continue
                selected_indices.add(idx)
                sector_counts[sector] = sector_counts.get(sector, 0) + 1

            downgrade_str = topk_cfg["downgrade_signal"]
            downgrade_sig = (
                ActionSignal(downgrade_str)
                if downgrade_str in {s.value for s in ActionSignal}
                else ActionSignal.HOLD
            )
            downgrade_reason = topk_cfg["downgrade_reason"]

            for rank_pos, (score, idx) in enumerate(scored_indices, start=1):
                entry = evaluated_entries[idx]
                tkr_up = entry["ticker"].upper()
                sector = sector_map.get(tkr_up, "unclassified")
                is_selected = idx in selected_indices
                entry["top_k_meta"] = {
                    "selected": is_selected,
                    "rank": rank_pos,
                    "sector": sector,
                    "rank_score": round(score, 6),
                }
                if not is_selected:
                    entry["sig_eval"] = entry["sig_eval"].model_copy(
                        update={"signal": downgrade_sig, "reason": downgrade_reason}
                    )

        for entry in evaluated_entries:
            sig_eval: SignalEvaluation = entry["sig_eval"]
            skill_meta = entry["skill_meta"]
            top_k_meta = entry["top_k_meta"]
            sig_payload = sig_eval.model_dump()
            if skill_meta:
                sig_payload["skill"] = skill_meta
            if top_k_meta is not None:
                sig_payload["top_k"] = top_k_meta
            self.last_signals[entry["hypothesis_id"]] = sig_payload

            ticker = entry["ticker"]
            fb_flags = entry["fb_flags"]
            evidence_snapshot: Dict[str, Any] = {
                "source": entry["model_or_rule_id"],
                "metadata": entry["meta"],
                "signal_evaluation": sig_eval.model_dump(),
                "active_skill": skill_meta,
                "cached_fallback_urls": {
                    f"{k[0]}:{k[1]}": v for k, v in self.cached_fallback_urls.items() if k[0] == ticker
                },
            }
            if top_k_meta is not None:
                evidence_snapshot["top_k"] = top_k_meta

            self.journal.record_decision(
                hypothesis_id=entry["hypothesis_id"],
                ticker=ticker,
                canonical_id=entry["canonical_id"],
                horizon_seconds=horizon_seconds,
                decision_mode=entry["decision_mode"],
                model_or_rule_id=entry["model_or_rule_id"],
                baseline_price=entry["baseline_price"],
                predicted_direction=entry["predicted_direction"],
                predicted_delta_pct=entry["predicted_delta_pct"],
                raw_probability=entry["raw_probability"],
                calibrated_probability=entry["calibrated_probability"],
                action_signal=sig_eval.signal.value,
                signal_reason=sig_eval.reason,
                calibration_bias_applied=entry["calibration_bias_applied"],
                matched_headlines_count=entry["matched_headlines_count"],
                avg_sentiment_score=entry["avg_sentiment_score"],
                used_fallback_quote=bool(fb_flags.get("quote", False)),
                used_fallback_news=bool(fb_flags.get("news_rss", False)),
                evidence_snapshot=evidence_snapshot,
                decided_at=decided_at,
            )

    def log_hypothesis_decision(
        self,
        *,
        hyp: Hypothesis,
        raw_prob: float,
        report: CalibrationReport,
        horizon_seconds: int,
        decided_at: datetime,
    ) -> None:
        self.log_hypothesis_decisions_batch(
            items=[(hyp, raw_prob)],
            report=report,
            horizon_seconds=horizon_seconds,
            decided_at=decided_at,
        )

    def _evolve_with_overconfidence_guard(
        self,
        *,
        mismatches: List[MismatchObservation],
        next_skill_version: str,
        sid: str,
        activate_if_improved: bool,
        rollback_on_regression: bool,
        retrospective_ref: str,
    ) -> EvolutionSynthesisOutcome:
        raw_cfg = self.signal_engine.config.raw if isinstance(self.signal_engine.config.raw, dict) else {}
        policy = raw_cfg.get("signal_policy") if isinstance(raw_cfg.get("signal_policy"), dict) else {}
        cfg_min_prob = float(policy.get("min_calibrated_probability", 0.60))
        cfg_min_hl = int(policy.get("min_matched_headlines", 3))

        active_rec = self.skill_registry.get_active(sid)
        active_code = (
            (getattr(active_rec, "source_code", None) or getattr(active_rec, "code", "") or "")
            if active_rec is not None
            else ""
        )
        embedded_prob = extract_min_prob_from_skill_code(active_code)
        embedded_block_fb = extract_block_fallback_from_skill_code(active_code)
        effective_min_prob = max(cfg_min_prob, embedded_prob) if embedded_prob is not None else cfg_min_prob

        # EN: Pass embedded block_fallback so signal_policy drift (e.g. v2.19.0 False -> True)
        #     syncs on the next cycle even when no new overconfidence misses occur.
        # DE: Eingebettetes block_fallback uebergeben, damit Policy-Drift (z.B. v2.19.0 False -> True)
        #     auch ohne neue Fehlschlaege im naechsten Zyklus synchronisiert wird.
        rule_spec = self.rule_synthesizer.synthesize_skill_from_mismatches(
            mismatches,
            current_min_prob=effective_min_prob,
            current_min_headlines=cfg_min_hl,
            current_block_fallback=embedded_block_fb,
            rule_id=sid,
            rule_version=next_skill_version,
        )
        if rule_spec is None:
            return self.skill_evolution.evolve_skill(
                observations=mismatches,
                version=next_skill_version,
                skill_id=sid,
                activate_if_improved=activate_if_improved,
                rollback_on_regression=rollback_on_regression,
                retrospective_ref=retrospective_ref,
            )

        base_outcome = self.skill_evolution.evolve_skill(
            observations=mismatches,
            version=f"{next_skill_version}-base",
            skill_id=sid,
            activate_if_improved=False,
            rollback_on_regression=False,
            retrospective_ref=retrospective_ref,
        )
        notes_text = " ".join(rule_spec.rationale)
        self.register_system1_skill(
            version=next_skill_version,
            source_code=rule_spec.skill_source_code,
            skill_id=sid,
            activate_immediately=activate_if_improved,
            retrospective_ref=retrospective_ref,
            notes=notes_text,
        )
        updates: Dict[str, Any] = {}
        fields = getattr(EvolutionSynthesisOutcome, "model_fields", {})
        if "version" in fields:
            updates["version"] = next_skill_version
        if "activated" in fields:
            updates["activated"] = bool(activate_if_improved)
        if "source_code" in fields:
            updates["source_code"] = rule_spec.skill_source_code
        if "rationale" in fields and isinstance(getattr(base_outcome, "rationale", None), list):
            updates["rationale"] = list(getattr(base_outcome, "rationale")) + list(rule_spec.rationale)
        return base_outcome.model_copy(update=updates)

    def reconcile_and_evolve(
        self,
        *,
        reference_time: Optional[datetime] = None,
        next_skill_version: str = "1.1.0",
        evolve_on_mismatch: bool = True,
        activate_if_improved: bool = True,
        rollback_on_regression: bool = True,
        skill_id: Optional[str] = None,
        freeze_skill_evolution: Optional[bool] = None,
        skip_zero_price_change: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """
        EN: Reconciles prior decisions against current prices and news sentiment,
            skipping closed-market zero-delta quotes, caching per-ticker news stats,
            and honoring freeze_skill_evolution.
        DE: Gleicht fruehere Entscheidungen mit aktuellen Kursen ab, ueberspringt unveraenderte
            Wochenend-/Feiertagskurse, cached News-Stats pro Ticker und respektiert freeze_skill_evolution.
        """
        now = _parse_dt(reference_time) or datetime.now(timezone.utc)
        rows = self.journal.list_decisions_with_outcomes()
        mismatches: List[MismatchObservation] = []
        reconciled_count = 0
        skipped_unchanged_count = 0
        news_stats_cache: Dict[str, Tuple[int, Optional[float]]] = {}

        skip_zero = (
            self._is_zero_price_change_skipped()
            if skip_zero_price_change is None
            else bool(skip_zero_price_change)
        )
        is_frozen = (
            self._is_skill_evolution_frozen()
            if freeze_skill_evolution is None
            else bool(freeze_skill_evolution)
        )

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

            curr_px = self.latest_price_by_ticker.get(ticker)
            if curr_px is None and row.get("actual_price") is not None:
                curr_px = float(row["actual_price"])
            if curr_px is None:
                cid = str(row.get("canonical_id") or "")
                node = self.graph.get_node(cid) if cid else None
                if node and isinstance(node.attributes, dict) and node.attributes.get("price") is not None:
                    curr_px = float(node.attributes["price"])

            if ticker not in news_stats_cache:
                news_stats_cache[ticker] = self.current_ticker_news_stats(ticker)
            curr_hl_count, curr_sent = news_stats_cache[ticker]
            hl_for_obs = curr_hl_count if curr_hl_count > 0 else int(row.get("matched_headlines_count") or 0)
            used_fb = bool(row.get("used_fallback_quote")) or bool(row.get("used_fallback_news"))

            if curr_px is not None and base_px > 0:
                if skip_zero and abs(curr_px - base_px) <= 1e-9:
                    skipped_unchanged_count += 1
                    continue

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
        if evolve_on_mismatch and mismatches and not is_frozen:
            evolution_outcome = self._evolve_with_overconfidence_guard(
                mismatches=mismatches,
                next_skill_version=next_skill_version,
                sid=skill_id or self.default_skill_id,
                activate_if_improved=activate_if_improved,
                rollback_on_regression=rollback_on_regression,
                retrospective_ref=f"reconcile_{now.strftime('%Y_%m_%d')}",
            )
            self.last_evolution_outcome = evolution_outcome

        return {
            "reconciled_count": reconciled_count,
            "skipped_unchanged_count": skipped_unchanged_count,
            "mismatch_count": len(mismatches),
            "mismatches": [m.model_dump() for m in mismatches],
            "evolution_frozen": is_frozen,
            "evolution": evolution_outcome.model_dump() if evolution_outcome is not None else None,
        }
