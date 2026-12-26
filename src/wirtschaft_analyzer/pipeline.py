# File: src/wirtschaft_analyzer/pipeline.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Closed-loop market pipeline with v0.6.2 EntityNode news index (bisect O(log N + K)),
#     news_freshness binding (48h primary / 96h fallback / H=24h / min_fresh_items / min_weight),
#     graph_indexing flags, journal_policy forwarding, and TemporalEventGraph cache hook.
# DE: Geschlossene Markt-Pipeline mit v0.6.2-EntityNode-News-Index (bisect O(log N + K)),
#     news_freshness-Anbindung (48h/96h/H=24h/min_fresh_items/min_weight), graph_indexing-Flags,
#     journal_policy-Weiterleitung und TemporalEventGraph-Cache-Hook.

from __future__ import annotations

import bisect
import json
import math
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
from wirtschaft_analyzer.journal import DEFAULT_PARTIAL_INDEX_SINCE, DecisionJournalStore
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
from wirtschaft_analyzer.v062_patch_kit import install_temporal_graph_news_index

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"
_UNTAGGED_BUCKET = "__ALL__"

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "EntityNodeNewsIndex",
    "MarketForecastPipeline",
]


def _ensure_utc(value: Any) -> Optional[datetime]:
    """
    EN: Parses a datetime or ISO string (including trailing 'Z') into a UTC-aware datetime.
    DE: Parst ein datetime oder einen ISO-String (inkl. 'Z') in ein UTC-bewusstes datetime.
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


def _safe_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _resolve_journal_policy_kwargs(raw_cfg: Dict[str, Any]) -> Dict[str, Any]:
    """
    EN: Extracts supported v0.6.2 journal_policy keys for DecisionJournalStore initialization.
    DE: Liest unterstuetzte v0.6.2-journal_policy-Schluessel fuer DecisionJournalStore aus.
    """
    jp = raw_cfg.get("journal_policy") if isinstance(raw_cfg.get("journal_policy"), dict) else {}
    return {
        "deduplicate_same_day": bool(jp.get("deduplicate_same_day", True)),
        "overwrite_pending_same_day": bool(jp.get("overwrite_pending_same_day", True)),
        "protect_verified_rows": bool(jp.get("protect_verified_rows", True)),
        "enforce_day_ticker_unique_index": bool(jp.get("enforce_day_ticker_unique_index", False)),
        "partial_unique_index_since": str(jp.get("partial_unique_index_since") or DEFAULT_PARTIAL_INDEX_SINCE),
    }


def _resolve_graph_indexing_policy(raw_cfg: Dict[str, Any]) -> Dict[str, bool]:
    """
    EN: Reads graph_indexing flags controlling TickerNewsIndex and list_nodes() fallback behavior.
    DE: Liest graph_indexing-Flags fuer TickerNewsIndex und das list_nodes()-Fallback-Verhalten.
    """
    gi = raw_cfg.get("graph_indexing") if isinstance(raw_cfg.get("graph_indexing"), dict) else {}
    return {
        "enable_ticker_news_index": bool(gi.get("enable_ticker_news_index", True)),
        "keep_list_nodes_fallback": bool(gi.get("keep_list_nodes_fallback", True)),
    }


def _resolve_news_policy(raw_cfg: Dict[str, Any]) -> Dict[str, Any]:
    """
    EN: Resolves news freshness window (48h primary / 96h fallback), half-life (24h),
        min_fresh_items_before_fallback (3), and min_weight from news_freshness (preferred),
        with legacy fallback to news_policy / time_decay / forecasting / signal_policy.
    DE: Loest Nachrichten-Zeitfenster (48h/96h), Halbwertszeit (24h), Mindestanzahl vor Fallback (3)
        und min_weight bevorzugt aus news_freshness auf (Fallback: news_policy/time_decay).
    """
    nf_cfg = raw_cfg.get("news_freshness") if isinstance(raw_cfg.get("news_freshness"), dict) else {}
    np_cfg = raw_cfg.get("news_policy") if isinstance(raw_cfg.get("news_policy"), dict) else {}
    td_cfg = raw_cfg.get("time_decay") if isinstance(raw_cfg.get("time_decay"), dict) else {}
    fc_cfg = raw_cfg.get("forecasting") if isinstance(raw_cfg.get("forecasting"), dict) else {}
    sp_cfg = raw_cfg.get("signal_policy") if isinstance(raw_cfg.get("signal_policy"), dict) else {}

    def _pick(*keys_and_sources: Tuple[Dict[str, Any], str], default: Any) -> Any:
        for src, key in keys_and_sources:
            if key in src and src[key] is not None:
                return src[key]
        return default

    enable_window = bool(
        _pick(
            (nf_cfg, "enabled"),
            (nf_cfg, "enable_time_decay_window"),
            (np_cfg, "enable_time_decay_window"),
            (td_cfg, "enabled"),
            (fc_cfg, "enable_time_decay_window"),
            default=True,
        )
    )
    primary_hours = max(
        1.0,
        float(
            _pick(
                (nf_cfg, "max_age_hours"),
                (nf_cfg, "news_window_hours"),
                (np_cfg, "news_window_hours"),
                (np_cfg, "primary_window_hours"),
                (np_cfg, "max_news_age_hours"),
                (td_cfg, "primary_window_hours"),
                (td_cfg, "window_hours"),
                (fc_cfg, "news_window_hours"),
                default=48.0,
            )
        ),
    )
    fallback_hours = max(
        primary_hours,
        float(
            _pick(
                (nf_cfg, "fallback_max_age_hours"),
                (nf_cfg, "weekend_fallback_hours"),
                (np_cfg, "weekend_fallback_hours"),
                (np_cfg, "fallback_window_hours"),
                (td_cfg, "weekend_fallback_hours"),
                (fc_cfg, "weekend_fallback_hours"),
                default=96.0,
            )
        ),
    )
    half_life_hours = max(
        1.0,
        float(
            _pick(
                (nf_cfg, "half_life_hours"),
                (np_cfg, "half_life_hours"),
                (np_cfg, "time_decay_half_life_hours"),
                (td_cfg, "half_life_hours"),
                (fc_cfg, "news_half_life_hours"),
                default=24.0,
            )
        ),
    )
    min_hl = max(
        1,
        int(
            _pick(
                (nf_cfg, "min_fresh_items_before_fallback"),
                (nf_cfg, "min_headlines_before_fallback"),
                (np_cfg, "min_headlines_before_fallback"),
                (td_cfg, "min_headlines_before_fallback"),
                (fc_cfg, "min_matched_headlines_for_directional"),
                (sp_cfg, "min_matched_headlines"),
                default=3,
            )
        ),
    )
    min_weight = max(
        0.0,
        float(
            _pick(
                (nf_cfg, "min_weight"),
                (np_cfg, "min_weight"),
                (td_cfg, "min_weight"),
                default=0.0,
            )
        ),
    )
    raw_cap = _pick(
        (nf_cfg, "max_headlines_per_ticker"),
        (np_cfg, "max_headlines_per_ticker"),
        (td_cfg, "max_headlines_per_ticker"),
        default=None,
    )
    max_cap = int(raw_cap) if raw_cap is not None and int(raw_cap) > 0 else None

    return {
        "enable_time_decay_window": enable_window,
        "news_window_hours": primary_hours,
        "weekend_fallback_hours": fallback_hours,
        "half_life_hours": half_life_hours,
        "min_headlines_before_fallback": min_hl,
        "min_weight": min_weight,
        "max_headlines_per_ticker": max_cap,
    }


class EntityNodeNewsIndex:
    """
    EN: In-memory EntityNode-aware news index supporting canonical_id, nested attributes
        (matched_ticker/ticker/published_at/sentiment_score), last_seen/first_seen fallback
        timestamps, untagged '__ALL__' items, min_weight filtering, and O(log N + K) bisect queries.
    DE: RAM-News-Index fuer EntityNode mit canonical_id, verschachtelten attributes
        (matched_ticker/ticker/published_at/sentiment_score), last_seen/first_seen-Fallback,
        unmarkierten '__ALL__'-Eintraegen, min_weight-Filter und O(log N + K)-bisect-Abfragen.
    """

    def __init__(self) -> None:
        self._entries_by_ticker: Dict[str, List[Tuple[datetime, str, Optional[float]]]] = {}
        self._times_by_ticker: Dict[str, List[datetime]] = {}
        self._dirty_tickers: Set[str] = set()
        self._seen_keys: Set[str] = set()
        self.compat_index: Dict[str, List[Tuple[datetime, str]]] = {}

    def clear(self) -> None:
        self._entries_by_ticker.clear()
        self._times_by_ticker.clear()
        self._dirty_tickers.clear()
        self._seen_keys.clear()
        self.compat_index.clear()

    def add(
        self,
        ticker: Optional[str],
        published_at: datetime,
        canonical_id: str,
        sentiment_score: Optional[float] = None,
    ) -> bool:
        cid = str(canonical_id or "").strip()
        ts_utc = _ensure_utc(published_at)
        if not cid or ts_utc is None:
            return False
        bucket = str(ticker or "").strip().upper() or _UNTAGGED_BUCKET
        dedup_key = f"{bucket}:{cid}"
        if dedup_key in self._seen_keys:
            return False
        self._seen_keys.add(dedup_key)
        sent = _safe_float(sentiment_score)
        self._entries_by_ticker.setdefault(bucket, []).append((ts_utc, cid, sent))
        self._dirty_tickers.add(bucket)
        self.compat_index.setdefault(bucket, []).append((ts_utc, cid))
        return True

    def rebuild_from_nodes(self, nodes: Any) -> int:
        self.clear()
        count = 0
        for node in nodes:
            attrs = getattr(node, "attributes", None)
            if not isinstance(attrs, dict) or "sentiment_score" not in attrs:
                continue
            cid = str(getattr(node, "canonical_id", None) or getattr(node, "node_id", None) or "").strip()
            if not cid:
                continue
            tkr = str(
                attrs.get("matched_ticker")
                or attrs.get("ticker")
                or getattr(node, "ticker", None)
                or ""
            ).strip().upper()
            ts_utc = (
                _ensure_utc(attrs.get("published_at"))
                or _ensure_utc(getattr(node, "last_seen", None))
                or _ensure_utc(getattr(node, "first_seen", None))
            )
            if ts_utc is None:
                continue
            if self.add(tkr or _UNTAGGED_BUCKET, ts_utc, cid, attrs.get("sentiment_score")):
                count += 1
        for bucket in list(self._entries_by_ticker.keys()):
            self._ensure_sorted(bucket)
        return count

    def _ensure_sorted(self, bucket: str) -> None:
        if bucket not in self._dirty_tickers:
            return
        entries = self._entries_by_ticker.get(bucket, [])
        entries.sort(key=lambda item: (item[0], item[1]))
        self._times_by_ticker[bucket] = [item[0] for item in entries]
        self.compat_index[bucket] = [(item[0], item[1]) for item in entries]
        self._dirty_tickers.discard(bucket)

    def _slice_bucket(
        self,
        bucket: str,
        cutoff_utc: datetime,
        ref_utc: datetime,
    ) -> List[Tuple[datetime, str, Optional[float]]]:
        entries = self._entries_by_ticker.get(bucket)
        if not entries:
            return []
        self._ensure_sorted(bucket)
        times = self._times_by_ticker[bucket]
        lo = bisect.bisect_left(times, cutoff_utc)
        hi = bisect.bisect_right(times, ref_utc)
        return entries[lo:hi]

    def _collect_window(
        self,
        ticker_up: str,
        cutoff_utc: datetime,
        ref_utc: datetime,
    ) -> List[Tuple[datetime, str, Optional[float]]]:
        combined = self._slice_bucket(ticker_up, cutoff_utc, ref_utc)
        untagged = self._slice_bucket(_UNTAGGED_BUCKET, cutoff_utc, ref_utc)
        if not untagged:
            return combined
        merged: Dict[str, Tuple[datetime, str, Optional[float]]] = {}
        for item in combined + untagged:
            prev = merged.get(item[1])
            if prev is None or item[0] >= prev[0]:
                merged[item[1]] = item
        return list(merged.values())

    def query_with_decay(
        self,
        ticker: str,
        reference_time: datetime,
        *,
        primary_window_hours: float = 48.0,
        weekend_fallback_hours: float = 96.0,
        half_life_hours: float = 24.0,
        min_headlines_before_fallback: int = 3,
        min_weight: float = 0.0,
        max_headlines: Optional[int] = None,
        allow_weekend_fallback: bool = True,
    ) -> Tuple[List[str], Dict[str, Any]]:
        """
        EN: Returns newest-first canonical_ids within primary_window_hours, expanding to
            weekend_fallback_hours when fewer than min_headlines_before_fallback match
            (after optional min_weight filtering), along with time-decay diagnostics.
        DE: Liefert canonical_ids (neueste zuerst) im primaeren Zeitfenster; erweitert auf
            weekend_fallback_hours bei zu wenigen Treffern (nach optionalem min_weight-Filter)
            und berechnet Time-Decay-Metriken.
        """
        t_up = str(ticker or "").strip().upper()
        ref_utc = _ensure_utc(reference_time) or datetime.now(timezone.utc)
        primary_h = max(1.0, float(primary_window_hours))
        fallback_h = max(primary_h, float(weekend_fallback_hours))
        half_life_h = max(1.0, float(half_life_hours))
        min_hl = max(1, int(min_headlines_before_fallback))
        min_w = max(0.0, float(min_weight))

        def _filter_min_weight(
            items: List[Tuple[datetime, str, Optional[float]]],
        ) -> Tuple[List[Tuple[datetime, str, Optional[float]]], int]:
            if min_w <= 0.0:
                return items, 0
            kept: List[Tuple[datetime, str, Optional[float]]] = []
            dropped = 0
            for item in items:
                age_h = max(0.0, (ref_utc - item[0]).total_seconds() / 3600.0)
                weight = math.pow(0.5, age_h / half_life_h)
                if weight >= min_w:
                    kept.append(item)
                else:
                    dropped += 1
            return kept, dropped

        primary_cutoff = ref_utc - timedelta(hours=primary_h)
        hits, dropped_min_w = _filter_min_weight(self._collect_window(t_up, primary_cutoff, ref_utc))
        window_used = primary_h
        used_weekend_fallback = False

        if allow_weekend_fallback and fallback_h > primary_h and len(hits) < min_hl:
            fallback_cutoff = ref_utc - timedelta(hours=fallback_h)
            hits, dropped_min_w = _filter_min_weight(self._collect_window(t_up, fallback_cutoff, ref_utc))
            window_used = fallback_h
            used_weekend_fallback = True

        # Sort newest first so optional headline caps retain freshest items.
        hits.sort(key=lambda item: (item[0], item[1]), reverse=True)
        raw_count = len(hits)
        if max_headlines is not None and max_headlines > 0:
            hits = hits[: int(max_headlines)]

        fresh_24h_cutoff = ref_utc - timedelta(hours=24.0)
        fresh_24h_count = 0
        raw_sent_sum = 0.0
        raw_sent_cnt = 0
        decayed_num = 0.0
        decayed_den = 0.0

        for ts_utc, _cid, sent in hits:
            if ts_utc >= fresh_24h_cutoff:
                fresh_24h_count += 1
            if sent is None:
                continue
            age_h = max(0.0, (ref_utc - ts_utc).total_seconds() / 3600.0)
            weight = math.pow(0.5, age_h / half_life_h)
            raw_sent_sum += sent
            raw_sent_cnt += 1
            decayed_num += sent * weight
            decayed_den += weight

        raw_avg = (raw_sent_sum / raw_sent_cnt) if raw_sent_cnt > 0 else None
        decayed_avg = (decayed_num / decayed_den) if decayed_den > 0.0 else None

        stats: Dict[str, Any] = {
            "ticker": t_up,
            "window_hours_used": round(window_used, 2),
            "primary_window_hours": round(primary_h, 2),
            "weekend_fallback_hours": round(fallback_h, 2),
            "used_weekend_fallback": used_weekend_fallback,
            "half_life_hours": round(half_life_h, 2),
            "min_headlines_before_fallback": min_hl,
            "min_weight_applied": round(min_w, 4),
            "filtered_by_min_weight": dropped_min_w,
            "raw_count": raw_count,
            "selected_count": len(hits),
            "fresh_24h_count": fresh_24h_count,
            "effective_weight_sum": round(decayed_den, 4),
            "raw_avg_sentiment": round(raw_avg, 4) if raw_avg is not None else None,
            "decayed_avg_sentiment": round(decayed_avg, 4) if decayed_avg is not None else None,
        }
        return [item[1] for item in hits], stats


class MarketForecastPipeline:
    """
    EN: Closed-loop orchestrator supporting disk SQLite, :memory: RAM mode, checkpoint snapshots,
        v0.6.2 journal_policy, graph_indexing flags, EntityNode news index, and news_freshness decay.
    DE: Geschlossener Orchestrator mit Datei-SQLite, :memory:-RAM-Modus, Checkpoint-Snapshots,
        v0.6.2-journal_policy, graph_indexing-Flags, EntityNode-Index und news_freshness-Decay.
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

        self.graph_indexing_policy: Dict[str, bool] = _resolve_graph_indexing_policy(self.strategy_config.raw)
        self.enable_ticker_news_index: bool = bool(self.graph_indexing_policy["enable_ticker_news_index"])
        self.keep_list_nodes_fallback: bool = bool(self.graph_indexing_policy["keep_list_nodes_fallback"])

        self.news_policy: Dict[str, Any] = _resolve_news_policy(self.strategy_config.raw)
        self.news_window_hours: float = float(self.news_policy["news_window_hours"])
        self.weekend_fallback_hours: float = float(self.news_policy["weekend_fallback_hours"])
        self.news_half_life_hours: float = float(self.news_policy["half_life_hours"])
        self.min_headlines_before_fallback: int = int(self.news_policy["min_headlines_before_fallback"])
        self.news_min_weight: float = float(self.news_policy["min_weight"])
        self.max_headlines_per_ticker: Optional[int] = self.news_policy["max_headlines_per_ticker"]
        self.enable_time_decay_window: bool = bool(self.news_policy["enable_time_decay_window"])
        self.last_news_window_stats: Dict[str, Dict[str, Any]] = {}

        graph_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "temporal_graph.db")
        alias_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "alias_memory.db")
        hyp_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "hypotheses.db")
        ver_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "verification.db")
        journal_db: Path | str = ":memory:" if self.in_memory else (self.data_dir / "decision_journal.db")

        # EN: Install mutation-invalidated list_nodes() cache hook only when enabled in graph_indexing.
        # DE: Mutations-invalidierten list_nodes()-Cache-Hook nur bei aktiviertem graph_indexing setzen.
        if self.enable_ticker_news_index:
            install_temporal_graph_news_index(TemporalEventGraph)

        self.graph = TemporalEventGraph(graph_db)
        self.alias_store = AliasMemoryStore(alias_db)
        self.resolver = NeuroSymbolicEntityResolver(alias_store=self.alias_store)
        self.hypothesis_store = HypothesisStore(hyp_db)
        self.evaluator = HypothesisEvaluator(graph=self.graph, hypothesis_store=self.hypothesis_store, db_path=ver_db)
        self.journal_policy_kwargs: Dict[str, Any] = _resolve_journal_policy_kwargs(self.strategy_config.raw)
        self.journal = DecisionJournalStore(journal_db, **self.journal_policy_kwargs)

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
        sem_fn = (
            self.semantic_predictor.predict_semantic
            if (self.semantic_predictor and self.semantic_predictor.api_key)
            else None
        )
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

        self.news_index = EntityNodeNewsIndex()
        self._ticker_news_index: Dict[str, List[Tuple[datetime, str]]] = self.news_index.compat_index
        self._indexed_news_cids: Set[str] = self.news_index._seen_keys
        self._news_index_populated: bool = False

        self.feed_collector = MarketFeedCollector(
            instruments=self.instruments,
            graph=self.graph,
            resolver=self.resolver,
            self_healing=self.self_healing,
            enable_self_healing=self.enable_self_healing,
            ticker_to_canonical=self._ticker_to_canonical,
            canonical_to_ticker=self._canonical_to_ticker,
            latest_price_by_ticker=self._latest_price_by_ticker,
            fallback_used_by_ticker=self._fallback_used_by_ticker,
            cached_fallback_urls=self._cached_fallback_urls,
        )
        self.reconciler = SkillReconciliationManager(
            graph=self.graph,
            journal=self.journal,
            skill_registry=self.skill_registry,
            skill_evolution=self.skill_evolution,
            signal_engine=self.signal_engine,
            default_skill_id=self.DEFAULT_SYSTEM1_SKILL_ID,
            canonical_to_ticker=self._canonical_to_ticker,
            latest_price_by_ticker=self._latest_price_by_ticker,
            fallback_used_by_ticker=self._fallback_used_by_ticker,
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
        use_sem = (
            bool(forecast_cfg.get("enable_semantic_predictor", True))
            if enable_semantic_predictor is None
            else enable_semantic_predictor
        )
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
            in_memory=in_memory,
        )
        pipe.calibrator = ProbabilityCalibrator(
            min_samples=int(calib_cfg.get("min_samples", 3)),
            learning_rate=float(calib_cfg.get("learning_rate", 0.35)),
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
        if meta is not None and self.enable_ticker_news_index:
            self.rebuild_news_index_from_graph()
        return meta

    def rebuild_news_index_from_graph(self) -> int:
        indexed_count = self.news_index.rebuild_from_nodes(self.graph.list_nodes())
        self._news_index_populated = True
        return indexed_count

    def register_news_index(
        self,
        ticker: str,
        published_at: datetime,
        canonical_id: str,
        sentiment_score: Optional[float] = None,
    ) -> None:
        added = self.news_index.add(ticker, published_at, canonical_id, sentiment_score=sentiment_score)
        if added or (ticker and canonical_id):
            self._news_index_populated = True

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

    def _attach_time_decay_metadata(self, hyp: Hypothesis, decay_stats: Dict[str, Any]) -> Hypothesis:
        existing_meta = getattr(hyp, "metadata", None)
        if not isinstance(existing_meta, dict) or not decay_stats:
            return hyp
        updated_meta = dict(existing_meta)
        updated_meta["time_decay"] = dict(decay_stats)
        try:
            updated_hyp = hyp.model_copy(update={"metadata": updated_meta})
            self.hypothesis_store.save(updated_hyp)
            return updated_hyp
        except Exception:
            return hyp

    def _mark_fallback_used(self, ticker: str, feed_kind: str) -> None:
        self.feed_collector.mark_fallback_used(ticker, feed_kind)

    def _get_cached_fallback(self, ticker: str, feed_kind: str) -> Optional[str]:
        return self.feed_collector.get_cached_fallback(ticker, feed_kind)

    def _cache_fallback(self, ticker: str, feed_kind: str, fallback_url: str) -> None:
        self.feed_collector.cache_fallback(ticker, feed_kind, fallback_url)

    async def _fetch_quote_with_fallback_parsers(
        self, ticker: str, url: str, client: httpx.AsyncClient
    ) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
        return await self.feed_collector.fetch_quote_with_fallback_parsers(ticker, url, client)

    async def _heal_failed_feed(
        self,
        inst: InstrumentConfig,
        kind: str,
        url: str,
        diag: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Optional[Dict[str, Any]]:
        self.feed_collector.self_healing = self.self_healing
        self.feed_collector.enable_self_healing = self.enable_self_healing
        return await self.feed_collector.heal_failed_feed(inst, kind, url, diag, client=client)

    async def ingest_quote(self, tick: QuoteTick) -> str:
        return await self.feed_collector.ingest_quote(tick)

    async def ingest_news(self, event: NewsEvent) -> str:
        cid = await self.feed_collector.ingest_news(event)
        tkr = getattr(event, "matched_ticker", None) or getattr(event, "ticker", None)
        vt = getattr(event, "valid_time", None) or getattr(event, "published_at", None) or datetime.now(timezone.utc)
        sent = getattr(event, "sentiment_score", None)
        if tkr:
            self.register_news_index(str(tkr), vt, cid, sentiment_score=sent)
        return cid

    async def collect_live_cycle(self) -> Dict[str, int]:
        self.feed_collector.self_healing = self.self_healing
        self.feed_collector.enable_self_healing = self.enable_self_healing
        self._news_index_populated = False
        stats = await self.feed_collector.collect_live_cycle()
        # EN: Build the RAM EntityNode news index once when enabled in graph_indexing.
        # DE: RAM-EntityNode-News-Index einmalig aufbauen, sofern in graph_indexing aktiviert.
        if self.enable_ticker_news_index:
            self.rebuild_news_index_from_graph()
        return stats

    def _select_ticker_news_with_stats(
        self,
        ticker: str,
        reference_time: datetime,
        lookback_days: int = 7,
        *,
        window_hours: Optional[float] = None,
        allow_weekend_fallback: bool = True,
    ) -> Tuple[List[str], Dict[str, Any]]:
        t_up = str(ticker or "").strip().upper()
        ref_utc = _ensure_utc(reference_time) or datetime.now(timezone.utc)

        if self.enable_ticker_news_index:
            if not self._news_index_populated and self.keep_list_nodes_fallback:
                self.rebuild_news_index_from_graph()
            target_index = self.news_index
        else:
            target_index = EntityNodeNewsIndex()
            if self.keep_list_nodes_fallback:
                target_index.rebuild_from_nodes(self.graph.list_nodes())

        max_lookback_h = max(1.0, float(lookback_days) * 24.0)
        if self.enable_time_decay_window:
            req_primary = float(window_hours) if window_hours is not None else self.news_window_hours
            primary_h = min(max(1.0, req_primary), max_lookback_h)
            fallback_h = min(max(primary_h, self.weekend_fallback_hours), max_lookback_h)
        else:
            primary_h = max_lookback_h
            fallback_h = max_lookback_h

        cids, stats = target_index.query_with_decay(
            t_up,
            ref_utc,
            primary_window_hours=primary_h,
            weekend_fallback_hours=fallback_h,
            half_life_hours=self.news_half_life_hours,
            min_headlines_before_fallback=self.min_headlines_before_fallback,
            min_weight=self.news_min_weight,
            max_headlines=self.max_headlines_per_ticker,
            allow_weekend_fallback=allow_weekend_fallback and self.enable_time_decay_window,
        )
        self.last_news_window_stats[t_up] = stats
        return cids, stats

    def _select_ticker_news_ids(
        self,
        ticker: str,
        reference_time: datetime,
        lookback_days: int = 7,
        *,
        window_hours: Optional[float] = None,
        allow_weekend_fallback: bool = True,
    ) -> List[str]:
        cids, _stats = self._select_ticker_news_with_stats(
            ticker,
            reference_time,
            lookback_days=lookback_days,
            window_hours=window_hours,
            allow_weekend_fallback=allow_weekend_fallback,
        )
        return cids

    async def generate_hypotheses(
        self, horizon_seconds: Optional[int] = None, reference_time: Optional[datetime] = None
    ) -> List[Hypothesis]:
        h = int(horizon_seconds or self.default_horizon_seconds)
        ref = _ensure_utc(reference_time) or datetime.now(timezone.utc)
        report = self.sync_calibration()
        created: List[Hypothesis] = []
        pending_decisions: List[Tuple[Hypothesis, float]] = []
        for tkr, cid in self._ticker_to_canonical.items():
            ticker_news_ids, decay_stats = self._select_ticker_news_with_stats(tkr, ref, lookback_days=7)
            hyp = await self.predictor.predict(
                target_canonical_id=cid,
                horizon_seconds=h,
                related_canonical_ids=ticker_news_ids,
                reference_time=ref,
                persist=True,
            )
            if hyp is not None:
                raw_prob = float(getattr(hyp, "probability", 0.5) or 0.5)
                final_hyp = self._apply_calibration_if_enabled(hyp, report)
                final_hyp = self._attach_time_decay_metadata(final_hyp, decay_stats)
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

    async def run_closed_loop(
        self,
        horizon_seconds: Optional[int] = None,
        reference_time: Optional[datetime] = None,
        emit_new_hypotheses: bool = True,
    ) -> ClosedLoopCycleResult:
        h = int(horizon_seconds or self.default_horizon_seconds)
        ref = _ensure_utc(reference_time) or datetime.now(timezone.utc)
        report = self.sync_calibration()
        merged_news_ids: Dict[str, None] = {}
        stats_by_cid: Dict[str, Dict[str, Any]] = {}
        for tkr, cid in self._ticker_to_canonical.items():
            tkr_ids, decay_stats = self._select_ticker_news_with_stats(tkr, ref, lookback_days=7)
            stats_by_cid[cid] = decay_stats
            for nid in tkr_ids:
                merged_news_ids[nid] = None

        result = await self.loop_orchestrator.run_cycle(
            target_canonical_ids=list(self._ticker_to_canonical.values()),
            horizon_seconds=h,
            related_canonical_ids=list(merged_news_ids.keys()),
            reference_time=ref,
            emit_new_hypotheses=emit_new_hypotheses,
        )
        if result.generated_hypotheses:
            calibrated_list: List[Hypothesis] = []
            pending_decisions: List[Tuple[Hypothesis, float]] = []
            for h_item in result.generated_hypotheses:
                raw_prob = float(getattr(h_item, "probability", 0.5) or 0.5)
                cal_item = self._apply_calibration_if_enabled(h_item, report)
                cid = str(getattr(cal_item, "target_canonical_id", "") or "")
                if cid in stats_by_cid:
                    cal_item = self._attach_time_decay_metadata(cal_item, stats_by_cid[cid])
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

    def verify_and_diagnose(
        self, reference_time: Optional[datetime] = None
    ) -> Tuple[EvaluationSummary, List[HealingDirective]]:
        now = _ensure_utc(reference_time) or datetime.now(timezone.utc)
        summary = self.evaluator.evaluate_due(reference_time=now)
        self.sync_calibration()
        directives: List[HealingDirective] = []
        for rec in summary.records:
            hyp_id = str(getattr(rec, "hypothesis_id", ""))
            hyp = self.hypothesis_store.get(hyp_id) if hyp_id else None
            cid = str(
                getattr(rec, "target_canonical_id", "")
                or (getattr(hyp, "target_canonical_id", "") if hyp else "")
            )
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
                    actual_delta_pct=float(getattr(rec, "actual_delta_pct"))
                    if getattr(rec, "actual_delta_pct", None) is not None
                    else None,
                    direction_correct=bool(getattr(rec, "direction_correct"))
                    if getattr(rec, "direction_correct", None) is not None
                    else None,
                    brier_score=float(getattr(rec, "brier_score"))
                    if getattr(rec, "brier_score", None) is not None
                    else None,
                    absolute_error=float(getattr(rec, "absolute_error"))
                    if getattr(rec, "absolute_error", None) is not None
                    else None,
                    root_cause=str(getattr(directive, "cause", None) or getattr(rec, "root_cause", "NONE") or "NONE"),
                    healing_action=str(getattr(directive, "action", None) or "NO_ACTION"),
                    diagnostic_notes=str(getattr(directive, "notes", "") or "") or None,
                    verified_at=now,
                )
        return summary, directives

    def run_monthly_retrospective(
        self, days: int = 30, end_time: Optional[datetime] = None, write_files: bool = True
    ) -> MonthlyRetrospectiveReport:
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
        retro_report = report or self.run_monthly_retrospective(days=days, write_files=False)
        self.rule_synthesizer.base_config = self.strategy_config
        synthesis = self.rule_synthesizer.synthesize_from_report(
            retro_report, rule_id=rule_id, rule_version=rule_version, write_artifact=write_artifact
        )
        if persist_config_path is not None:
            target_cfg_path = Path(persist_config_path)
            target_cfg_path.parent.mkdir(parents=True, exist_ok=True)
            target_cfg_path.write_text(json.dumps(synthesis.updated_config, indent=2, ensure_ascii=False), encoding="utf-8")
        if apply_to_pipeline:
            pol_raw = (
                synthesis.updated_config.get("signal_policy")
                if isinstance(synthesis.updated_config.get("signal_policy"), dict)
                else {}
            )
            fc_raw = (
                synthesis.updated_config.get("forecasting")
                if isinstance(synthesis.updated_config.get("forecasting"), dict)
                else {}
            )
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
