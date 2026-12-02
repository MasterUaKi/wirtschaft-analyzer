# File: src/wirtschaft_analyzer/backtest_engine.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Look-ahead-free Bitemporal Replay backtesting engine with Train/Test split, skill evolution, and economics.
# DE: Look-Ahead-freie Bitemporal-Replay-Backtest-Engine mit Train/Test-Split, Skill-Evolution und Ökonomie.

from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from pycognition.temporal.graph import EventNode, TemporalEventGraph

from wirtschaft_analyzer.capital_tracker import compute_cumulative_capital_report
from wirtschaft_analyzer.historical_news import HistoricalNewsCache, HistoricalNewsCollector, HistoricalNewsItem
from wirtschaft_analyzer.historical_prices import HistoricalPriceBar, HistoricalPriceCache, HistoricalPriceCollector
from wirtschaft_analyzer.history_depth import HistoricalDepthSpec, load_historical_depth_config
from wirtschaft_analyzer.pipeline import MarketForecastPipeline
from wirtschaft_analyzer.progress_ui import StageProgressTracker
from wirtschaft_analyzer.token_tracker import (
    DeepSeekUsageInterceptor,
    ModelPricing,
    TokenEconomicsTracker,
    load_token_pricing_config,
)


@dataclass
class BacktestConfig:
    """
    EN: Execution parameters for a Bitemporal Replay backtest run.
    DE: Ausführungsparameter für einen Bitemporal-Replay-Backtestlauf.
    """

    watchlist_path: str = "config/watchlist.json"
    strategy_config_path: str = "config/strategy_and_retrospective.json"
    cache_dir: str = "data/historical_cache"
    data_dir: str = "data/backtest_runs/latest"
    depth_spec: Optional[str | int | Dict[str, Any] | HistoricalDepthSpec] = None
    explicit_start_date: Optional[str] = None
    explicit_end_date: Optional[str] = None
    train_ratio: float = 0.70
    daily_contribution_eur: Optional[float] = None
    max_position_weight: Optional[float] = None
    horizon_seconds: Optional[int] = None
    offline_symbolic: bool = False
    skip_fetch: bool = False
    force_refresh: bool = False
    freeze_evolution_in_test: bool = True
    current_model_override: Optional[str] = None


def _parse_step_dt(step_key: str) -> datetime:
    cleaned = str(step_key).strip()
    if "T" in cleaned:
        dt = datetime.fromisoformat(cleaned)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    d = date.fromisoformat(cleaned[:10])
    return datetime(d.year, d.month, d.day, 17, 0, 0, tzinfo=timezone.utc)


def _semver_next(pipe: MarketForecastPipeline) -> str:
    reg = getattr(pipe, "skill_registry", None)
    versions: List[Tuple[int, int, int]] = []
    if reg is not None and hasattr(reg, "list_versions"):
        try:
            items = reg.list_versions("sys1_market_signal_skill")
        except TypeError:
            items = reg.list_versions()
        for item in items:
            raw = str(getattr(item, "version", item)).lstrip("vV")
            parts = raw.split(".")
            if len(parts) == 3 and all(p.isdigit() for p in parts):
                versions.append((int(parts[0]), int(parts[1]), int(parts[2])))
    if not versions:
        return "1.1.0"
    maj, minor, _ = max(versions)
    return f"{maj}.{minor + 1}.0"


def _resolve_canonical_map(pipe: MarketForecastPipeline, tickers: Sequence[str]) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for target in [pipe] + list(vars(pipe).values()):
        c2t = getattr(target, "canonical_to_ticker", None) if target is not None else None
        if isinstance(c2t, dict):
            for cid, tkr in c2t.items():
                mapping[str(tkr).upper()] = str(cid)
    for t in tickers:
        mapping.setdefault(t.upper(), f"equity:{t.lower()}")
    return mapping


def _upsert_graph_event_node(
    graph: TemporalEventGraph,
    *,
    node_id: str,
    canonical_id: str,
    canonical_name: str,
    node_type: str,
    valid_time: datetime,
    attributes: Dict[str, Any],
) -> None:
    kwargs: Dict[str, Any] = {
        "node_id": node_id,
        "canonical_id": canonical_id,
        "canonical_name": canonical_name,
        "name": canonical_name,
        "node_type": node_type,
        "entity_type": node_type,
        "valid_time": valid_time,
        "transaction_time": valid_time,
        "attributes": attributes,
    }
    valid_fields = set()
    if hasattr(EventNode, "model_fields"):
        valid_fields = set(EventNode.model_fields.keys())
    elif dataclasses.is_dataclass(EventNode):
        valid_fields = {f.name for f in dataclasses.fields(EventNode)}

    filtered = {k: v for k, v in kwargs.items() if not valid_fields or k in valid_fields}
    node = EventNode(**filtered)
    if hasattr(graph, "upsert_node"):
        graph.upsert_node(node)
    elif hasattr(graph, "add_node"):
        graph.add_node(node)


def _summarize_journal_slice(
    rows: Sequence[Dict[str, Any]],
    *,
    daily_contribution_eur: float,
    max_position_weight: float,
    step_days: int,
) -> Dict[str, Any]:
    total = len(rows)
    verified = [r for r in rows if r.get("direction_correct") is not None]
    actionable = [r for r in verified if str(r.get("action_signal") or "HOLD").upper() in {"BUY", "SELL"}]
    correct_cnt = sum(1 for r in verified if int(r.get("direction_correct") or 0) == 1)
    hit_rate = round((correct_cnt / len(verified)) * 100.0, 2) if verified else 0.0

    brier_vals = [float(r["brier_score"]) for r in verified if r.get("brier_score") is not None]
    mean_brier = round(sum(brier_vals) / len(brier_vals), 4) if brier_vals else None

    principal = round(max(1, step_days) * float(daily_contribution_eur), 2)
    equity = principal
    per_ticker_ret: Dict[str, float] = {}
    raw_return_sum = 0.0

    for r in actionable:
        sig = str(r.get("action_signal") or "HOLD").upper()
        act_delta = float(r.get("actual_delta_pct") or 0.0)
        signed_ret = act_delta if sig == "BUY" else -act_delta
        raw_return_sum += signed_ret
        tkr = str(r.get("ticker") or "UNKNOWN")
        per_ticker_ret[tkr] = round(per_ticker_ret.get(tkr, 0.0) + signed_ret, 4)
        equity += equity * float(max_position_weight) * (signed_ret / 100.0)

    pnl = round(equity - principal, 2)
    roi = round((pnl / principal) * 100.0, 2) if principal > 0 else 0.0
    return {
        "decisions_total": total,
        "verified_decisions": len(verified),
        "actionable_signals": len(actionable),
        "hit_rate_pct": hit_rate,
        "mean_brier_score": mean_brier,
        "contribution_days": max(1, step_days),
        "principal_eur": principal,
        "current_equity_eur": round(equity, 2),
        "strategy_pnl_eur": pnl,
        "roi_pct": roi,
        "raw_signal_return_pct_sum": round(raw_return_sum, 4),
        "per_ticker_return_pct": per_ticker_ret,
    }


class BitemporalBacktestEngine:
    """
    EN: Executes look-ahead-free historical replays across configured depths ('1h', '1d', '1mo', '1y'),
        splitting timeline into Train (skill evolution) and Test (out-of-sample evaluation).
    DE: Führt Look-Ahead-freie historische Replays über konfigurierte Tiefen ('1h', '1d', '1mo', '1y')
        mit Train/Test-Split, Skill-Evolution und Kapital-/Token-Auswertung aus.
    """

    def __init__(
        self,
        config: BacktestConfig,
        *,
        progress: Optional[StageProgressTracker] = None,
    ) -> None:
        self.config = config
        self.progress = progress

    def _load_watchlist(self) -> Tuple[List[str], Dict[str, str], int]:
        wl_path = Path(self.config.watchlist_path)
        raw = json.loads(wl_path.read_text(encoding="utf-8")) if wl_path.exists() else {}
        instruments = raw.get("instruments") if isinstance(raw.get("instruments"), list) else []
        tickers: List[str] = []
        queries: Dict[str, str] = {}
        for item in instruments:
            if not isinstance(item, dict) or not item.get("ticker"):
                continue
            t_up = str(item["ticker"]).upper()
            tickers.append(t_up)
            queries[t_up] = str(item.get("name") or t_up)
        default_horizon = int(raw.get("default_horizon_seconds") or 86400)
        return tickers, queries, default_horizon

    def _load_strategy_raw(self) -> Dict[str, Any]:
        cfg_path = Path(self.config.strategy_config_path)
        if not cfg_path.exists():
            return {}
        data = json.loads(cfg_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}

    def _inject_step_state(
        self,
        *,
        pipe: MarketForecastPipeline,
        step_dt: datetime,
        step_key: str,
        tickers: Sequence[str],
        canonical_map: Dict[str, str],
        price_cache: HistoricalPriceCache,
        news_cache: HistoricalNewsCache,
        prev_close_by_ticker: Dict[str, float],
        lookback_days: int,
        lookback_seconds: Optional[int],
    ) -> int:
        injected_news = 0
        for tkr in tickers:
            bar: Optional[HistoricalPriceBar] = price_cache.get_bar_on_or_before(tkr, step_key)
            if bar is not None:
                prev_px = prev_close_by_ticker.get(tkr, bar.open_price or bar.close_price)
                delta_pct = ((bar.close_price - prev_px) / prev_px * 100.0) if prev_px > 0 else 0.0
                prev_close_by_ticker[tkr] = bar.close_price

                for target in [pipe] + list(vars(pipe).values()):
                    px_map = getattr(target, "latest_price_by_ticker", None) if target is not None else None
                    if isinstance(px_map, dict):
                        px_map[tkr] = bar.close_price

                cid = canonical_map[tkr]
                _upsert_graph_event_node(
                    pipe.graph,
                    node_id=f"hist_px:{tkr}:{bar.bar_date}",
                    canonical_id=cid,
                    canonical_name=tkr,
                    node_type="equity_quote",
                    valid_time=step_dt,
                    attributes={
                        "ticker": tkr,
                        "price": bar.close_price,
                        "close": bar.close_price,
                        "open": bar.open_price,
                        "high": bar.high_price,
                        "low": bar.low_price,
                        "volume": bar.volume,
                        "delta_pct": round(delta_pct, 4),
                        "change_pct": round(delta_pct, 4),
                        "bar_date": bar.bar_date,
                    },
                )

            headlines: List[HistoricalNewsItem] = news_cache.get_headlines_up_to(
                tkr,
                as_of_dt=step_dt,
                lookback_days=lookback_days,
                lookback_seconds=lookback_seconds,
            )
            for item in headlines:
                injected_news += 1
                _upsert_graph_event_node(
                    pipe.graph,
                    node_id=f"hist_news:{item.headline_hash}",
                    canonical_id=f"news:{item.headline_hash}",
                    canonical_name=item.title,
                    node_type="news_headline",
                    valid_time=datetime.fromisoformat(item.published_at),
                    attributes={
                        "matched_ticker": tkr,
                        "ticker": tkr,
                        "headline": item.title,
                        "sentiment_score": item.sentiment_score,
                        "published_at": item.published_at,
                        "source": item.source_name,
                    },
                )
        return injected_news

    async def run(self, *, reference_time: Optional[datetime] = None) -> Dict[str, Any]:
        tickers, queries, wl_horizon = self._load_watchlist()
        raw_cfg = self._load_strategy_raw()
        cap_plan = raw_cfg.get("capital_plan") if isinstance(raw_cfg.get("capital_plan"), dict) else {}
        pricing_cfg = load_token_pricing_config(config_path=self.config.strategy_config_path, raw_config=raw_cfg)

        cur_model = self.config.current_model_override or pricing_cfg.current_model.model_name
        daily_eur = (
            float(self.config.daily_contribution_eur)
            if self.config.daily_contribution_eur is not None
            else float(cap_plan.get("daily_contribution_eur", 17.0))
        )
        pos_weight = (
            float(self.config.max_position_weight)
            if self.config.max_position_weight is not None
            else float(cap_plan.get("max_position_weight", 0.10))
        )

        win = load_historical_depth_config(
            config_path=self.config.strategy_config_path,
            depth_override=self.config.depth_spec,
            reference_time=reference_time,
        )
        start_bound = self.config.explicit_start_date or (
            win.start_dt.isoformat() if win.spec.unit == "hour" else win.start_date.isoformat()
        )
        end_bound = self.config.explicit_end_date or (
            win.end_dt.isoformat() if win.spec.unit == "hour" else win.end_date.isoformat()
        )
        horizon_sec = (
            int(self.config.horizon_seconds)
            if self.config.horizon_seconds is not None
            else (300 if win.spec.unit == "hour" else wl_horizon)
        )

        cache_dir = Path(self.config.cache_dir)
        price_cache = HistoricalPriceCache(cache_dir / "prices.db")
        news_cache = HistoricalNewsCache(cache_dir / "news.db")

        data_dir = Path(self.config.data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        journal_path = data_dir / "decision_journal.db"
        token_db_path = data_dir / "token_ledger.db"

        try:
            if self.progress:
                self.progress.start_stage("prices", f"Исторические котировки ({win.spec.raw_spec})")
            bars_fetched: Dict[str, int] = {}
            if not self.config.skip_fetch:
                p_col = HistoricalPriceCollector(price_cache)
                bars_fetched = await p_col.collect_for_depth(
                    tickers,
                    depth_spec=win.spec,
                    config_path=self.config.strategy_config_path,
                    reference_time=reference_time,
                    force_refresh=self.config.force_refresh,
                )
            if self.progress:
                self.progress.complete_stage(f"тикеров: {len(tickers)}")

            if self.progress:
                self.progress.start_stage("news", f"Исторические новости ({win.spec.raw_spec})")
            news_fetched: Dict[str, int] = {}
            if not self.config.skip_fetch:
                n_col = HistoricalNewsCollector(news_cache)
                news_fetched = await n_col.collect_for_depth(
                    queries,
                    depth_spec=win.spec,
                    config_path=self.config.strategy_config_path,
                    reference_time=reference_time,
                )
            if self.progress:
                self.progress.complete_stage(f"новых заголовков: {sum(news_fetched.values())}")

            steps = price_cache.list_trading_dates(tickers, start_date=start_bound, end_date=end_bound)
            if not steps:
                steps = [win.end_date.isoformat()]

            clamped_ratio = max(0.1, min(0.95, float(self.config.train_ratio)))
            split_idx = max(1, min(len(steps) - 1, int(round(len(steps) * clamped_ratio)))) if len(steps) > 1 else 1
            train_steps = steps[:split_idx]
            test_steps = steps[split_idx:]
            split_dt = _parse_step_dt(test_steps[0]) if test_steps else (_parse_step_dt(steps[-1]) + timedelta(seconds=1))

            token_tracker = TokenEconomicsTracker(token_db_path)
            pipe = MarketForecastPipeline.from_config_file(
                config_path=self.config.watchlist_path,
                data_dir=data_dir,
                enable_semantic_predictor=not self.config.offline_symbolic,
                strategy_config_path=self.config.strategy_config_path,
            )
            canonical_map = _resolve_canonical_map(pipe, tickers)
            prev_close: Dict[str, float] = {}
            evolution_history: List[Dict[str, Any]] = []
            current_step_label = ["0/0"]

            if self.progress:
                self.progress.start_stage(
                    "replay",
                    f"Битемпоральный реплей ({len(steps)} шагов: Train {len(train_steps)} / Test {len(test_steps)})",
                    status_fn=lambda: f"шаг {current_step_label[0]}",
                )

            lookback_days = 1 if win.spec.unit == "hour" else 7
            lookback_sec = win.spec.total_seconds if win.spec.unit == "hour" else None

            try:
                for idx, step_key in enumerate(steps, start=1):
                    is_test_phase = idx > split_idx
                    phase_tag = "TEST" if is_test_phase else "TRAIN"
                    current_step_label[0] = f"{idx}/{len(steps)} [{phase_tag} {step_key[:10]}]"
                    step_dt = _parse_step_dt(step_key)

                    visible_news = self._inject_step_state(
                        pipe=pipe,
                        step_dt=step_dt,
                        step_key=step_key,
                        tickers=tickers,
                        canonical_map=canonical_map,
                        price_cache=price_cache,
                        news_cache=news_cache,
                        prev_close_by_ticker=prev_close,
                        lookback_days=lookback_days,
                        lookback_seconds=lookback_sec,
                    )

                    evolve_allowed = not (is_test_phase and self.config.freeze_evolution_in_test)
                    next_ver = _semver_next(pipe)

                    with DeepSeekUsageInterceptor() as hook:
                        rec_res = pipe.reconcile_and_evolve(
                            reference_time=step_dt,
                            next_skill_version=next_ver,
                            evolve_on_mismatch=evolve_allowed,
                        )
                        hyps = await pipe.generate_hypotheses(
                            horizon_seconds=horizon_sec,
                            reference_time=step_dt,
                        )

                    evo = rec_res.get("evolution")
                    if isinstance(evo, dict) and evo.get("activated"):
                        evolution_history.append(
                            {
                                "step": step_key,
                                "phase": phase_tag,
                                "version": evo.get("version"),
                                "mismatches": rec_res.get("mismatch_count", 0),
                            }
                        )

                    sys2_cnt = sum(
                        1
                        for h in hyps
                        if "semantic" in str(getattr(h, "source", "")).lower()
                        or "deepseek" in str(getattr(h, "source", "")).lower()
                    )
                    sys1_cnt = max(0, len(hyps) - sys2_cnt)
                    token_tracker.record_run(
                        run_date=step_key[:10],
                        model_name=cur_model,
                        decisions_total=len(hyps),
                        sys1_decisions=sys1_cnt,
                        sys2_decisions=sys2_cnt,
                        ingested_news_count=visible_news,
                        prompt_tokens=hook.prompt_tokens,
                        completion_tokens=hook.completion_tokens,
                        source=f"backtest_{phase_tag.lower()}",
                    )
            finally:
                if self.progress:
                    self.progress.complete_stage(
                        f"шагов: {len(steps)}, эволюций навыка: {len(evolution_history)}"
                    )
                all_rows = pipe.journal.list_decisions_with_outcomes()
                active_skill = pipe.skill_registry.get_active("sys1_market_signal_skill")
                final_skill_ver = getattr(active_skill, "version", None) if active_skill is not None else None
                pipe.close()

            if self.progress:
                self.progress.start_stage("reports", "Расчёт Train/Test метрик, капитала и токенов")

            train_rows = [r for r in all_rows if datetime.fromisoformat(str(r["decided_at"])) < split_dt]
            test_rows = [r for r in all_rows if datetime.fromisoformat(str(r["decided_at"])) >= split_dt]

            train_metrics = _summarize_journal_slice(
                train_rows,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
                step_days=max(1, len(train_steps)),
            )
            test_metrics = _summarize_journal_slice(
                test_rows,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
                step_days=max(1, len(test_steps)),
            )
            overall_metrics = _summarize_journal_slice(
                all_rows,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
                step_days=max(1, len(steps)),
            )

            token_report = token_tracker.build_cumulative_report(
                current_pricing=ModelPricing(
                    model_name=cur_model,
                    input_per_1m_usd=pricing_cfg.current_model.input_per_1m_usd,
                    output_per_1m_usd=pricing_cfg.current_model.output_per_1m_usd,
                ),
                expensive_openai_pricing=pricing_cfg.expensive_openai_model,
                eur_per_usd=pricing_cfg.eur_per_usd,
            )
            token_tracker.close()

            start_d = date.fromisoformat(steps[0][:10])
            end_d = date.fromisoformat(steps[-1][:10])
            journal_capital = compute_cumulative_capital_report(
                journal_path=journal_path,
                start_date=start_d,
                as_of_date=end_d,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
            )

            if self.progress:
                self.progress.complete_stage("метрики готовы")

            return {
                "version": "0.3.6",
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "mode": "offline_symbolic" if self.config.offline_symbolic else f"hybrid_llm ({cur_model})",
                "depth": {
                    "raw_spec": win.spec.raw_spec,
                    "unit": win.spec.unit,
                    "value": win.spec.value,
                    "bar_interval": win.spec.bar_interval,
                    "window_start": start_bound,
                    "window_end": end_bound,
                },
                "split": {
                    "train_ratio": round(clamped_ratio, 4),
                    "total_steps": len(steps),
                    "train_steps": len(train_steps),
                    "test_steps": len(test_steps),
                    "split_boundary_utc": split_dt.isoformat(),
                    "freeze_evolution_in_test": self.config.freeze_evolution_in_test,
                },
                "skill_evolution": {
                    "final_active_skill_version": final_skill_ver,
                    "evolutions_count": len(evolution_history),
                    "history": evolution_history,
                },
                "metrics_train": train_metrics,
                "metrics_test_out_of_sample": test_metrics,
                "metrics_overall": overall_metrics,
                "journal_capital": journal_capital,
                "token_economics": token_report,
                "cache_stats": {
                    "bars_fetched": bars_fetched,
                    "news_fetched": news_fetched,
                },
            }
        finally:
            price_cache.close()
            news_cache.close()
