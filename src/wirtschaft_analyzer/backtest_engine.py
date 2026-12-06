# File: src/wirtschaft_analyzer/backtest_engine.py
# Version: 0.4.0 | Release Date: 2026-12-05
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Look-ahead-free Bitemporal Replay backtesting engine with precomputed market pack support and checkpoints.
# DE: Look-Ahead-freie Bitemporal-Replay-Backtest-Engine mit Unterstuetzung fuer vorab berechnete Marktdaten und Checkpoints.

from __future__ import annotations

import asyncio
import json
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from wirtschaft_analyzer.backtest_helpers import (
    GracefulPauseGuard,
    bind_pipeline_tickers,
    enable_sqlite_wal_mode,
    ingest_graph_observation,
    parse_step_dt,
    semver_next,
    summarize_journal_slice,
)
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
    freeze_evolution_always: bool = False
    current_model_override: Optional[str] = None
    max_workers: Optional[int] = None
    in_memory: bool = False
    checkpoint_interval_days: int = 25
    resume_from_checkpoint: bool = True


class BitemporalBacktestEngine:
    """
    EN: Executes look-ahead-free historical replays with automatic checkpointing, Ctrl+C pause/resume,
        and optional precomputed market packs shared across StrategyIdeaLab workers.
    DE: Fuehrt Look-Ahead-freie historische Replays mit automatischem Checkpointing, Ctrl+C-Pause/Resume
        und optionalen vorab berechneten Marktdatenpaketen fuer StrategyIdeaLab-Worker aus.
    """

    def __init__(
        self,
        config: BacktestConfig,
        *,
        progress: Optional[StageProgressTracker] = None,
        on_step_progress: Optional[Callable[[int, int, str, str], None]] = None,
        pause_event: Optional[Any] = None,
        precomputed_market_pack: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.config = config
        self.progress = progress
        self.on_step_progress = on_step_progress
        self.pause_event = pause_event
        self._precomputed_market_pack: Optional[Dict[str, Any]] = precomputed_market_pack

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
            queries[t_up] = str(item.get("canonical_name") or item.get("name") or t_up)
        default_horizon = int(raw.get("default_horizon_seconds") or 86400)
        return tickers, queries, default_horizon

    def _load_strategy_raw(self) -> Dict[str, Any]:
        cfg_path = Path(self.config.strategy_config_path)
        if not cfg_path.exists():
            return {}
        data = json.loads(cfg_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}

    def _inject_precomputed_step_state(
        self,
        *,
        pipe: MarketForecastPipeline,
        step_dt: datetime,
        step_entry: Dict[str, Any],
        tickers: Sequence[str],
        canonical_map: Dict[str, str],
        ingested_news_hashes: Set[str],
    ) -> int:
        # EN: Reuses precomputed bars, price deltas, and filtered news items for a single replay step.
        # DE: Verwendet vorab berechnete Kursbars, Deltas und gefilterte News fuer einen Replay-Schritt.
        bars_by_ticker = step_entry.get("bars_by_ticker") if isinstance(step_entry.get("bars_by_ticker"), dict) else {}
        news_by_ticker = step_entry.get("news_by_ticker") if isinstance(step_entry.get("news_by_ticker"), dict) else {}
        visible_news = 0

        for tkr in tickers:
            bar_info = bars_by_ticker.get(tkr)
            if isinstance(bar_info, dict):
                close_px = float(bar_info["close_price"])
                pipe._latest_price_by_ticker[tkr] = close_px
                ingest_graph_observation(
                    pipe.graph,
                    canonical_id=canonical_map[tkr],
                    source_id=f"hist_price:{bar_info.get('source', 'cache')}",
                    raw_uri=f"urn:hist_price:{tkr}:{bar_info.get('bar_date', '')}",
                    title=tkr,
                    attributes={
                        "ticker": tkr,
                        "price": close_px,
                        "open_price": bar_info.get("open_price"),
                        "high_price": bar_info.get("high_price"),
                        "low_price": bar_info.get("low_price"),
                        "volume": bar_info.get("volume"),
                        "delta_pct": bar_info.get("delta_pct", 0.0),
                        "bar_date": bar_info.get("bar_date", ""),
                    },
                    valid_time=step_dt,
                    transaction_time=step_dt,
                )

            tkr_news = news_by_ticker.get(tkr) if isinstance(news_by_ticker.get(tkr), list) else []
            for item in tkr_news:
                visible_news += 1
                h_hash = str(item.get("headline_hash") or "")
                if not h_hash or h_hash in ingested_news_hashes:
                    continue
                ingested_news_hashes.add(h_hash)
                news_cid = f"news:{h_hash}"
                pub_raw = str(item.get("published_at") or step_dt.isoformat())
                pub_dt = datetime.fromisoformat(pub_raw)
                ingest_graph_observation(
                    pipe.graph,
                    canonical_id=news_cid,
                    source_id=f"hist_news:{item.get('source_name', 'rss')}",
                    raw_uri=item.get("link") or f"urn:hist_news:{h_hash}",
                    title=str(item.get("title") or ""),
                    attributes={
                        "headline": str(item.get("title") or ""),
                        "sentiment_score": item.get("sentiment_score", 0.0),
                        "matched_ticker": tkr,
                        "ticker": tkr,
                        "published_at": pub_raw,
                    },
                    valid_time=pub_dt,
                    transaction_time=step_dt,
                )
                pipe.register_news_index(tkr, pub_dt, news_cid)

        return visible_news

    def _inject_step_state(
        self,
        *,
        pipe: MarketForecastPipeline,
        step_dt: datetime,
        step_key: str,
        tickers: Sequence[str],
        canonical_map: Dict[str, str],
        price_cache: Optional[HistoricalPriceCache],
        news_cache: Optional[HistoricalNewsCache],
        prev_close_by_ticker: Dict[str, float],
        ingested_news_hashes: Set[str],
        lookback_days: int,
        lookback_seconds: Optional[int],
    ) -> int:
        if price_cache is None or news_cache is None:
            return 0
        visible_news = 0
        for tkr in tickers:
            bar: Optional[HistoricalPriceBar] = price_cache.get_bar_on_or_before(tkr, step_key)
            if bar is not None:
                prev_px = prev_close_by_ticker.get(tkr, bar.open_price or bar.close_price)
                delta_pct = ((bar.close_price - prev_px) / prev_px * 100.0) if prev_px > 0 else 0.0
                prev_close_by_ticker[tkr] = bar.close_price
                pipe._latest_price_by_ticker[tkr] = float(bar.close_price)

                ingest_graph_observation(
                    pipe.graph,
                    canonical_id=canonical_map[tkr],
                    source_id=f"hist_price:{bar.source}",
                    raw_uri=f"urn:hist_price:{tkr}:{bar.bar_date}",
                    title=tkr,
                    attributes={
                        "ticker": tkr,
                        "price": bar.close_price,
                        "open_price": bar.open_price,
                        "high_price": bar.high_price,
                        "low_price": bar.low_price,
                        "volume": bar.volume,
                        "delta_pct": round(delta_pct, 4),
                        "bar_date": bar.bar_date,
                    },
                    valid_time=step_dt,
                    transaction_time=step_dt,
                )

            headlines: List[HistoricalNewsItem] = news_cache.get_headlines_up_to(
                tkr, as_of_dt=step_dt, lookback_days=lookback_days, lookback_seconds=lookback_seconds
            )
            for item in headlines:
                visible_news += 1
                if item.headline_hash in ingested_news_hashes:
                    continue
                ingested_news_hashes.add(item.headline_hash)
                news_cid = f"news:{item.headline_hash}"
                pub_dt = datetime.fromisoformat(item.published_at)
                ingest_graph_observation(
                    pipe.graph,
                    canonical_id=news_cid,
                    source_id=f"hist_news:{item.source_name}",
                    raw_uri=item.link or f"urn:hist_news:{item.headline_hash}",
                    title=item.title,
                    attributes={
                        "headline": item.title,
                        "sentiment_score": item.sentiment_score,
                        "matched_ticker": tkr,
                        "ticker": tkr,
                        "published_at": item.published_at,
                    },
                    valid_time=pub_dt,
                    transaction_time=step_dt,
                )
                pipe.register_news_index(tkr, pub_dt, news_cid)
        return visible_news

    async def run(self, *, reference_time: Optional[datetime] = None) -> Dict[str, Any]:
        tickers, queries, wl_horizon = self._load_watchlist()
        raw_cfg = self._load_strategy_raw()
        cap_plan = raw_cfg.get("capital_plan") if isinstance(raw_cfg.get("capital_plan"), dict) else {}
        exec_cfg = raw_cfg.get("execution") if isinstance(raw_cfg.get("execution"), dict) else {}
        pricing_cfg = load_token_pricing_config(config_path=self.config.strategy_config_path, raw_config=raw_cfg)

        net_workers = self.config.max_workers or int(
            exec_cfg.get("max_concurrent_network_requests") or exec_cfg.get("worker_threads") or 5
        )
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

        pack = self._precomputed_market_pack if isinstance(self._precomputed_market_pack, dict) else None
        use_precomputed = pack is not None and isinstance(pack.get("step_entries"), list)

        price_cache: Optional[HistoricalPriceCache] = None
        news_cache: Optional[HistoricalNewsCache] = None
        if not use_precomputed:
            cache_dir = Path(self.config.cache_dir)
            price_cache = HistoricalPriceCache(cache_dir / "prices.db")
            news_cache = HistoricalNewsCache(cache_dir / "news.db")

        data_dir = Path(self.config.data_dir)
        if not self.config.in_memory:
            data_dir.mkdir(parents=True, exist_ok=True)
        snapshot_dir = data_dir / "replay_snapshot"
        journal_path: Path | str = ":memory:" if self.config.in_memory else (data_dir / "decision_journal.db")
        token_db_path: Path | str = ":memory:" if self.config.in_memory else (data_dir / "token_ledger.db")

        try:
            bars_fetched: Dict[str, int] = {}
            news_fetched: Dict[str, int] = {}
            precomputed_entries: List[Dict[str, Any]] = []

            if use_precomputed:
                precomputed_entries = list(pack.get("step_entries") or [])
                steps = [str(e.get("step_key")) for e in precomputed_entries if e.get("step_key")] or [
                    win.end_date.isoformat()
                ]
            else:
                px_status = ["check / Pruefung"]
                px_frac = [0.0]
                if self.progress:
                    self.progress.start_stage(
                        "prices",
                        f"Historical Quotes ({win.spec.raw_spec})",
                        status_fn=lambda: px_status[0],
                        progress_fraction_fn=lambda: px_frac[0],
                    )
                if not self.config.skip_fetch and price_cache is not None:
                    bars_fetched = await HistoricalPriceCollector(price_cache).collect_for_depth(
                        tickers,
                        depth_spec=win.spec,
                        config_path=self.config.strategy_config_path,
                        reference_time=reference_time,
                        force_refresh=self.config.force_refresh,
                        max_workers=net_workers,
                        on_progress=lambda i, tot, tk: (
                            px_status.__setitem__(0, f"{i}/{tot} ({tk})"),
                            px_frac.__setitem__(0, i / max(1, tot)),
                        ),
                    )
                if self.progress:
                    self.progress.complete_stage(f"tickers={len(tickers)}")

                nw_status = ["check / Pruefung"]
                nw_frac = [0.0]
                if self.progress:
                    self.progress.start_stage(
                        "news",
                        f"Historical News ({win.spec.raw_spec})",
                        status_fn=lambda: nw_status[0],
                        progress_fraction_fn=lambda: nw_frac[0],
                    )
                if not self.config.skip_fetch and news_cache is not None:
                    news_fetched = await HistoricalNewsCollector(news_cache).collect_for_depth(
                        queries,
                        depth_spec=win.spec,
                        config_path=self.config.strategy_config_path,
                        reference_time=reference_time,
                        max_workers=net_workers,
                        on_progress=lambda ti, ttot, tk, wi, wtot: (
                            nw_status.__setitem__(0, f"{ti}/{ttot} ({tk}) win {wi}/{wtot}"),
                            nw_frac.__setitem__(0, ((ti - 1) + (wi / max(1, wtot))) / max(1, ttot)),
                        ),
                    )
                if self.progress:
                    self.progress.complete_stage(f"headlines={sum(news_fetched.values())}")

                steps = (
                    price_cache.list_trading_dates(tickers, start_date=start_bound, end_date=end_bound)
                    if price_cache is not None
                    else []
                ) or [win.end_date.isoformat()]

            clamped_ratio = max(0.1, min(0.95, float(self.config.train_ratio)))
            split_idx = max(1, min(len(steps) - 1, int(round(len(steps) * clamped_ratio)))) if len(steps) > 1 else 1
            train_steps, test_steps = steps[:split_idx], steps[split_idx:]
            split_dt = parse_step_dt(test_steps[0]) if test_steps else (parse_step_dt(steps[-1]) + timedelta(seconds=1))

            token_tracker = TokenEconomicsTracker(token_db_path)
            pipe = MarketForecastPipeline.from_config_file(
                config_path=self.config.watchlist_path,
                data_dir=data_dir,
                enable_semantic_predictor=not self.config.offline_symbolic,
                strategy_config_path=self.config.strategy_config_path,
                in_memory=self.config.in_memory,
            )
            if not self.config.in_memory:
                enable_sqlite_wal_mode(data_dir)
            canonical_map = bind_pipeline_tickers(pipe, tickers)
            prev_close: Dict[str, float] = {}
            ingested_hashes: Set[str] = set()
            evolution_history: List[Dict[str, Any]] = []
            start_step_idx = 1

            if self.config.resume_from_checkpoint and snapshot_dir.exists():
                restored = pipe.restore_checkpoint_snapshot(snapshot_dir, extra_stores={"token_ledger": token_tracker})
                if isinstance(restored, dict) and int(restored.get("total_steps", 0)) == len(steps):
                    start_step_idx = max(1, int(restored.get("completed_steps", 0)) + 1)
                    prev_close = {str(k): float(v) for k, v in (restored.get("prev_close") or {}).items()}
                    ingested_hashes = set(restored.get("ingested_hashes") or [])
                    evolution_history = list(restored.get("evolution_history") or [])

            total_steps = len(steps)
            current_step_label = [f"{min(start_step_idx, total_steps)}/{total_steps}"]
            step_frac = [(start_step_idx - 1) / max(1, total_steps)]
            if self.progress:
                self.progress.start_stage(
                    "replay",
                    f"Bitemporal Replay ({total_steps} steps: Train {len(train_steps)} / Test {len(test_steps)})",
                    status_fn=lambda: f"Day {current_step_label[0]}",
                    progress_fraction_fn=lambda: step_frac[0],
                )

            lookback_days = 1 if win.spec.unit == "hour" else 7
            lookback_sec = win.spec.total_seconds if win.spec.unit == "hour" else None
            ckpt_every = max(1, int(self.config.checkpoint_interval_days))
            paused_at_step: Optional[int] = None

            with GracefulPauseGuard(self.pause_event) as pause_guard:
                for idx in range(start_step_idx, total_steps + 1):
                    if pause_guard.pause_requested:
                        paused_at_step = idx - 1
                        break
                    step_key = steps[idx - 1]
                    is_test_phase = idx > split_idx
                    phase_tag = "TEST" if is_test_phase else "TRAIN"
                    current_step_label[0] = f"{idx}/{total_steps} [{phase_tag} {step_key[:10]}]"
                    step_frac[0] = (idx - 1) / max(1, total_steps)
                    if self.on_step_progress is not None:
                        self.on_step_progress(idx, total_steps, phase_tag, step_key)

                    step_dt = parse_step_dt(step_key)
                    if use_precomputed and (idx - 1) < len(precomputed_entries):
                        visible_news = self._inject_precomputed_step_state(
                            pipe=pipe,
                            step_dt=step_dt,
                            step_entry=precomputed_entries[idx - 1],
                            tickers=tickers,
                            canonical_map=canonical_map,
                            ingested_news_hashes=ingested_hashes,
                        )
                    else:
                        visible_news = self._inject_step_state(
                            pipe=pipe,
                            step_dt=step_dt,
                            step_key=step_key,
                            tickers=tickers,
                            canonical_map=canonical_map,
                            price_cache=price_cache,
                            news_cache=news_cache,
                            prev_close_by_ticker=prev_close,
                            ingested_news_hashes=ingested_hashes,
                            lookback_days=lookback_days,
                            lookback_seconds=lookback_sec,
                        )

                    evolve_allowed = (not self.config.freeze_evolution_always) and (
                        not (is_test_phase and self.config.freeze_evolution_in_test)
                    )
                    with DeepSeekUsageInterceptor() as hook:
                        rec_res = pipe.reconcile_and_evolve(
                            reference_time=step_dt,
                            next_skill_version=semver_next(pipe),
                            evolve_on_mismatch=evolve_allowed,
                        )
                        hyps = await pipe.generate_hypotheses(horizon_seconds=horizon_sec, reference_time=step_dt)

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
                    token_tracker.record_run(
                        run_date=step_key[:10],
                        model_name=cur_model,
                        decisions_total=len(hyps),
                        sys1_decisions=max(0, len(hyps) - sys2_cnt),
                        sys2_decisions=sys2_cnt,
                        ingested_news_count=visible_news,
                        prompt_tokens=hook.prompt_tokens,
                        completion_tokens=hook.completion_tokens,
                        source=f"backtest_{phase_tag.lower()}",
                    )
                    step_frac[0] = idx / max(1, total_steps)

                    if pause_guard.pause_requested or (idx < total_steps and idx % ckpt_every == 0):
                        pipe.save_checkpoint_snapshot(
                            snapshot_dir,
                            extra_stores={"token_ledger": token_tracker},
                            meta={
                                "completed_steps": idx,
                                "total_steps": total_steps,
                                "prev_close": prev_close,
                                "ingested_hashes": sorted(ingested_hashes),
                                "evolution_history": evolution_history,
                            },
                        )
                        if pause_guard.pause_requested:
                            paused_at_step = idx
                            break
                    await asyncio.sleep(0)

            if self.progress:
                tag = (
                    f"PAUSED at {paused_at_step}/{total_steps}"
                    if paused_at_step is not None
                    else f"steps={total_steps}, evolutions={len(evolution_history)}"
                )
                self.progress.complete_stage(tag)

            if paused_at_step is not None:
                pipe.close()
                token_tracker.close()
                return {"status": "paused", "completed_steps": paused_at_step, "total_steps": total_steps}

            if snapshot_dir.exists():
                shutil.rmtree(snapshot_dir, ignore_errors=True)

            all_rows = pipe.journal.list_decisions_with_outcomes()
            active_skill = pipe.skill_registry.get_active("sys1_market_signal_skill")
            final_skill_ver = getattr(active_skill, "version", None) if active_skill is not None else None
            pipe.close()

            if self.progress:
                self.progress.start_stage("reports", "Train/Test Metrics, Capital & Token Report")

            train_rows = [r for r in all_rows if datetime.fromisoformat(str(r["decided_at"])) < split_dt]
            test_rows = [r for r in all_rows if datetime.fromisoformat(str(r["decided_at"])) >= split_dt]
            train_metrics = summarize_journal_slice(
                train_rows,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
                step_days=max(1, len(train_steps)),
            )
            test_metrics = summarize_journal_slice(
                test_rows,
                daily_contribution_eur=daily_eur,
                max_position_weight=pos_weight,
                step_days=max(1, len(test_steps)),
            )
            overall_metrics = summarize_journal_slice(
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

            start_d, end_d = date.fromisoformat(steps[0][:10]), date.fromisoformat(steps[-1][:10])
            if self.config.in_memory:
                cal_days = max(1, (end_d - start_d).days + 1)
                journal_capital = {
                    "as_of_date": end_d.isoformat(),
                    "start_date": start_d.isoformat(),
                    "contribution_mode": "daily",
                    "daily_contribution_eur": round(daily_eur, 2),
                    "approx_30d_contribution_eur": round(daily_eur * 30.0, 2),
                    **summarize_journal_slice(
                        all_rows,
                        daily_contribution_eur=daily_eur,
                        max_position_weight=pos_weight,
                        step_days=cal_days,
                    ),
                }
            else:
                journal_capital = compute_cumulative_capital_report(
                    journal_path=journal_path,
                    start_date=start_d,
                    as_of_date=end_d,
                    daily_contribution_eur=daily_eur,
                    max_position_weight=pos_weight,
                )

            if self.progress:
                self.progress.complete_stage("done")

            return {
                "status": "completed",
                "version": "0.4.0",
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
                "cache_stats": {"bars_fetched": bars_fetched, "news_fetched": news_fetched},
            }
        finally:
            if price_cache is not None:
                price_cache.close()
            if news_cache is not None:
                news_cache.close()
