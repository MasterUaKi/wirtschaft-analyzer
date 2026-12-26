# File: src/wirtschaft_analyzer/feed_collector.py
# Version: 0.6.2 | Release Date: 2026-12-26
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Feed ingestion, cached fallback routing, and self-healing collector with v0.6.2
#     single-pass cycle node cache, bounded HTTP prefetch, explicit published_at attributes,
#     safe FeedDiagnostic status-field handling, duplicate-GET suppression, and telemetry metrics.
# DE: Feed-Erfassung, gecachtes Fallback-Routing und Self-Healing-Collector mit v0.6.2-
#     Einmal-Knotencache pro Zyklus, begrenztem HTTP-Prefetch, explizitem published_at-Attribut,
#     sicherer FeedDiagnostic-Statuspruefung, Schutz vor doppeltem GET und Telemetrie-Metriken.

from __future__ import annotations

import asyncio
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple
import httpx

from pycognition.temporal.graph import EntityObservation, TemporalEventGraph
from pycognition.temporal.resolver import NeuroSymbolicEntityResolver

from wirtschaft_analyzer.feeds import (
    DEFAULT_HEADERS,
    fetch_news_events_with_diag,
    fetch_quote_tick_with_diag,
)
from wirtschaft_analyzer.healing import FeedSelfHealingService, parse_fallback_quote_payload
from wirtschaft_analyzer.models import FeedDiagnostic, InstrumentConfig, NewsEvent, QuoteTick

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-26"
DEFAULT_MAX_CONCURRENT_FETCHES = 4
DEFAULT_MAX_RESOLVER_CANDIDATES_PER_TICKER = 400
_MIN_UTC_DT = datetime.min.replace(tzinfo=timezone.utc)
_STATUS_FIELD_CANDIDATES = ("status_code", "http_status", "status")
_HARD_NETWORK_ERROR_TOKENS = (
    "timeout",
    "timed out",
    "connecterror",
    "connection refused",
    "name or service not known",
    "getaddrinfo failed",
    "ssl",
    "dns",
)
_HARD_HTTP_ERROR_TOKENS = (
    "client error",
    "server error",
    "401 unauthorized",
    "403 forbidden",
    "404 not found",
    "429 too many requests",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
)
_HTTP_FAIL_STATUS_RE = re.compile(
    r"^\s*[45]\d\d\s*$|\b(?:http(?:\s+(?:error|status))?|status(?:_code)?)\s*[:=]?\s*[45]\d\d\b"
)

__all__ = [
    "VERSION",
    "RELEASE_DATE",
    "DEFAULT_MAX_CONCURRENT_FETCHES",
    "DEFAULT_MAX_RESOLVER_CANDIDATES_PER_TICKER",
    "MarketFeedCollector",
]


def _ensure_utc(value: Any) -> Optional[datetime]:
    """
    EN: Parses a datetime or ISO-8601 string (including trailing 'Z') into a UTC-aware datetime.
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


def _node_sort_ts(node: Any) -> datetime:
    attrs = getattr(node, "attributes", None)
    if isinstance(attrs, dict):
        pub_dt = _ensure_utc(attrs.get("published_at"))
        if pub_dt is not None:
            return pub_dt
    return (
        _ensure_utc(getattr(node, "last_seen", None))
        or _ensure_utc(getattr(node, "first_seen", None))
        or _MIN_UTC_DT
    )


def _extract_http_status(diag: FeedDiagnostic) -> Optional[int]:
    """
    EN: Safely extracts an HTTP status integer from FeedDiagnostic across known field aliases.
    DE: Liest den HTTP-Status sicher aus FeedDiagnostic ueber bekannte Feldnamen aus.
    """
    for field_name in _STATUS_FIELD_CANDIDATES:
        val = getattr(diag, field_name, None)
        if val is None or isinstance(val, bool):
            continue
        try:
            return int(val)
        except (TypeError, ValueError):
            continue
    return None


def _make_feed_diagnostic(
    *,
    ticker: str,
    feed_kind: str,
    source_id: str,
    url: str,
    ok: bool,
    fetched_at: datetime,
    status_code: Optional[int] = None,
    error: Optional[str] = None,
) -> FeedDiagnostic:
    """
    EN: Builds a FeedDiagnostic passing the HTTP status only under the field actually defined on the model.
    DE: Erstellt ein FeedDiagnostic und setzt den HTTP-Status nur unter dem realen Modellfeldnamen.
    """
    kwargs: Dict[str, Any] = {
        "ticker": ticker,
        "feed_kind": feed_kind,
        "source_id": source_id,
        "url": url,
        "ok": ok,
        "fetched_at": fetched_at,
    }
    if error is not None:
        kwargs["error"] = error
    model_fields = getattr(FeedDiagnostic, "model_fields", None)
    if isinstance(model_fields, dict):
        for field_name in _STATUS_FIELD_CANDIDATES:
            if field_name in model_fields:
                kwargs[field_name] = status_code
                break
    return FeedDiagnostic(**kwargs)


def _should_try_fallback_parser(diag: FeedDiagnostic) -> bool:
    """
    EN: Avoids issuing a duplicate GET against dead/rate-limited HTTP endpoints (4xx/5xx
        or hard network timeouts), while still parsing unexpected 2xx payloads.
    DE: Vermeidet doppelte GET-Anfragen an nicht erreichbare oder limitierte Endpunkte
        (4xx/5xx oder Netzwerk-Timeouts) und parst weiterhin unerwartete 2xx-Antworten.
    """
    code = _extract_http_status(diag)
    if code is not None:
        return 200 <= code < 300
    err_txt = str(getattr(diag, "error", None) or "").lower()
    if any(tok in err_txt for tok in _HARD_NETWORK_ERROR_TOKENS):
        return False
    if any(tok in err_txt for tok in _HARD_HTTP_ERROR_TOKENS):
        return False
    if _HTTP_FAIL_STATUS_RE.search(err_txt):
        return False
    return True


class _CycleNodeCache:
    """
    EN: Single-pass in-memory index built once per collect_live_cycle() call so
        EntityResolver avoids full SQLite list_nodes() reloads on every ingested headline.
    DE: Einmaliger RAM-Index pro collect_live_cycle(), damit der EntityResolver nicht bei
        jeder einzelnen Schlagzeile ein vollstaendiges SQLite-list_nodes() ausloest.
    """

    def __init__(self, max_candidates_per_ticker: int = DEFAULT_MAX_RESOLVER_CANDIDATES_PER_TICKER) -> None:
        self.max_candidates = max(0, int(max_candidates_per_ticker))
        self.quote_nodes: Dict[str, Any] = {}
        self.news_by_ticker: Dict[str, Dict[str, Any]] = {}
        self.untagged_news: Dict[str, Any] = {}
        self._top_news_by_ticker: Dict[str, Dict[str, Any]] = {}
        self._top_untagged: Dict[str, Any] = {}
        self._dirty_tickers: Set[str] = set()
        self._dirty_untagged: bool = False
        self.list_nodes_calls: int = 0
        self.resolver_candidates_total: int = 0
        self.resolver_calls: int = 0

    def load_from_graph(self, graph: TemporalEventGraph) -> int:
        self.list_nodes_calls += 1
        nodes = graph.list_nodes()
        count = 0
        for node in nodes:
            if self.register_node(node, is_initial_load=True):
                count += 1
        return count

    def register_node(self, node: Any, *, is_initial_load: bool = False) -> bool:
        if node is None:
            return False
        cid = str(getattr(node, "canonical_id", None) or getattr(node, "node_id", None) or "").strip()
        if not cid:
            return False
        attrs = getattr(node, "attributes", None)
        if not isinstance(attrs, dict) or "sentiment_score" not in attrs:
            self.quote_nodes[cid] = node
            return True

        tkr = str(attrs.get("matched_ticker") or attrs.get("ticker") or "").strip().upper()
        if tkr:
            bucket = self.news_by_ticker.setdefault(tkr, {})
            bucket[cid] = node
            if tkr in self._top_news_by_ticker:
                top_map = self._top_news_by_ticker[tkr]
                top_map[cid] = node
                if self.max_candidates > 0 and len(top_map) > self.max_candidates + 64:
                    self._dirty_tickers.add(tkr)
            elif not is_initial_load:
                self._dirty_tickers.add(tkr)
            if cid in self.untagged_news:
                self.untagged_news.pop(cid, None)
                self._top_untagged.pop(cid, None)
        else:
            self.untagged_news[cid] = node
            if self._top_untagged:
                self._top_untagged[cid] = node
                if self.max_candidates > 0 and len(self._top_untagged) > self.max_candidates + 64:
                    self._dirty_untagged = True
            elif not is_initial_load:
                self._dirty_untagged = True
        return True

    def _get_capped_bucket(
        self,
        raw_map: Dict[str, Any],
        top_map: Dict[str, Any],
        force_rebuild: bool,
    ) -> Dict[str, Any]:
        if not raw_map:
            return {}
        if self.max_candidates <= 0 or len(raw_map) <= self.max_candidates:
            return raw_map
        if force_rebuild or not top_map:
            newest = sorted(raw_map.items(), key=lambda kv: _node_sort_ts(kv[1]), reverse=True)
            top_map.clear()
            for cid, node in newest[: self.max_candidates]:
                top_map[cid] = node
        return top_map

    def get_quote_candidates(self) -> List[Any]:
        cands = list(self.quote_nodes.values())
        self.resolver_calls += 1
        self.resolver_candidates_total += len(cands)
        return cands

    def get_news_candidates(self, ticker: Optional[str]) -> List[Any]:
        t_up = str(ticker or "").strip().upper()
        merged: Dict[str, Any] = {}

        if t_up and t_up in self.news_by_ticker:
            top_tkr = self._top_news_by_ticker.setdefault(t_up, {})
            selected_tkr = self._get_capped_bucket(
                self.news_by_ticker[t_up],
                top_tkr,
                force_rebuild=(t_up in self._dirty_tickers),
            )
            self._dirty_tickers.discard(t_up)
            merged.update(selected_tkr)

        if self.untagged_news:
            selected_untagged = self._get_capped_bucket(
                self.untagged_news,
                self._top_untagged,
                force_rebuild=self._dirty_untagged,
            )
            self._dirty_untagged = False
            merged.update(selected_untagged)

        cands = list(merged.values())
        self.resolver_calls += 1
        self.resolver_candidates_total += len(cands)
        return cands


class MarketFeedCollector:
    """
    EN: Handles quote/news resolution into TemporalEventGraph, fallback quote parsing,
        verified fallback URL caching, bounded HTTP prefetching, and FeedSelfHealingService
        recovery cycles with v0.6.2 performance and published_at fixes.
    DE: Uebernimmt Kurs-/News-Aufloesung im TemporalEventGraph, Fallback-Parsing,
        Caching gepruefter Fallback-URLs, begrenztes HTTP-Prefetching und Self-Healing
        mit v0.6.2-Performance- und published_at-Korrekturen.
    """

    def __init__(
        self,
        *,
        instruments: List[InstrumentConfig],
        graph: TemporalEventGraph,
        resolver: NeuroSymbolicEntityResolver,
        self_healing: Optional[FeedSelfHealingService] = None,
        enable_self_healing: bool = True,
        ticker_to_canonical: Optional[Dict[str, str]] = None,
        canonical_to_ticker: Optional[Dict[str, str]] = None,
        latest_price_by_ticker: Optional[Dict[str, float]] = None,
        fallback_used_by_ticker: Optional[Dict[str, Dict[str, bool]]] = None,
        cached_fallback_urls: Optional[Dict[Tuple[str, str], str]] = None,
        max_concurrent_fetches: int = DEFAULT_MAX_CONCURRENT_FETCHES,
        use_cycle_node_cache: bool = True,
        max_resolver_candidates_per_ticker: int = DEFAULT_MAX_RESOLVER_CANDIDATES_PER_TICKER,
    ) -> None:
        self.instruments = instruments
        self.graph = graph
        self.resolver = resolver
        self.self_healing = self_healing
        self.enable_self_healing = enable_self_healing

        self.ticker_to_canonical = ticker_to_canonical if ticker_to_canonical is not None else {}
        self.canonical_to_ticker = canonical_to_ticker if canonical_to_ticker is not None else {}
        self.latest_price_by_ticker = latest_price_by_ticker if latest_price_by_ticker is not None else {}
        self.fallback_used_by_ticker = fallback_used_by_ticker if fallback_used_by_ticker is not None else {}
        self.cached_fallback_urls = cached_fallback_urls if cached_fallback_urls is not None else {}

        self.max_concurrent_fetches = max(1, int(max_concurrent_fetches))
        self.use_cycle_node_cache = bool(use_cycle_node_cache)
        self.max_resolver_candidates_per_ticker = max(0, int(max_resolver_candidates_per_ticker))

        self._cycle_cache: Optional[_CycleNodeCache] = None
        self._skipped_duplicate_quote_gets: int = 0

        self.last_diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports: List[Dict[str, Any]] = []
        self.last_collection_metrics: Dict[str, Any] = {}

    def mark_fallback_used(self, ticker: str, feed_kind: str) -> None:
        entry = self.fallback_used_by_ticker.setdefault(ticker, {"quote": False, "news_rss": False})
        entry[feed_kind] = True

    def get_cached_fallback(self, ticker: str, feed_kind: str) -> Optional[str]:
        return self.cached_fallback_urls.get((ticker, feed_kind))

    def cache_fallback(self, ticker: str, feed_kind: str, fallback_url: str) -> None:
        if fallback_url:
            self.cached_fallback_urls[(ticker, feed_kind)] = fallback_url

    def _fetch_node_safe(self, canonical_id: str) -> Optional[Any]:
        get_fn = getattr(self.graph, "get_node", None)
        if not callable(get_fn):
            return None
        try:
            return get_fn(canonical_id)
        except Exception:
            return None

    async def fetch_quote_with_fallback_parsers(
        self,
        ticker: str,
        url: str,
        client: httpx.AsyncClient,
    ) -> Tuple[Optional[QuoteTick], FeedDiagnostic]:
        """
        EN: Fetches a quote via fetch_quote_tick_with_diag and falls back to Stooq CSV
            or Yahoo Finance chart JSON parsing when the endpoint responded without hard HTTP/network failure.
        DE: Ruft einen Kurs ueber fetch_quote_tick_with_diag ab und nutzt bei Bedarf
            Stooq-CSV- oder Yahoo-Finance-JSON-Parsing ohne doppeltes GET auf toten Endpunkten.
        """
        tick, diag = await fetch_quote_tick_with_diag(ticker, url, client=client)
        if tick is not None:
            return tick, diag
        if not _should_try_fallback_parser(diag):
            self._skipped_duplicate_quote_gets += 1
            return None, diag
        try:
            resp = await client.get(url)
            if 200 <= resp.status_code < 300:
                parsed = parse_fallback_quote_payload(ticker=ticker, url=url, text=resp.text)
                if parsed is not None:
                    now = datetime.now(timezone.utc)
                    ok_diag = _make_feed_diagnostic(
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

    async def heal_failed_feed(
        self,
        inst: InstrumentConfig,
        kind: str,
        url: str,
        diag: FeedDiagnostic,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        EN: Triggers FeedSelfHealingService when a quote or news RSS feed fails or yields no items.
        DE: Loest FeedSelfHealingService aus, wenn ein Kurs- oder News-RSS-Feed fehlschlaegt.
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
                self.cache_fallback(inst.ticker, kind, fb_url)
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
        existing_nodes = (
            self._cycle_cache.get_quote_candidates()
            if self._cycle_cache is not None
            else self.graph.list_nodes()
        )
        decision = await self.resolver.resolve_async(
            title=tick.ticker,
            source_id=tick.source_id,
            raw_uri=tick.raw_uri,
            existing_nodes=existing_nodes,
            attributes={"ticker": tick.ticker, "price": tick.price},
        )
        self.ticker_to_canonical[tick.ticker] = decision.canonical_id
        self.canonical_to_ticker[decision.canonical_id] = tick.ticker
        self.latest_price_by_ticker[tick.ticker] = float(tick.price)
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
        if self._cycle_cache is not None:
            self._cycle_cache.register_node(self._fetch_node_safe(decision.canonical_id))
        return decision.canonical_id

    async def ingest_news(self, event: NewsEvent) -> str:
        existing_nodes = (
            self._cycle_cache.get_news_candidates(event.matched_ticker)
            if self._cycle_cache is not None
            else self.graph.list_nodes()
        )
        decision = await self.resolver.resolve_async(
            title=event.headline,
            source_id=event.source_id,
            raw_uri=event.raw_uri,
            existing_nodes=existing_nodes,
            attributes={
                "headline": event.headline,
                "sentiment_score": event.sentiment_score,
                "matched_ticker": event.matched_ticker,
            },
        )
        raw_pub = getattr(event, "published_at", None) or getattr(event, "valid_time", None)
        pub_utc = _ensure_utc(raw_pub)
        obs_attrs: Dict[str, Any] = {
            "headline": event.headline,
            "sentiment_score": event.sentiment_score,
            "matched_ticker": event.matched_ticker,
        }
        # EN: Persist ISO UTC published_at inside node attributes for EntityNodeNewsIndex and time-decay.
        # DE: ISO-UTC published_at direkt in Knotenattributen fuer EntityNodeNewsIndex und Time-Decay speichern.
        if pub_utc is not None:
            obs_attrs["published_at"] = pub_utc.isoformat()

        valid_dt = getattr(event, "valid_time", None) or pub_utc or datetime.now(timezone.utc)
        self.graph.ingest_observation(
            EntityObservation(
                canonical_id=decision.canonical_id,
                source_id=event.source_id,
                raw_uri=event.raw_uri,
                title=event.headline,
                attributes=obs_attrs,
                valid_time=valid_dt,
                transaction_time=event.transaction_time,
            )
        )
        if self._cycle_cache is not None:
            self._cycle_cache.register_node(self._fetch_node_safe(decision.canonical_id))
        return decision.canonical_id

    async def _prefetch_primary_feeds(
        self,
        client: httpx.AsyncClient,
    ) -> Tuple[
        Dict[str, Tuple[Optional[QuoteTick], FeedDiagnostic, bool, str]],
        Dict[str, Tuple[List[NewsEvent], FeedDiagnostic, bool, str]],
    ]:
        """
        EN: Prefetches primary or cached quote/news endpoints with bounded async concurrency
            while keeping all SQLite graph mutations sequential.
        DE: Laedt primaere oder gecachte Kurs-/News-Endpunkte begrenzt parallel vor;
            alle SQLite-Graph-Schreibzugriffe bleiben strikt sequentiell.
        """
        sem = asyncio.Semaphore(self.max_concurrent_fetches)
        prefetched_quotes: Dict[str, Tuple[Optional[QuoteTick], FeedDiagnostic, bool, str]] = {}
        prefetched_news: Dict[str, Tuple[List[NewsEvent], FeedDiagnostic, bool, str]] = {}

        async def _fetch_quote_job(inst: InstrumentConfig) -> None:
            cached_url = self.get_cached_fallback(inst.ticker, "quote") if self.enable_self_healing else None
            target_url = cached_url or inst.quote_url
            if not target_url:
                return
            is_cached = bool(cached_url)
            async with sem:
                try:
                    if is_cached:
                        tick, diag = await self.fetch_quote_with_fallback_parsers(
                            inst.ticker, target_url, client=client
                        )
                    else:
                        tick, diag = await fetch_quote_tick_with_diag(inst.ticker, target_url, client=client)
                except Exception as exc:
                    tick = None
                    diag = _make_feed_diagnostic(
                        ticker=inst.ticker,
                        feed_kind="quote",
                        source_id="prefetch_error",
                        url=target_url,
                        ok=False,
                        status_code=None,
                        error=str(exc),
                        fetched_at=datetime.now(timezone.utc),
                    )
                prefetched_quotes[inst.ticker] = (tick, diag, is_cached, target_url)

        async def _fetch_news_job(inst: InstrumentConfig) -> None:
            if not inst.news_rss_url:
                return
            cached_url = self.get_cached_fallback(inst.ticker, "news_rss") if self.enable_self_healing else None
            target_url = cached_url or inst.news_rss_url
            is_cached = bool(cached_url)
            async with sem:
                try:
                    events, diag = await fetch_news_events_with_diag(
                        target_url, ticker=inst.ticker, client=client
                    )
                except Exception as exc:
                    events = []
                    diag = _make_feed_diagnostic(
                        ticker=inst.ticker,
                        feed_kind="news_rss",
                        source_id="prefetch_error",
                        url=target_url,
                        ok=False,
                        status_code=None,
                        error=str(exc),
                        fetched_at=datetime.now(timezone.utc),
                    )
                prefetched_news[inst.ticker] = (events, diag, is_cached, target_url)

        jobs: List[Any] = []
        for inst in self.instruments:
            jobs.append(_fetch_quote_job(inst))
            jobs.append(_fetch_news_job(inst))
        if jobs:
            await asyncio.gather(*jobs)
        return prefetched_quotes, prefetched_news

    async def collect_live_cycle(self) -> Dict[str, int]:
        """
        EN: Executes a live collection cycle for quotes and news feeds with single-pass
            in-memory node indexing, bounded HTTP prefetch, cached fallback recovery, and metrics.
        DE: Fuehrt einen Live-Erfassungszyklus mit Einmal-Knotenindex, begrenztem HTTP-Prefetch,
            gecachter Fallback-Wiederherstellung und Telemetrie-Metriken aus.
        """
        t_start = time.perf_counter()
        quotes_ingested = 0
        news_ingested = 0
        healed_retries = 0
        cached_hits = 0
        diagnostics: List[FeedDiagnostic] = []
        self.last_healing_reports = []
        self._skipped_duplicate_quote_gets = 0

        cache: Optional[_CycleNodeCache] = None
        if self.use_cycle_node_cache:
            cache = _CycleNodeCache(max_candidates_per_ticker=self.max_resolver_candidates_per_ticker)
            cache.load_from_graph(self.graph)
            self._cycle_cache = cache
        else:
            self._cycle_cache = None

        limits = httpx.Limits(
            max_connections=max(4, self.max_concurrent_fetches * 2),
            max_keepalive_connections=max(2, self.max_concurrent_fetches),
        )
        fetch_seconds = 0.0
        ingest_start = t_start

        try:
            async with httpx.AsyncClient(
                timeout=15.0,
                follow_redirects=True,
                headers=DEFAULT_HEADERS,
                limits=limits,
            ) as client:
                use_prefetch = self.max_concurrent_fetches > 1 and len(self.instruments) > 1
                prefetched_quotes: Dict[str, Tuple[Optional[QuoteTick], FeedDiagnostic, bool, str]] = {}
                prefetched_news: Dict[str, Tuple[List[NewsEvent], FeedDiagnostic, bool, str]] = {}
                if use_prefetch:
                    t_fetch_start = time.perf_counter()
                    prefetched_quotes, prefetched_news = await self._prefetch_primary_feeds(client)
                    fetch_seconds = time.perf_counter() - t_fetch_start

                ingest_start = time.perf_counter()
                for inst in self.instruments:
                    self.fallback_used_by_ticker[inst.ticker] = {"quote": False, "news_rss": False}
                    tick: Optional[QuoteTick] = None
                    primary_diag: Optional[FeedDiagnostic] = None
                    cached_quote_url = (
                        self.get_cached_fallback(inst.ticker, "quote") if self.enable_self_healing else None
                    )
                    pq_entry = prefetched_quotes.get(inst.ticker)

                    # 1. Cached quote fallback attempt.
                    if cached_quote_url:
                        if pq_entry is not None and pq_entry[2]:
                            tick, c_diag = pq_entry[0], pq_entry[1]
                        else:
                            tick, c_diag = await self.fetch_quote_with_fallback_parsers(
                                inst.ticker, cached_quote_url, client=client
                            )
                        diagnostics.append(c_diag)
                        if tick is not None:
                            self.mark_fallback_used(inst.ticker, "quote")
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
                            self.cached_fallback_urls.pop((inst.ticker, "quote"), None)

                    # 2. Primary quote endpoint.
                    if tick is None and inst.quote_url:
                        if pq_entry is not None and not pq_entry[2]:
                            tick, primary_diag = pq_entry[0], pq_entry[1]
                        else:
                            tick, primary_diag = await fetch_quote_tick_with_diag(
                                inst.ticker, inst.quote_url, client=client
                            )
                        diagnostics.append(primary_diag)
                        if tick is not None:
                            await self.ingest_quote(tick)
                            quotes_ingested += 1

                    # 3. Configured fallback quote URL.
                    if tick is None and inst.fallback_quote_url:
                        tick, fb_diag = await self.fetch_quote_with_fallback_parsers(
                            inst.ticker, inst.fallback_quote_url, client=client
                        )
                        diagnostics.append(fb_diag)
                        if tick is not None:
                            self.mark_fallback_used(inst.ticker, "quote")
                            await self.ingest_quote(tick)
                            quotes_ingested += 1

                    # 4. Self-healing quote recovery.
                    if tick is None and inst.quote_url and primary_diag is not None and not primary_diag.ok:
                        rep = await self.heal_failed_feed(
                            inst, "quote", inst.quote_url, primary_diag, client=client
                        )
                        fb_url = (rep or {}).get("result", {}).get("fallback_url") if isinstance(rep, dict) else None
                        if fb_url:
                            rtick, rdiag = await self.fetch_quote_with_fallback_parsers(
                                inst.ticker, fb_url, client=client
                            )
                            diagnostics.append(rdiag)
                            if rtick is not None:
                                self.mark_fallback_used(inst.ticker, "quote")
                                await self.ingest_quote(rtick)
                                quotes_ingested += 1
                                healed_retries += 1
                                if isinstance(rep, dict):
                                    rep["retried_items"] = 1
                                    rep["parsed_price"] = rtick.price

                    # 5. News RSS collection (cached fallback -> primary -> self-healing).
                    if inst.news_rss_url:
                        rss_handled = False
                        cached_rss_url = (
                            self.get_cached_fallback(inst.ticker, "news_rss")
                            if self.enable_self_healing
                            else None
                        )
                        pn_entry = prefetched_news.get(inst.ticker)

                        if cached_rss_url:
                            if pn_entry is not None and pn_entry[2]:
                                revents, cr_diag = pn_entry[0], pn_entry[1]
                            else:
                                revents, cr_diag = await fetch_news_events_with_diag(
                                    cached_rss_url, ticker=inst.ticker, client=client
                                )
                            diagnostics.append(cr_diag)
                            if cr_diag.ok and len(revents) > 0:
                                self.mark_fallback_used(inst.ticker, "news_rss")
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
                                rss_handled = True
                            else:
                                self.cached_fallback_urls.pop((inst.ticker, "news_rss"), None)

                        if not rss_handled:
                            if pn_entry is not None and not pn_entry[2]:
                                events, n_diag = pn_entry[0], pn_entry[1]
                            else:
                                events, n_diag = await fetch_news_events_with_diag(
                                    inst.news_rss_url, ticker=inst.ticker, client=client
                                )
                            diagnostics.append(n_diag)
                            for ev in events:
                                await self.ingest_news(ev)
                                news_ingested += 1
                            if not n_diag.ok or len(events) == 0:
                                rep = await self.heal_failed_feed(
                                    inst, "news_rss", inst.news_rss_url, n_diag, client=client
                                )
                                fb_url = (
                                    (rep or {}).get("result", {}).get("fallback_url")
                                    if isinstance(rep, dict)
                                    else None
                                )
                                if fb_url:
                                    revents, rdiag = await fetch_news_events_with_diag(
                                        fb_url, ticker=inst.ticker, client=client
                                    )
                                    diagnostics.append(rdiag)
                                    for rev in revents:
                                        await self.ingest_news(rev)
                                        news_ingested += 1
                                    if isinstance(rep, dict):
                                        rep["retried_items"] = len(revents)
                                    if revents:
                                        self.mark_fallback_used(inst.ticker, "news_rss")
                                        healed_retries += 1
        finally:
            self._cycle_cache = None

        total_seconds = time.perf_counter() - t_start
        ingest_seconds = time.perf_counter() - ingest_start
        res_calls = cache.resolver_calls if cache is not None else 0
        res_avg = (cache.resolver_candidates_total / res_calls) if (cache is not None and res_calls > 0) else 0.0
        quote_fb_tickers = sorted(
            t for t, fl in self.fallback_used_by_ticker.items() if isinstance(fl, dict) and fl.get("quote")
        )
        news_fb_tickers = sorted(
            t for t, fl in self.fallback_used_by_ticker.items() if isinstance(fl, dict) and fl.get("news_rss")
        )

        self.last_diagnostics = diagnostics
        self.last_collection_metrics = {
            "version": VERSION,
            "prefetch_concurrency": self.max_concurrent_fetches,
            "use_cycle_node_cache": self.use_cycle_node_cache,
            "max_resolver_candidates_per_ticker": self.max_resolver_candidates_per_ticker,
            "list_nodes_calls": cache.list_nodes_calls if cache is not None else None,
            "resolver_calls": res_calls,
            "resolver_candidates_avg": round(res_avg, 2),
            "fetch_seconds": round(fetch_seconds, 3),
            "ingest_seconds": round(ingest_seconds, 3),
            "total_seconds": round(total_seconds, 3),
            "skipped_duplicate_quote_gets": self._skipped_duplicate_quote_gets,
            "quote_fallback_tickers": quote_fb_tickers,
            "news_fallback_tickers": news_fb_tickers,
        }
        return {
            "quotes_ingested": quotes_ingested,
            "news_ingested": news_ingested,
            "healing_attempts": len(self.last_healing_reports),
            "healed_retries": healed_retries,
            "cached_hits": cached_hits,
        }
