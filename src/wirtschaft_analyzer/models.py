# File: src/wirtschaft_analyzer/models.py
# Version: 0.2.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Domain data models for tracked instruments, market ticks, news events, and feed diagnostics.
# DE: Domänen-Datenmodelle für beobachtete Instrumente, Kursticker, Nachrichten und Feed-Diagnosen.

from __future__ import annotations

from datetime import datetime, timezone
from typing import List, Optional
from pydantic import BaseModel, Field


class InstrumentConfig(BaseModel):
    """
    EN: Configuration of a monitored financial instrument and its primary/fallback data feeds.
    DE: Konfiguration eines beobachteten Finanzinstruments und seiner Primär-/Fallback-Quellen.
    """
    ticker: str
    canonical_name: str
    aliases: List[str] = Field(default_factory=list)
    quote_url: Optional[str] = None
    fallback_quote_url: Optional[str] = None
    news_rss_url: Optional[str] = None


class QuoteTick(BaseModel):
    """
    EN: Bitemporal market quote observation for a financial instrument.
    DE: Bitemporale Kursbeobachtung für ein Finanzinstrument.
    """
    ticker: str
    source_id: str
    raw_uri: str
    price: float
    open_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    volume: Optional[float] = None
    valid_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    transaction_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class NewsEvent(BaseModel):
    """
    EN: Market or instrument-linked news headline event with bitemporal timestamps.
    DE: Markt- oder instrumentbezogenes Nachrichtenereignis mit bitemporalen Zeitstempeln.
    """
    headline: str
    source_id: str
    raw_uri: str
    sentiment_score: float = Field(default=0.0, ge=-1.0, le=1.0)
    matched_ticker: Optional[str] = None
    valid_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    transaction_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class FeedDiagnostic(BaseModel):
    """
    EN: Structured telemetry record for a single feed fetch attempt (status, item count, error).
    DE: Strukturierter Telemetrieeintrag für einen Feed-Abruf (Status, Anzahl, Fehler).
    """
    ticker: str
    feed_kind: str
    url: str
    ok: bool
    http_status: Optional[int] = None
    items_parsed: int = 0
    error: Optional[str] = None
