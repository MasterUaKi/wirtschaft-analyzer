# File: src/wirtschaft_analyzer/models.py
# Version: 0.1.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer

from __future__ import annotations

from datetime import datetime, timezone
from typing import List, Optional
from pydantic import BaseModel, Field


class InstrumentConfig(BaseModel):
    """Конфигурация отслеживаемого финансового инструмента и его потоков данных."""
    ticker: str
    canonical_name: str
    aliases: List[str] = Field(default_factory=list)
    quote_url: Optional[str] = None
    news_rss_url: Optional[str] = None


class QuoteTick(BaseModel):
    """Наблюдение котировки инструмента с битемпоральными метками."""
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
    """Новостное событие, связанное с рынком или конкретным инструментом."""
    headline: str
    source_id: str
    raw_uri: str
    sentiment_score: float = Field(default=0.0, ge=-1.0, le=1.0)
    matched_ticker: Optional[str] = None
    valid_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    transaction_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
