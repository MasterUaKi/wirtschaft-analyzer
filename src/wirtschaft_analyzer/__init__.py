# File: src/wirtschaft_analyzer/__init__.py
# Version: 0.1.1 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Empirical market and news testbed for the PyCognition neuro-symbolic framework.
# DE: Empirisches Markt- und Nachrichten-Testbed für das neuro-symbolische Framework PyCognition.

from wirtschaft_analyzer.models import InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.pipeline import MarketForecastPipeline

__version__ = "0.1.1"
__author__ = "Oleh Riabtsev (MasterUaKi)"
__license__ = "LGPL-3.0-or-later"

__all__ = [
    "InstrumentConfig",
    "MarketForecastPipeline",
    "NewsEvent",
    "QuoteTick",
]
