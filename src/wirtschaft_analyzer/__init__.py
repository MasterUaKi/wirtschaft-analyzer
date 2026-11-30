# File: src/wirtschaft_analyzer/__init__.py
# Version: 0.1.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer

"""
wirtschaft_analyzer: Эмпирический полигон сбора котировок и новостей
для тестирования и развития нейро-символического фреймворка PyCognition.
"""

from wirtschaft_analyzer.models import InstrumentConfig, NewsEvent, QuoteTick
from wirtschaft_analyzer.pipeline import MarketForecastPipeline

__version__ = "0.1.0"
__author__ = "Oleh Riabtsev (MasterUaKi)"
__license__ = "LGPL-3.0-or-later"

__all__ = [
    "InstrumentConfig",
    "MarketForecastPipeline",
    "NewsEvent",
    "QuoteTick",
]
