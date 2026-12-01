# File: README.md
# Version: 0.1.1 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer

# wirtschaft-analyzer (DE / EN)

**DE:** Empirischer Test- und Benchmark-Polygontest für **PyCognition** zur Erfassung von Markt- und Nachrichtenströmen, bitemporaler Ereignismodellierung, Hypothesengenerierung und geschlossener Verifikation.  
**EN:** Empirical testbed and forecasting benchmark for **PyCognition** covering market quote and news ingestion, bitemporal event graph tracking, hypothesis generation, and closed-loop verification.

- **Author / Autor:** Oleh Riabtsev (`MasterUaKi`)
- **Framework Dependency / Framework-Abhängigkeit:** `pycognition` (`https://github.com/MasterUaKi/pycognition`)
- **License / Lizenz:** LGPL-3.0-or-later

<!-- WIRTSCHAFT_ANALYZER_V036_START -->
## Wirtschaft Analyzer v0.3.6 — Modular Closed-Loop Pipeline & Daily Capital Tracker

*Release date: `2026-12-01` | Package version: `0.3.6` | Author: Oleh Riabtsev (`MasterUaKi`)*

### 1. Modular Architecture (`v0.3.6`, every module <= 500 lines)

- **`src/wirtschaft_analyzer/feed_collector.py` (`MarketFeedCollector`):** Ingests live quotes and RSS headlines into `TemporalEventGraph`, parses Stooq CSV / Yahoo chart JSON fallbacks, caches verified fallback endpoints, and triggers `FeedSelfHealingService`.
- **`src/wirtschaft_analyzer/reconciliation_engine.py` (`SkillReconciliationManager`):** Executes versioned System 1 skills (`VersionedSkillRegistry`), handles deterministic rollbacks, logs `BUY`/`SELL`/`HOLD` decisions, and runs `reconcile_and_evolve()` via `SkillEvolutionEngine`.
- **`src/wirtschaft_analyzer/pipeline.py` (`MarketForecastPipeline`):** Compact closed-loop orchestrator coordinating feed collection, neuro-symbolic & semantic forecasting, probability calibration, verification, and monthly retrospectives.
- **`src/wirtschaft_analyzer/capital_tracker.py` (`compute_cumulative_capital_report`):** Tracks cumulative EUR principal from daily `17.0 EUR` contributions (`~510 EUR/month` starting `2026-11-30`) alongside strategy signal PnL, ROI, hit rate, and per-ticker returns.

### 2. Diversified 10-Stock Watchlist (`config/watchlist.json`)

- **DAX / XETRA (5):** `SAP.DE` (SAP SE), `SIE.DE` (Siemens AG), `ALV.DE` (Allianz SE), `DTE.DE` (Deutsche Telekom AG), `MBG.DE` (Mercedes-Benz Group AG).
- **US Equities (5):** `NVDA.US` (NVIDIA Corp.), `MSFT.US` (Microsoft Corp.), `AAPL.US` (Apple Inc.), `AMZN.US` (Amazon.com Inc.), `JNJ.US` (Johnson & Johnson).

### 3. Daily Automation Runner (`scripts/run_daily.py`) & Test Suites

```powershell
cd C:\Entwiklung\wirtschaft-analyzer
.\.venv\Scripts\python.exe scripts/run_daily.py --data-dir data/live_10_stocks --daily-eur 17.0 --position-weight 0.10
```

- **Daily Artifacts:** Writes timestamped JSON and Markdown summaries to `data/live_10_stocks/daily_reports/daily_YYYY-MM-DD.{json,md}`.
- **Offline Pytest Coverage (8/8 passing):** `tests/test_reconcile_and_skills.py`, `tests/test_feed_healing.py`, and `tests/test_strategy_and_retrospective.py` with `asyncio_default_fixture_loop_scope = "function"`.
- *Note: `BUY`/`SELL`/`HOLD` signals and capital metrics are analytical research outputs only and do not constitute investment advice.*

### 4. PyCognition Ecosystem & Related Repositories

- **PyCognition (Core Framework):** [`https://github.com/MasterUaKi/pycognition`](https://github.com/MasterUaKi/pycognition) — Neuro-symbolic runtime (`v1.4.9`), bitemporal event graph, AST-guarded skill crystallization, versioning, and evolution engine.
- **Wirtschaft Analyzer (`wirtschaft-analyzer`):** [`https://github.com/MasterUaKi/wirtschaft-analyzer`](https://github.com/MasterUaKi/wirtschaft-analyzer) — Modular closed-loop stock & news forecasting pipeline (`v0.3.6`).
- **GrandHarvester (`grant-harvester`):** [`https://github.com/MasterUaKi/grant-harvester`](https://github.com/MasterUaKi/grant-harvester) — Automated grant discovery and harvesting workflows combining PyCognition capabilities with browser automation.
- **AcademicJob (`academic-job-harvester`):** [`https://github.com/MasterUaKi/academic-job-harvester`](https://github.com/MasterUaKi/academic-job-harvester) — Academic job discovery, CV matching, cover-letter generation, and H1–H3 horizon digest workflows powered by PyCognition.
<!-- WIRTSCHAFT_ANALYZER_V036_END -->
