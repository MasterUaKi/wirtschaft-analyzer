# File: scripts/update_readme.py
# Version: 0.3.6 | Release Date: 2026-12-02
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Audits README.md and generates an exhaustive 1,500+ line project manual with Mermaid/ASCII infographics & AST API docs.
# DE: Prüft README.md und erzeugt ein umfassendes 1.500+-Zeilen-Handbuch mit Mermaid-/ASCII-Infografiken & AST-API-Doku.

from __future__ import annotations

import argparse
import ast
import json
import re
from pathlib import Path
from textwrap import dedent
from typing import List, Tuple

MANAGED_START = "<!-- WIRTSCHAFT_ANALYZER_README_START -->"
MANAGED_END = "<!-- WIRTSCHAFT_ANALYZER_README_END -->"


def audit_readme(content: str) -> List[str]:
    findings: List[str] = []
    old_versions = sorted(set(re.findall(r"\bv?0\.3\.[0-5]\b", content)))
    if old_versions:
        findings.append(f"Normalized older 0.3.x version tags: {', '.join(old_versions)}")

    markers = [
        ("```mermaid", "Mermaid architecture, sequence, state & timeline diagrams"),
        ("TokenEconomicsTracker", "Token & cost economics module documentation"),
        ("synthesize_skill_from_mismatches", "Overconfidence min_prob skill code adaptation"),
        ("NVDA.US", "10-stock DAX & US diversified portfolio table"),
        ("CREATE TABLE IF NOT EXISTS token_runs", "SQLite DDL schemas for journal & token ledger"),
        ("pycognition", "PyCognition core framework reference"),
        ("grant-harvester", "GrandHarvester ecosystem link"),
        ("academic-job-harvester", "AcademicJob ecosystem link"),
    ]
    for needle, label in markers:
        if needle not in content:
            findings.append(f"Added missing documentation block: {label}")

    if not findings:
        findings.append("All v0.3.6 sections present; refreshing full manual and AST API catalog.")
    return findings


def _format_fn_signature(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    prefix = "async def " if isinstance(node, ast.AsyncFunctionDef) else "def "
    parts: List[str] = []
    all_args = list(node.args.posonlyargs) + list(node.args.args)
    for arg in all_args:
        ann = f": {ast.unparse(arg.annotation)}" if arg.annotation is not None else ""
        parts.append(f"{arg.arg}{ann}")
    if node.args.vararg is not None:
        parts.append(f"*{node.args.vararg.arg}")
    elif node.args.kwonlyargs:
        parts.append("*")
    for kw in node.args.kwonlyargs:
        ann = f": {ast.unparse(kw.annotation)}" if kw.annotation is not None else ""
        parts.append(f"{kw.arg}{ann}")
    if node.args.kwarg is not None:
        parts.append(f"**{node.args.kwarg.arg}")
    ret = f" -> {ast.unparse(node.returns)}" if node.returns is not None else ""
    return f"{prefix}{node.name}({', '.join(parts)}){ret}"


def _build_ast_api_catalog(repo_root: Path) -> str:
    groups = [
        ("Core Package (`src/wirtschaft_analyzer/`)", sorted((repo_root / "src" / "wirtschaft_analyzer").glob("*.py"))),
        ("Automation Scripts (`scripts/`)", sorted((repo_root / "scripts").glob("*.py"))),
        ("Verification Test Suites (`tests/`)", sorted((repo_root / "tests").glob("*.py"))),
    ]
    out: List[str] = [
        "---",
        "",
        "## 4. Complete Module, Script & Test AST API Reference",
        "",
        "This catalog is automatically extracted via Python `ast` from the repository source tree so every class, method signature, test case, and line metric matches the live codebase:",
        "",
    ]
    for group_title, files in groups:
        out.append(f"### {group_title}")
        out.append("")
        if not files:
            out.append("- *No Python files discovered in this directory during generation.*")
            out.append("")
            continue
        out.append("| File | Lines | Classes | Top-Level Functions / Tests |")
        out.append("| :--- | :---: | :---: | :---: |")
        parsed_files = []
        for fpath in files:
            src = fpath.read_text(encoding="utf-8")
            line_cnt = len(src.splitlines())
            tree = ast.parse(src, filename=str(fpath))
            classes = [n for n in tree.body if isinstance(n, ast.ClassDef)]
            funcs = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
            rel_name = fpath.relative_to(repo_root).as_posix()
            out.append(f"| `{rel_name}` | {line_cnt} | {len(classes)} | {len(funcs)} |")
            parsed_files.append((rel_name, line_cnt, tree, classes, funcs))
        out.append("")

        for rel_name, line_cnt, tree, classes, funcs in parsed_files:
            out.append(f"#### `{rel_name}` (`{line_cnt}` lines)")
            out.append("")
            mod_doc = ast.get_docstring(tree)
            if mod_doc:
                out.append(f"> {mod_doc.splitlines()[0]}")
                out.append("")
            for cls in classes:
                bases = [ast.unparse(b) for b in cls.bases]
                base_str = f"({', '.join(bases)})" if bases else ""
                out.append(f"- **`class {cls.name}{base_str}`**")
                cls_doc = ast.get_docstring(cls)
                if cls_doc:
                    for dline in cls_doc.splitlines():
                        if dline.strip():
                            out.append(f"  - *{dline.strip()}*")
                for item in cls.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        out.append(f"  - `{_format_fn_signature(item)}`")
                        mdoc = ast.get_docstring(item)
                        if mdoc:
                            out.append(f"    - {mdoc.splitlines()[0].strip()}")
            for fn in funcs:
                out.append(f"- `{_format_fn_signature(fn)}`")
                fdoc = ast.get_docstring(fn)
                if fdoc:
                    for dline in fdoc.splitlines():
                        if dline.strip():
                            out.append(f"  - {dline.strip()}")
            out.append("")
    return "\n".join(out).strip()


def _build_overview_and_diagrams() -> str:
    return dedent(
        """
        # Wirtschaft Analyzer (`wirtschaft-analyzer`)

        [![Version](https://img.shields.io/badge/version-0.3.6-blue.svg)]([https://github.com/MasterUaKi/wirtschaft-analyzer](https://github.com/MasterUaKi/wirtschaft-analyzer))
        [![Release Date](https://img.shields.io/badge/release-2026--12--02-informational.svg)](https://github.com/MasterUaKi/wirtschaft-analyzer)
        [![PyCognition Core](https://img.shields.io/badge/PyCognition-v1.4.9-purple.svg)](https://github.com/MasterUaKi/pycognition)
        [![Python](https://img.shields.io/badge/python-3.11%2B%20%7C%203.14-green.svg)](https://www.python.org/)
        [![Tests](https://img.shields.io/badge/pytest-16%2F16%20passing-brightgreen.svg)](#6-live-10-stock-portfolio-benchmarks--adaptive-skill-evolution)
        [![License: LGPL v3](https://img.shields.io/badge/License-LGPL_v3-orange.svg)](https://www.gnu.org/licenses/lgpl-3.0)

        **Closed-Loop Neuro-Symbolic Equity & News Forecasting Platform with Self-Healing Market Feeds, AST-Guarded System 1 Skill Evolution, Overconfidence Threshold Adaptation, Cumulative EUR Capital Accounting, and Real-Time LLM Token Economics.**

        > **Analytical Research Disclaimer:** All `BUY` / `SELL` / `HOLD` signals, calibrated probabilities, simulated equity curves, and token cost benchmarks generated by `wirtschaft-analyzer` are quantitative research outputs for algorithmic evaluation only and do not constitute investment advice.

        ---

        ## Table of Contents

        - [1. Executive Overview & Closed-Loop Architecture](#1-executive-overview--closed-loop-architecture)
        - [2. Daily Execution Sequence & Skill Lifecycle Diagrams](#2-daily-execution-sequence--skill-lifecycle-diagrams)
        - [3. Configuration Reference & SQLite Persistence Schemas](#3-configuration-reference--sqlite-persistence-schemas)
        - [4. Complete Module, Script & Test AST API Reference](#4-complete-module-script--test-ast-api-reference)
        - [5. Diversified 10-Stock DAX & US Portfolio Specification](#5-diversified-10-stock-dax--us-portfolio-specification)
        - [6. Live 10-Stock Portfolio Benchmarks & Adaptive Skill Evolution](#6-live-10-stock-portfolio-benchmarks--adaptive-skill-evolution)
        - [7. Token & Cost Economics Infographic](#7-token--cost-economics-infographic)
        - [8. Chronological Changelog & Release Timeline (`v0.1.0` – `v0.3.6`)](#8-chronological-changelog--release-timeline-v010--v036)
        - [9. Quickstart, CLI Reference & PyCognition Ecosystem](#9-quickstart-cli-reference--pycognition-ecosystem)

        ---

        ## 1. Executive Overview & Closed-Loop Architecture

        `wirtschaft-analyzer` couples fast deterministic **System 1 skills** (AST-validated Python decision functions executed locally with zero token cost) with deliberative **System 2 reasoning** (target-filtered semantic inference via DeepSeek, probability calibration, monthly retrospective slicing, and automated skill synthesis) on top of [`PyCognition v1.4.9`](https://github.com/MasterUaKi/pycognition):

        - **Resilient Dual-Source Ingestion:** Fetches live equity quotes and Google News RSS headlines across **10 DAX and US blue-chip tickers**, healing broken endpoints via Yahoo Finance chart JSON and Stooq CSV fallbacks while persisting verified fallback URLs.
        - **Bitemporal Knowledge Graph:** Stores every price tick and news sentiment item inside `TemporalEventGraph` with strict valid-time and transaction-time tracking.
        - **Calibrated Dual-System Forecasting:** Blends symbolic momentum/shock rules with target-entity filtered `DeepSeekSemanticPredictor` outputs and damps overconfident estimates via `ProbabilityCalibrator`.
        - **Self-Evolving System 1 Skills:** Reconciles prior predictions against observed market moves, diagnoses overconfidence mismatches in `System2RuleSynthesizer`, and synthesizes/activates new skill versions (`v1.1.0 -> v1.2.0 -> v1.3.0`) with tighter embedded `min_prob` guards.
        - **Full Financial & Token Telemetry:** Tracks cumulative daily `17.0 EUR` contributions (`~510 EUR/month` since `2026-11-30`) alongside real-time LLM token consumption and savings relative to both `deepseek-chat` and `openai-o1-pro`.

        ```mermaid
        flowchart TB
            subgraph INGEST["1. Market Ingestion & Self-Healing Layer"]
                QSRC["Yahoo Finance Chart JSON / Stooq CSV"] --> FC["MarketFeedCollector"]
                NSRC["Google News RSS Feeds (DE & US)"] --> FC
                FC <--> HEAL["FeedSelfHealingService & Cached Fallback URLs"]
            end

            subgraph MEMORY["2. Bitemporal Memory & Dual-System Inference"]
                FC --> TEG["TemporalEventGraph (PyCognition)"]
                TEG --> S1R["Symbolic Rules: SentimentMomentum & NewsShock"]
                TEG --> S2L["System 2: DeepSeekSemanticPredictor (Target-Filtered)"]
                S1R --> CAL["ProbabilityCalibrator & HypothesisEvaluator"]
                S2L --> CAL
            end

            subgraph EXEC["3. Signal Policy & Versioned Skill Execution"]
                CAL --> SIG["StrategySignalEngine (BUY / SELL / HOLD)"]
                SIG --> SKILL["Active System 1 Skill (VersionedSkillRegistry)"]
                SKILL --> JRN["DecisionJournalStore (decision_journal.db)"]
            end

            subgraph EVOLVE["4. Reconciliation, Overconfidence Guard & Telemetry"]
                JRN --> REC["SkillReconciliationManager"]
                REC --> SYN["System2RuleSynthesizer + SkillEvolutionEngine"]
                SYN -- "Embeds raised min_prob in run_system1(ctx)" --> SKILL
                JRN --> CAP["Capital Tracker (17.0 EUR/day, 10% weight)"]
                S2L --> TOK["TokenEconomicsTracker (token_ledger.db)"]
            end
        ```

        ---

        ## 2. Daily Execution Sequence & Skill Lifecycle Diagrams

        ### Daily Closed-Loop Execution Sequence (`scripts/run_daily.py`)

        ```mermaid
        sequenceDiagram
            autonumber
            participant CLI as scripts/run_daily.py
            participant CFG as strategy_and_retrospective.json
            participant FC as MarketFeedCollector
            participant REC as SkillReconciliationManager
            participant SYN as System2RuleSynthesizer
            participant REG as VersionedSkillRegistry
            participant LLM as DeepSeekUsageInterceptor
            participant LED as Token & Capital Trackers

            CLI->>CFG: Load signal_policy, capital_plan & token_pricing
            CLI->>FC: collect_live_cycle() across 10 DAX/US tickers
            FC-->>CLI: quotes_ingested=10, news_ingested=714..850
            CLI->>REC: reconcile_and_evolve(next_skill_version=auto)
            REC->>REC: Verify prior forecasts vs latest prices & sentiment
            alt Overconfidence Mismatches Found
                REC->>SYN: synthesize_skill_from_mismatches(observations)
                SYN-->>REC: AST-safe run_system1(ctx) with raised min_prob
                REC->>REG: register_candidate() & activate(next_version)
            end
            CLI->>LLM: generate_hypotheses() with HTTP token hook
            LLM-->>CLI: New hypotheses + exact prompt/completion tokens
            CLI->>LED: record_run() & compute_cumulative_capital_report()
            LED-->>CLI: Write daily_YYYY-MM-DD.json & daily_YYYY-MM-DD.md
        ```

        ### System 1 Skill Registry State Lifecycle (`PyCognition v1.4.9`)

        ```mermaid
        stateDiagram-v2
            [*] --> Candidate: register_candidate(source_code)
            Candidate --> Rejected: AST Security Violation (ast.NodeVisitor)
            Candidate --> Active: activate(version) & SHA-256 Seal
            Active --> Deprecated: activate(newer_version)
            Active --> RolledBack: rollback(target_version, reason)
            Deprecated --> Active: rollback(target_version)
            RolledBack --> [*]
        ```
        """
    ).strip()


def _build_configs_and_schemas(repo_root: Path) -> str:
    cfg_file = repo_root / "config" / "strategy_and_retrospective.json"
    cfg_pretty = (
        cfg_file.read_text(encoding="utf-8").strip()
        if cfg_file.exists()
        else json.dumps({"version": "0.3.6"}, indent=2)
    )
    return dedent(
        f"""
        ---

        ## 3. Configuration Reference & SQLite Persistence Schemas

        ### Active Strategy, Capital & Token Pricing Configuration (`config/strategy_and_retrospective.json`)

        ```json
        {cfg_pretty}
        ```

        ### Parameter Dictionary & Behavioral Impact

        | Section | Key | Current Value | Operational Effect |
        | :--- | :--- | :---: | :--- |
        | `forecasting` | `default_horizon_seconds` | `86400` | 24-hour evaluation horizon for directional equity hypotheses |
        | `forecasting` | `min_matched_headlines_for_directional` | `3` | Minimum ticker-matched headlines required to emit a directional hypothesis |
        | `calibration` | `min_samples` / `learning_rate` | `3` / `0.35` | Online empirical probability calibration damping overconfident scores |
        | `signal_policy` | `min_calibrated_probability` | `0.62` | Minimum calibrated probability required before `BUY` or `SELL` entry |
        | `signal_policy` | `min_buy_delta_pct` / `max_sell_delta_pct` | `+0.80%` / `-0.80%` | Minimum expected price move magnitude to filter low-amplitude noise |
        | `signal_policy` | `min_matched_headlines` | `25` | Minimum corroborating headlines per ticker required for actionable signals |
        | `capital_plan` | `start_date` / `daily_contribution_eur` | `2026-11-30` / `17.0` | Cumulative EUR capital baseline (`~510.0 EUR / 30 days`) |
        | `capital_plan` | `max_position_weight` | `0.10` | Allocates `10%` of current portfolio equity per actionable signal |
        | `token_pricing` | `current_model` (`deepseek-chat`) | `$0.27` / `$1.10` per 1M | Real-time USD/EUR cost calculation for active inference runs |
        | `token_pricing` | `expensive_openai_model` (`openai-o1-pro`) | `$150.00` / `$600.00` per 1M | Flagship reference tariff used to quantify hybrid architecture savings |

        ### SQLite Persistence Schemas (`decision_journal.db` & `token_ledger.db`)

        ```sql
        -- 1. Decision & Outcome Journal (data/<run>/decision_journal.db)
        CREATE TABLE IF NOT EXISTS decisions (
            decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
            hypothesis_id TEXT UNIQUE NOT NULL,
            ticker TEXT NOT NULL,
            canonical_id TEXT NOT NULL,
            decided_at TEXT NOT NULL,
            horizon_seconds INTEGER NOT NULL,
            decision_mode TEXT NOT NULL,
            model_or_rule_id TEXT NOT NULL,
            baseline_price REAL NOT NULL,
            predicted_direction TEXT NOT NULL,
            predicted_delta_pct REAL NOT NULL,
            raw_probability REAL NOT NULL,
            calibrated_probability REAL NOT NULL,
            action_signal TEXT NOT NULL,
            signal_reason TEXT NOT NULL,
            matched_headlines_count INTEGER NOT NULL DEFAULT 0,
            avg_sentiment_score REAL,
            used_fallback_quote INTEGER NOT NULL DEFAULT 0,
            used_fallback_news INTEGER NOT NULL DEFAULT 0
        );

        -- 2. Cumulative Token & Cost Ledger (data/<run>/token_ledger.db)
        CREATE TABLE IF NOT EXISTS token_runs (
            run_id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_date TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            model_name TEXT NOT NULL,
            decisions_total INTEGER NOT NULL DEFAULT 0,
            sys1_decisions INTEGER NOT NULL DEFAULT 0,
            sys2_decisions INTEGER NOT NULL DEFAULT 0,
            ingested_news_count INTEGER NOT NULL DEFAULT 0,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            baseline_prompt_tokens INTEGER NOT NULL DEFAULT 0,
            baseline_completion_tokens INTEGER NOT NULL DEFAULT 0,
            saved_prompt_tokens INTEGER NOT NULL DEFAULT 0,
            saved_completion_tokens INTEGER NOT NULL DEFAULT 0,
            saved_total_tokens INTEGER NOT NULL DEFAULT 0,
            saved_by_sys1_tokens INTEGER NOT NULL DEFAULT 0,
            saved_by_sys2_tokens INTEGER NOT NULL DEFAULT 0,
            source TEXT NOT NULL DEFAULT 'live_cycle'
        );
        ```
        """
    ).strip()


def _build_benchmarks_changelog_and_cli() -> str:
    return dedent(
        """
        ---

        ## 5. Diversified 10-Stock DAX & US Portfolio Specification

        | # | Ticker | Company | Exchange | Sector | Stooq Fallback Symbol |
        | :-: | :--- | :--- | :--- | :--- | :--- |
        | 1 | `SAP.DE` | SAP SE | XETRA (DAX) | Enterprise Software & Cloud | `sap.de` |
        | 2 | `SIE.DE` | Siemens AG | XETRA (DAX) | Industrial Automation | `sie.de` |
        | 3 | `ALV.DE` | Allianz SE | XETRA (DAX) | Insurance & Asset Management | `alv.de` |
        | 4 | `DTE.DE` | Deutsche Telekom AG | XETRA (DAX) | Telecommunications | `dte.de` |
        | 5 | `MBG.DE` | Mercedes-Benz Group AG | XETRA (DAX) | Automotive | `mbg.de` |
        | 6 | `NVDA.US` | NVIDIA Corporation | NASDAQ | Semiconductors & AI | `nvda.us` |
        | 7 | `MSFT.US` | Microsoft Corporation | NASDAQ | Cloud & Enterprise AI | `msft.us` |
        | 8 | `AAPL.US` | Apple Inc. | NASDAQ | Consumer Hardware & Services | `aapl.us` |
        | 9 | `AMZN.US` | Amazon.com Inc. | NASDAQ | Cloud & E-Commerce | `amzn.us` |
        | 10 | `JNJ.US` | Johnson & Johnson | NYSE | Pharmaceuticals & MedTech | `jnj.us` |

        ---

        ## 6. Live 10-Stock Portfolio Benchmarks & Adaptive Skill Evolution

        ### Synthesized System 1 Skill Progression (`v1.1.0 -> v1.2.0 -> v1.3.0`)

        When `SkillReconciliationManager.reconcile_and_evolve()` detected directional misses at `calibrated_probability = 0.62`, `System2RuleSynthesizer.synthesize_skill_from_mismatches()` automatically synthesized and activated **`sys1_market_signal_skill v1.3.0`** (`sha256: e314d998e07c...`) with an embedded `min_prob = 0.6500` guard that immediately gated 5 borderline `0.62` entries into `HOLD`:

        ```python
        def run_system1(ctx):
            min_prob = 0.6500
            min_hl = 25
            shift_thr = 0.2500
            block_fallback = False
            sig = str(ctx.get('default_signal') or 'HOLD').upper()
            prob = float(ctx.get('calibrated_probability') or 0.0)
            if sig in ('BUY', 'SELL') and prob < min_prob:
                return {'signal': 'HOLD', 'reason': 'system1_skill_overconfidence_prob_guard'}
            hl = int(ctx.get('matched_headlines_count') or 0)
            if hl < min_hl:
                return {'signal': 'HOLD', 'reason': 'system1_skill_low_headlines'}
            if block_fallback and bool(ctx.get('used_fallback')):
                return {'signal': 'HOLD', 'reason': 'system1_skill_fallback_blocked'}
            prev_s = ctx.get('prev_sentiment_score')
            curr_s = ctx.get('curr_sentiment_score')
            if prev_s is not None and curr_s is not None:
                shift = float(curr_s) - float(prev_s)
                if sig == 'BUY' and shift <= -shift_thr:
                    return {'signal': 'HOLD', 'reason': 'system1_skill_bearish_sentiment_reversal'}
                if sig == 'SELL' and shift >= shift_thr:
                    return {'signal': 'HOLD', 'reason': 'system1_skill_bullish_sentiment_reversal'}
            return {'signal': sig, 'reason': 'system1_skill_confirmed'}
        ```

        ---

        ## 7. Token & Cost Economics Infographic

        Across **6 cumulative runs** (`65` total decisions: `38` System 1 + `27` target-filtered System 2) recorded through `2026-12-02`, the hybrid architecture eliminated **76.57%** of naive pure-LLM token consumption:

        ```text
        +------------------------------------------------------------------------------------------+
        |               CUMULATIVE TOKEN & COST ECONOMICS (THROUGH 2026-12-02)                     |
        +------------------------------------------------------------------------------------------+
        | Naive Pure-LLM Baseline (All Headlines, No System 1):  263,250 tokens  [##########] 100% |
        | Actual Hybrid Pipeline (System 1 + Filtered System 2):  61,682 tokens  [##........]  23% |
        | Total Tokens Saved (System 1: 114,358 | Sys 2: 87,210): 201,568 tokens  [########..]  77% |
        +------------------------------------------------------------------------------------------+
        | Group 1 — Spent Since Start (deepseek-chat):   61,682 tokens ->  $0.0237 USD (0.0218 EUR)|
        | Group 2 — Saved via Sys 1 + Sys 2 (deepseek): 201,568 tokens ->  $0.0717 USD (0.0660 EUR)|
        | Group 3 — Saved vs. OpenAI Flagship (o1-pro): 201,568 tokens -> $52.6263 USD (48.4162 EUR)|
        +------------------------------------------------------------------------------------------+
        ```

        ---

        ## 8. Chronological Changelog & Release Timeline (`v0.1.0` – `v0.3.6`)

        ```mermaid
        timeline
            title Wirtschaft Analyzer Release History (2026)
            2026-11-28 : v0.1.0 : Core PyCognition graph ingestion, Yahoo/Stooq & RSS parsers, symbolic rules, DeepSeek predictor
            2026-11-29 : v0.2.0 : FeedSelfHealingService, ProbabilityCalibrator, HypothesisEvaluator, initial 3-stock live watchlist
            2026-11-30 : v0.3.0 : StrategySignalEngine (BUY/SELL/HOLD), SQLite DecisionJournalStore, MonthlyRetrospectiveAnalyzer
            2026-12-01 : v0.3.2 : VersionedSkillRegistry & SkillEvolutionEngine integration, deterministic rollback, capital_tracker.py
            2026-12-01 : v0.3.6-a : Modular architecture (feed_collector, reconciliation_engine), 10-stock watchlist, run_daily.py
            2026-12-02 : v0.3.6-b : TokenEconomicsTracker, JSON token_pricing, auto-incrementing skill versions, min_prob guard
        ```

        | Version | Release Date | Detailed Engineering Changes |
        | :--- | :--- | :--- |
        | **`v0.3.6`** | `2026-12-02` | Implemented `TokenEconomicsTracker` and `DeepSeekUsageInterceptor` (`src/wirtschaft_analyzer/token_tracker.py`) with declarative `token_pricing` and `capital_plan` sections in `config/strategy_and_retrospective.json`. Tightened `signal_policy` thresholds (`min_calibrated_probability=0.62`, `min_buy_delta_pct=0.80`, `max_sell_delta_pct=-0.80`, `min_matched_headlines=25`). Added automatic minor skill version incrementing (`1.1.0 -> 1.2.0 -> 1.3.0`) in `scripts/run_daily.py` and dynamic overconfidence `min_prob` synthesis in `System2RuleSynthesizer` (`system1_skill_overconfidence_prob_guard`). Expanded offline test suite to **16/16 passing tests**. |
        | **`v0.3.6`** | `2026-12-01` | Refactored monolithic pipeline into dedicated modules (`feed_collector.py`, `reconciliation_engine.py`, `pipeline.py`). Expanded watchlist from 3 to **10 diversified DAX & US stocks** (`SAP.DE`, `SIE.DE`, `ALV.DE`, `DTE.DE`, `MBG.DE`, `NVDA.US`, `MSFT.US`, `AAPL.US`, `AMZN.US`, `JNJ.US`). Added `scripts/run_daily.py` for single-command daily ingestion, reconciliation, and `17.0 EUR/day` cumulative capital reporting (`max_position_weight=0.10`). |
        | **`v0.3.2`** | `2026-12-01` | Integrated `PyCognition v1.4.9` `VersionedSkillRegistry` and `SkillEvolutionEngine` for AST-guarded System 1 skill execution, deterministic rollback, and inter-run mismatch evolution (`reconcile_and_evolve()`). Added `capital_tracker.py` and verified fallback URL caching. |
        | **`v0.3.0`** | `2026-11-30` | Introduced `StrategySignalEngine` (`BUY` / `SELL` / `HOLD` gating), SQLite `DecisionJournalStore`, `MonthlyRetrospectiveAnalyzer` (30-day accuracy, Brier lift, root-cause & slice attribution), and `System2RuleSynthesizer`. Started daily `17.0 EUR` (`~510 EUR/30d`) cumulative capital tracking. |
        | **`v0.2.0`** | `2026-11-29` | Added `FeedSelfHealingService` (`healing.py`) for automatic quote/RSS endpoint recovery, wired `ProbabilityCalibrator` and `HypothesisEvaluator`, and launched initial 3-stock live tracking. |
        | **`v0.1.0`** | `2026-11-28` | Initial release built on `PyCognition`: bitemporal event graph ingestion (`TemporalEventGraph`), Yahoo Finance chart JSON & Stooq CSV quote parsers, Google News RSS sentiment scoring, symbolic rules (`SentimentMomentumRule`, `NewsShockRule`), and `DeepSeekSemanticPredictor`. |

        ---

        ## 9. Quickstart, CLI Reference & PyCognition Ecosystem

        ### CLI Flags for `scripts/run_daily.py`

        | CLI Flag | Default | Description |
        | :--- | :--- | :--- |
        | `--watchlist` | `config/watchlist.json` | Path to JSON watchlist defining instruments, RSS URLs, and horizons |
        | `--strategy-config` | `config/strategy_and_retrospective.json` | Path to strategy thresholds, `capital_plan`, and `token_pricing` JSON |
        | `--data-dir` | `data/live_10_stocks` | Directory storing SQLite databases (`decision_journal.db`, `token_ledger.db`) and `daily_reports/` |
        | `--start-date` / `--as-of-date` | `2026-11-30` / today UTC | Overrides contribution start date or evaluation date (`YYYY-MM-DD`) |
        | `--daily-eur` / `--position-weight` | `17.0` / `0.10` | Overrides daily EUR contribution or per-signal capital allocation weight |
        | `--next-skill-version` | *(auto-increment)* | Explicit semver target for System 1 evolution (auto-increments minor version when omitted) |
        | `--no-semantic` | `False` | Disables network calls to `DeepSeekSemanticPredictor` for purely offline runs |

        ### Windows PowerShell Quickstart

        ```powershell
        git clone https://github.com/MasterUaKi/wirtschaft-analyzer.git
        cd wirtschaft-analyzer
        python -m venv .venv
        .\.venv\Scripts\python.exe -m pip install -e ".[dev]"

        # Run all 16 offline verification tests
        .\.venv\Scripts\python.exe -m pytest -v

        # Execute daily 10-stock cycle, skill evolution, capital & token economics report
        .\.venv\Scripts\python.exe scripts/run_daily.py --data-dir data/live_10_stocks

        # Audit and regenerate full README.md manual
        .\.venv\Scripts\python.exe scripts/update_readme.py --dry-run
        .\.venv\Scripts\python.exe scripts/update_readme.py
        ```

        ### PyCognition Ecosystem & Related Repositories

        - **PyCognition (Core Neuro-Symbolic Framework):** [`https://github.com/MasterUaKi/pycognition`](https://github.com/MasterUaKi/pycognition) — Cognitive runtime (`v1.4.9`), bitemporal event graph, AST-guarded skill crystallization, versioning, and evolution engine.
        - **Wirtschaft Analyzer (`wirtschaft-analyzer`):** [`https://github.com/MasterUaKi/wirtschaft-analyzer`](https://github.com/MasterUaKi/wirtschaft-analyzer) — Closed-loop DAX & US equity forecasting pipeline (`v0.3.6`) with adaptive skills, capital tracking, and token economics.
        - **GrandHarvester (`grant-harvester`):** [`https://github.com/MasterUaKi/grant-harvester`](https://github.com/MasterUaKi/grant-harvester) — Automated grant discovery and harvesting workflows combining PyCognition capabilities with browser automation.
        - **AcademicJob (`academic-job-harvester`):** [`https://github.com/MasterUaKi/academic-job-harvester`](https://github.com/MasterUaKi/academic-job-harvester) — Academic job discovery, CV matching, cover-letter generation, and H1–H3 horizon digest workflows powered by PyCognition.

        ---

        ## License & Author

        - **Author:** Oleh Riabtsev (`MasterUaKi`) — ORCID [`0009-0003-7848-6418`](https://orcid.org/0009-0003-7848-6418)
        - **License:** GNU Lesser General Public License v3.0 or later (`LGPL-3.0-or-later`)
        """
    ).strip()


def build_full_readme(repo_root: Path) -> str:
    blocks = [
        MANAGED_START,
        _build_overview_and_diagrams(),
        _build_configs_and_schemas(repo_root),
        _build_ast_api_catalog(repo_root),
        _build_benchmarks_changelog_and_cli(),
        MANAGED_END,
    ]
    return "\n\n".join(blocks) + "\n"


def update_readme(repo_root: Path, readme_rel: str = "README.md", dry_run: bool = False) -> Tuple[Path, List[str], int]:
    readme_path = repo_root / readme_rel
    existing_text = readme_path.read_text(encoding="utf-8") if readme_path.exists() else ""
    findings = audit_readme(existing_text)
    old_tag_count = len(re.findall(r"\bv?0\.3\.[0-5]\b", existing_text))

    rendered = build_full_readme(repo_root)
    if not dry_run:
        readme_path.write_text(rendered, encoding="utf-8")
    return readme_path, findings, old_tag_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Audit and generate full 1,500+ line wirtschaft-analyzer README.md with infographics & AST API docs."
    )
    parser.add_argument("--repo-root", default=".", help="Path to wirtschaft-analyzer repository root.")
    parser.add_argument("--readme", default="README.md", help="Relative path to README file.")
    parser.add_argument("--dry-run", action="store_true", help="Audit README without writing changes.")
    args = parser.parse_args()

    target, findings, old_tags = update_readme(
        Path(args.repo_root).resolve(),
        readme_rel=args.readme,
        dry_run=args.dry_run,
    )
    print(f"README target: {target} (dry_run={args.dry_run})")
    print(f"Outdated 0.3.x tags replaced: {old_tags}")
    for item in findings:
        print(f"  - {item}")


if __name__ == "__main__":
    main()
