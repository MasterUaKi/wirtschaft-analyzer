# File: scripts/update_readme.py
# Version: 0.6.1 | Release Date: 2026-12-16
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Audits README.md and generates a complete v0.6.1 manual with Mermaid diagrams,
#     full multi-line AST docstrings, daily report schemas, and cash-pool / token economics.
# DE: Prueft README.md und erzeugt ein vollstaendiges v0.6.1-Handbuch mit Mermaid-Diagrammen,
#     mehrzeiligen AST-Docstrings, Tagesberichts-Schemas und Cash-Pool-/Token-Oekonomie.

from __future__ import annotations

import argparse
import ast
import json
import re
from pathlib import Path
from textwrap import dedent
from typing import List, Optional, Tuple

MANAGED_START = "<!-- WIRTSCHAFT_ANALYZER_README_START -->"
MANAGED_END = "<!-- WIRTSCHAFT_ANALYZER_README_END -->"


def audit_readme(content: str) -> List[str]:
    """
    EN: Inspects existing README.md text and reports missing sections or outdated version references.
    DE: Analysiert den bestehenden README.md-Text und meldet fehlende Abschnitte oder veraltete Versionen.
    """
    findings: List[str] = []
    old_versions = sorted(set(re.findall(r"\bv?0\.[1-5]\.\d+\b", content)))
    if old_versions:
        findings.append(f"Normalized older 0.x version tags to v0.6.1: {', '.join(old_versions)}")

    markers = [
        ("```mermaid", "Mermaid architecture, sequence, state & timeline diagrams"),
        ("simulate_cash_pool_portfolio", "Cash-pool reinvestment, bearish-flip exit & 35% cap documentation"),
        ("TokenEconomicsTracker", "Token & cost economics module documentation"),
        ("DeepSeekUsageInterceptor", "Real-time HTTP token usage interception documentation"),
        ("StrategyIdeaLab", "Zero-token parallel StrategyIdeaLab & BitemporalBacktestEngine reference"),
        ("pycognition", "PyCognition core framework reference"),
    ]
    for needle, label in markers:
        if needle not in content:
            findings.append(f"Added missing documentation block: {label}")

    if not findings:
        findings.append("All v0.6.1 sections present; refreshing full manual and multi-line AST API catalog.")
    return findings


def _format_fn_signature(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """
    EN: Renders a complete typed Python function or method signature from its AST node.
    DE: Formatiert eine vollstaendige typisierte Python-Funktions- oder Methodensignatur aus dem AST-Knoten.
    """
    prefix = "async def " if isinstance(node, ast.AsyncFunctionDef) else "def "
    parts: List[str] = []
    all_args = list(node.args.posonlyargs) + list(node.args.args)
    for arg in all_args:
        ann = f": {ast.unparse(arg.annotation)}" if arg.annotation is not None else ""
        parts.append(f"{arg.arg}{ann}")
    if node.args.vararg is not None:
        v_ann = f": {ast.unparse(node.args.vararg.annotation)}" if node.args.vararg.annotation is not None else ""
        parts.append(f"*{node.args.vararg.arg}{v_ann}")
    elif node.args.kwonlyargs:
        parts.append("*")
    for kw in node.args.kwonlyargs:
        ann = f": {ast.unparse(kw.annotation)}" if kw.annotation is not None else ""
        parts.append(f"{kw.arg}{ann}")
    if node.args.kwarg is not None:
        k_ann = f": {ast.unparse(node.args.kwarg.annotation)}" if node.args.kwarg.annotation is not None else ""
        parts.append(f"**{node.args.kwarg.arg}{k_ann}")
    ret = f" -> {ast.unparse(node.returns)}" if node.returns is not None else ""
    return f"{prefix}{node.name}({', '.join(parts)}){ret}"


def _render_multiline_docstring(doc: Optional[str], indent: str = "  ") -> List[str]:
    """
    EN: Formats all non-empty lines of a multi-line docstring (EN & DE) as clean nested Markdown bullets.
    DE: Formatiert alle nicht-leeren Zeilen eines mehrzeiligen Docstrings (EN & DE) als verschachtelte Markdown-Punkte.
    """
    if not doc:
        return []
    cleaned_lines = [line.strip() for line in doc.strip().splitlines() if line.strip()]
    return [f"{indent}- *{line}*" for line in cleaned_lines]


def _extract_module_constants(tree: ast.Module) -> List[Tuple[str, str]]:
    """
    EN: Extracts top-level UPPER_CASE module constants and their literal/expression representations.
    DE: Extrahiert Konstanten auf Modulebene (GROSSBUCHSTABEN) samt ihren Werten.
    """
    constants: List[Tuple[str, str]] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id.isupper() and not target.id.startswith("_"):
                    try:
                        val_repr = ast.unparse(node.value)
                    except Exception:
                        val_repr = "..."
                    if len(val_repr) > 100:
                        val_repr = val_repr[:97] + "..."
                    constants.append((target.id, val_repr))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id.isupper() and not node.target.id.startswith("_") and node.value is not None:
                try:
                    val_repr = ast.unparse(node.value)
                except Exception:
                    val_repr = "..."
                if len(val_repr) > 100:
                    val_repr = val_repr[:97] + "..."
                constants.append((node.target.id, val_repr))
    return constants


def _build_ast_api_catalog(repo_root: Path) -> str:
    """
    EN: Walks src/, scripts/, and tests/ to build a complete AST-verified reference with full multi-line docstrings.
    DE: Durchsucht src/, scripts/ und tests/ und erstellt eine vollstaendige AST-Referenz mit mehrzeiligen Docstrings.
    """
    groups = [
        ("Core Package (`src/wirtschaft_analyzer/`)", sorted((repo_root / "src" / "wirtschaft_analyzer").glob("*.py"))),
        ("Automation & Documentation Scripts (`scripts/`)", sorted((repo_root / "scripts").glob("*.py"))),
        ("Verification & Regression Test Suites (`tests/`)", sorted((repo_root / "tests").glob("*.py"))),
    ]
    out: List[str] = [
        "---",
        "",
        "## 4. Complete Module, Script & Test AST API Reference (Full Multi-Line Docstrings)",
        "",
        "Every section below is extracted directly from the repository source files via Python's built-in `ast` module. All module constants, class definitions, method signatures, and bilingual (`EN` / `DE`) multi-line docstrings are preserved verbatim:",
        "",
    ]

    for group_title, files in groups:
        out.append(f"### {group_title}")
        out.append("")
        if not files:
            out.append("- *No Python files discovered in this directory during generation.*")
            out.append("")
            continue

        out.append("| File | Lines | Constants | Classes | Top-Level Functions / Tests |")
        out.append("| :--- | :---: | :---: | :---: | :---: |")
        parsed_files = []
        for fpath in files:
            src = fpath.read_text(encoding="utf-8")
            line_cnt = len(src.splitlines())
            tree = ast.parse(src, filename=str(fpath))
            consts = _extract_module_constants(tree)
            classes = [n for n in tree.body if isinstance(n, ast.ClassDef)]
            funcs = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
            rel_name = fpath.relative_to(repo_root).as_posix()
            out.append(f"| `{rel_name}` | {line_cnt} | {len(consts)} | {len(classes)} | {len(funcs)} |")
            parsed_files.append((rel_name, line_cnt, tree, consts, classes, funcs))
        out.append("")

        for rel_name, line_cnt, tree, consts, classes, funcs in parsed_files:
            out.append(f"#### `{rel_name}` (`{line_cnt}` lines)")
            out.append("")
            mod_doc = ast.get_docstring(tree)
            if mod_doc:
                for dline in mod_doc.strip().splitlines():
                    if dline.strip():
                        out.append(f"> {dline.strip()}")
                out.append("")

            if consts:
                out.append("- **Module Constants:**")
                for cname, cval in consts:
                    out.append(f"  - `{cname} = {cval}`")

            for cls in classes:
                bases = [ast.unparse(b) for b in cls.bases]
                base_str = f"({', '.join(bases)})" if bases else ""
                out.append(f"- **`class {cls.name}{base_str}`**")
                out.extend(_render_multiline_docstring(ast.get_docstring(cls), indent="  "))
                for item in cls.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        out.append(f"  - `{_format_fn_signature(item)}`")
                        out.extend(_render_multiline_docstring(ast.get_docstring(item), indent="    "))

            for fn in funcs:
                out.append(f"- `{_format_fn_signature(fn)}`")
                out.extend(_render_multiline_docstring(ast.get_docstring(fn), indent="  "))

            out.append("")

    return "\n".join(out).strip()


def _build_overview_and_diagrams() -> str:
    return dedent(
        """
        # Wirtschaft Analyzer (`wirtschaft-analyzer`)

        [![Version](https://img.shields.io/badge/version-0.6.1-blue.svg)]([https://github.com/MasterUaKi/wirtschaft-analyzer](https://github.com/MasterUaKi/wirtschaft-analyzer))
        [![Release Date](https://img.shields.io/badge/release-2026--12--16-informational.svg)](https://github.com/MasterUaKi/wirtschaft-analyzer)
        [![PyCognition Core](https://img.shields.io/badge/PyCognition-v1.5.0-purple.svg)](https://github.com/MasterUaKi/pycognition)
        [![Python](https://img.shields.io/badge/python-3.11%2B%20%7C%203.14-green.svg)](https://www.python.org/)
        [![Tests](https://img.shields.io/badge/pytest-38%2F38%20passing-brightgreen.svg)](#5-chronological-changelog--release-timeline-v010--v061)
        [![License: LGPL v3](https://img.shields.io/badge/License-LGPL_v3-orange.svg)](https://www.gnu.org/licenses/lgpl-3.0)

        **Closed-Loop Neuro-Symbolic Equity & News Forecasting Platform with Self-Healing Market Feeds, AST-Guarded System 1 Skill Evolution, Cross-Sectional Top-K Sector Gating, Cash-Pool Reinvestment with Bearish-Flip Exits, Bitemporal Backtesting, and Real-Time LLM Token Economics.**

        > **Analytical Research Disclaimer:** All `BUY` / `SELL` / `HOLD` signals, calibrated probabilities, simulated equity curves, and token cost benchmarks generated by `wirtschaft-analyzer` are quantitative research outputs for algorithmic evaluation only and do not constitute investment advice.

        ---

        ## Table of Contents

        - [1. Executive Overview & Closed-Loop Architecture](#1-executive-overview--closed-loop-architecture)
        - [2. Daily Execution Sequence & Cash-Pool Capital Lifecycle](#2-daily-execution-sequence--cash-pool-capital-lifecycle)
        - [3. Configuration Reference & SQLite Persistence Schemas](#3-configuration-reference--sqlite-persistence-schemas)
        - [4. Complete Module, Script & Test AST API Reference (Full Multi-Line Docstrings)](#4-complete-module-script--test-ast-api-reference-full-multi-line-docstrings)
        - [5. Chronological Changelog & Release Timeline (`v0.1.0` ? `v0.6.1`)](#5-chronological-changelog--release-timeline-v010--v061)
        - [6. Quickstart, CLI Reference & PyCognition Ecosystem](#6-quickstart-cli-reference--pycognition-ecosystem)

        ---

        ## 1. Executive Overview & Closed-Loop Architecture

        `wirtschaft-analyzer` couples fast deterministic **System 1 skills** (AST-validated Python decision functions executed locally with zero token cost) with deliberative **System 2 reasoning** (target-filtered semantic inference via `deepseek-reasoner`, online probability calibration, LLM-guided threshold adaptation, and automated skill synthesis) on top of [`PyCognition v1.5.0`](https://github.com/MasterUaKi/pycognition):

        - **Resilient Dual-Source Ingestion (`MarketFeedCollector` + `FeedSelfHealingService`):** Fetches live equity quotes and Google News RSS headlines across **10-stock** (`config/watchlist.json`) and **30-stock DAX & US blue-chip** (`config/watchlist_30.json`) universes with automatic Yahoo Finance chart JSON and Stooq CSV endpoint healing.
        - **Bitemporal Knowledge Graph & Replay (`TemporalEventGraph` + `BitemporalBacktestEngine`):** Enforces strict valid-time vs. transaction-time semantics across `1h`, `1d`, `1mo`, and `1y` historical depths with Train/Test out-of-sample splitting and zero-token parallel grid search (`StrategyIdeaLab`).
        - **Cross-Sectional Top-K & Sector Diversification (`TopKSignalSelector`):** Ranks daily directional candidates by conviction (`calibrated_probability * abs(predicted_delta_pct)`), enforcing `max_daily_signals` and `max_signals_per_sector` caps.
        - **Spot Cash-Pool Reinvestment & Asymmetric Exits (`simulate_cash_pool_portfolio`):** Pools daily `17.0 EUR` contributions together with **100% of proceeds freed by `SELL` signals or bearish (`DOWN`) forecast reversals** on held positions (`exit_on_bearish_signal = true`), deploying available cash into active `BUY` signals subject to a `35%` single-ticker concentration cap (`max_single_position_share = 0.35`).
        - **Real-Time LLM Token Telemetry (`TokenEconomicsTracker` + `DeepSeekUsageInterceptor`):** Tracks exact `prompt_tokens` and `completion_tokens` spent on `deepseek-reasoner` alongside cumulative token and EUR/USD savings from System 1 execution and System 2 target filtering.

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
                TEG --> S2L["System 2: DeepSeekSemanticPredictor (deepseek-reasoner)"]
                S1R --> CAL["ProbabilityCalibrator & HypothesisEvaluator"]
                S2L --> CAL
            end

            subgraph EXEC["3. Signal Policy, Top-K & Versioned System 1 Skill"]
                CAL --> SIG["StrategySignalEngine + TopKSignalSelector"]
                SIG --> SKILL["Active System 1 Skill (VersionedSkillRegistry)"]
                SKILL --> JRN["DecisionJournalStore (decision_journal.db)"]
            end

            subgraph EVOLVE["4. Reconciliation, Cash-Pool Reinvestment & Telemetry"]
                JRN --> REC["SkillReconciliationManager"]
                REC --> SYN["System2RuleSynthesizer + SkillEvolutionEngine"]
                SYN -- "Embeds adapted min_prob in run_system1(ctx)" --> SKILL
                JRN --> CAP["Spot Cash-Pool Tracker (17 EUR/day + Bearish-Flip Exit + 35% Cap)"]
                S2L --> TOK["TokenEconomicsTracker (token_ledger.db)"]
            end
        ```

        ---

        ## 2. Daily Execution Sequence & Cash-Pool Capital Lifecycle

        ```mermaid
        sequenceDiagram
            autonumber
            participant CLI as scripts/run_daily.py
            participant FC as MarketFeedCollector
            participant REC as SkillReconciliationManager
            participant LLM as DeepSeekUsageInterceptor
            participant CAP as simulate_cash_pool_portfolio
            participant REP as daily_YYYY-MM-DD.{json,md}

            CLI->>FC: collect_live_cycle() across watchlist (10 or 30 tickers)
            FC-->>CLI: Quotes + timestamped RSS headlines
            CLI->>REC: reconcile_and_evolve(next_skill_version=auto)
            REC->>REC: Verify prior outcomes & synthesize System 1 skill if needed
            CLI->>LLM: generate_hypotheses() with HTTP usage interception
            LLM-->>CLI: Directional hypotheses + exact token counts
            CLI->>CAP: Add +17 EUR/day, close held positions on SELL or DOWN flip, deploy free cash into BUY (<=35% share)
            CAP-->>REP: Write equity, free_cash_eur, reinvested proceeds, open_positions_eur & token report
        ```
        """
    ).strip()


def _build_configs_and_schemas(repo_root: Path) -> str:
    cfg_file = repo_root / "config" / "strategy_and_retrospective.json"
    cfg_pretty = (
        cfg_file.read_text(encoding="utf-8").strip()
        if cfg_file.exists()
        else json.dumps({"version": "0.6.1"}, indent=2)
    )
    return dedent(
        f"""
        ---

        ## 3. Configuration Reference & SQLite Persistence Schemas

        ### Active Strategy, Cash-Pool Capital & Token Pricing Configuration (`config/strategy_and_retrospective.json`)

        ```json
        {cfg_pretty}
        ```

        ### Capital & Signal Policy Parameter Dictionary

        | Section | Key | Current Value | Operational Effect |
        | :--- | :--- | :---: | :--- |
        | `capital_plan` | `allocation_mode` | `spot_cash_pool_reinvest` | Pools daily contributions and freed exit proceeds into `free_cash_eur` |
        | `capital_plan` | `daily_contribution_eur` | `17.0` | Adds `17.00 EUR` per calendar day (`~510.00 EUR / 30 days`) |
        | `capital_plan` | `reinvest_free_cash` | `true` | Deploys 100% of available cash and freed proceeds across active `BUY` signals |
        | `capital_plan` | `hold_until_sell` | `true` | Retains open positions across multi-day `BUY`/`HOLD` streaks instead of forced 24h churn |
        | `capital_plan` | `exit_on_bearish_signal` | `true` | Closes held positions when forecast flips to `DOWN`, returning proceeds to `free_cash_eur` |
        | `capital_plan` | `max_single_position_share` | `0.35` | Caps single-ticker portfolio exposure at `35%` of total equity |
        | `capital_plan` | `allow_short` | `false` | Spot long-only accounting: unowned `SELL` signals do not open phantom short positions |
        """
    ).strip()


def _build_changelog_cli_and_ecosystem() -> str:
    return dedent(
        """
        ---

        ## 5. Chronological Changelog & Release Timeline (`v0.1.0` ? `v0.6.1`)

        | Version | Release Date | Detailed Engineering Changes |
        | :--- | :--- | :--- |
        | **`v0.6.1`** | `2026-12-16` | Implemented asymmetric bearish-flip exits (`exit_on_bearish_signal = true`) and `35%` single-ticker concentration caps (`max_single_position_share = 0.35`) in `simulate_cash_pool_portfolio()` (`src/wirtschaft_analyzer/capital_tracker.py`). Added `tests/test_cash_pool_capital.py` and configured `pythonpath = ["."]` in `pyproject.toml` (`38/38` passing tests). |
        | **`v0.6.0`** | `2026-12-16` | Replaced static weight-based equity estimation with `spot_cash_pool_reinvest` in `capital_tracker.py`, `backtest_helpers.py`, and `scripts/run_daily.py` so daily `17 EUR` contributions and `SELL` proceeds immediately compound into new `BUY` signals without phantom shorting (`allow_short = false`). |
        | **`v0.5.0`** | `2026-12-10` | Added 30-stock DAX & US blue-chip universe (`config/watchlist_30.json`), cross-sectional `TopKSignalSelector` with sector quotas (`config/strategy_30_topk.json`), and `tests/test_top_k_selection.py`. |
        | **`v0.4.0`** | `2026-12-05` | Added `BitemporalBacktestEngine` (`1h`, `1d`, `1mo`, `1y` depths, Train/Test split, checkpoint snapshots, `SIGINT` pause/resume) and zero-token parallel `StrategyIdeaLab` with shared `precomputed_market_pack`. |
        | **`v0.3.6`** | `2026-12-02` | Added `TokenEconomicsTracker`, `DeepSeekUsageInterceptor`, auto-incrementing System 1 skill versions, and dynamic overconfidence `min_prob` synthesis. |
        | **`v0.1.0`?`v0.3.2`** | `2026-11-28`?`12-01` | Initial PyCognition bitemporal event graph, Yahoo/Stooq & Google News RSS self-healing collectors, `DecisionJournalStore`, and `VersionedSkillRegistry`. |

        ---

        ## 6. Quickstart, CLI Reference & PyCognition Ecosystem

        ```powershell
        # Run all 38 offline verification tests
        .\.venv\Scripts\python.exe -m pytest -v

        # Daily 10-stock live cycle (17 EUR/day + cash-pool reinvestment + bearish-flip exit + 35% cap)
        .\.venv\Scripts\python.exe scripts/run_daily.py --data-dir data/live_10_stocks --watchlist config/watchlist.json --strategy-config config/strategy_and_retrospective.json

        # Daily 30-stock shadow live cycle with Top-K sector gating
        .\.venv\Scripts\python.exe scripts/run_daily.py --data-dir data/live_30_stocks --watchlist config/watchlist_30.json --strategy-config config/strategy_30_topk.json

        # Zero-token StrategyIdeaLab grid search
        .\.venv\Scripts\python.exe scripts/run_idea_lab.py --watchlist config/watchlist_30.json --strategy-config config/strategy_30_topk.json --data-dir data/idea_lab_runs/thirty_stocks_1y --depth 1y
        ```

        - **Author:** Oleh Riabtsev (`MasterUaKi`) ? ORCID [`0009-0003-7848-6418`](https://orcid.org/0009-0003-7848-6418)
        - **Core Framework:** [`PyCognition`](https://github.com/MasterUaKi/pycognition) ? **License:** `LGPL-3.0-or-later`
        """
    ).strip()


def build_full_readme(repo_root: Path) -> str:
    blocks = [
        MANAGED_START,
        _build_overview_and_diagrams(),
        _build_configs_and_schemas(repo_root),
        _build_ast_api_catalog(repo_root),
        _build_changelog_cli_and_ecosystem(),
        MANAGED_END,
    ]
    return "\n\n".join(blocks) + "\n"


def update_readme(repo_root: Path, readme_rel: str = "README.md", dry_run: bool = False) -> Tuple[Path, List[str], int]:
    readme_path = repo_root / readme_rel
    existing_text = readme_path.read_text(encoding="utf-8") if readme_path.exists() else ""
    findings = audit_readme(existing_text)
    old_tag_count = len(re.findall(r"\bv?0\.[1-5]\.\d+\b", existing_text))

    rendered = build_full_readme(repo_root)
    if not dry_run:
        readme_path.write_text(rendered, encoding="utf-8")
    return readme_path, findings, old_tag_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Audit and generate full wirtschaft-analyzer v0.6.1 README.md manual."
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
    print(f"Outdated 0.x tags replaced: {old_tags}")
    for item in findings:
        print(f"  - {item}")


if __name__ == "__main__":
    main()
