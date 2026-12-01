# File: scripts/update_readme.py
# Version: 0.3.6 | Release Date: 2026-12-01
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Audits existing wirtschaft-analyzer README.md, updates version tags, and writes v0.3.6 docs & ecosystem links.
# DE: Prüft die bestehende wirtschaft-analyzer-README.md, aktualisiert Versionsangaben und ergänzt v0.3.6-Dokumentation.

from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import List, Tuple

SECTION_HEADER = "## Wirtschaft Analyzer v0.3.6 — Modular Closed-Loop Pipeline & Daily Capital Tracker"
BLOCK_START = "<!-- WIRTSCHAFT_ANALYZER_V036_START -->"
BLOCK_END = "<!-- WIRTSCHAFT_ANALYZER_V036_END -->"


def audit_readme(content: str) -> List[str]:
    """
    EN: Inspects existing README.md text and returns structured audit findings.
    DE: Analysiert den bestehenden README.md-Text und gibt strukturierte Prüfhinweise zurück.
    """
    findings: List[str] = []
    old_versions = sorted(set(re.findall(r"\bv?0\.3\.[0-5]\b", content)))
    if old_versions:
        findings.append(f"Found older 0.3.x version references: {', '.join(old_versions)}")

    required_topics = [
        ("MarketFeedCollector", "feed_collector.py / MarketFeedCollector"),
        ("SkillReconciliationManager", "reconciliation_engine.py / SkillReconciliationManager"),
        ("capital_tracker.py", "capital_tracker.py cumulative EUR tracker"),
        ("scripts/run_daily.py", "scripts/run_daily.py daily automation runner"),
        ("NVDA.US", "10-stock DAX & US watchlist"),
        ("pycognition", "PyCognition core framework repository link"),
        ("grant-harvester", "GrandHarvester repository link"),
        ("academic-job-harvester", "AcademicJob repository link"),
    ]
    for needle, label in required_topics:
        if needle not in content:
            findings.append(f"Missing section/reference: {label}")

    if not findings:
        findings.append("README.md already contains all v0.3.6 markers; refreshing managed block.")
    return findings


def _upgrade_version_references(content: str) -> Tuple[str, int]:
    """
    EN: Normalizes version tags from 0.3.0..0.3.5 to 0.3.6 outside explicit changelog bullet lines.
    DE: Aktualisiert Versionsangaben von 0.3.0..0.3.5 auf 0.3.6 außerhalb von Changelog-Einträgen.
    """
    replacements = 0
    updated_lines: List[str] = []
    for line in content.splitlines():
        stripped = line.lstrip()
        is_changelog_item = stripped.startswith(("- v0.3.", "* v0.3.", "- `v0.3.", "* `v0.3."))
        if not is_changelog_item:
            new_line, count = re.subn(
                r"(\bv?0\.3\.[0-5]\b)",
                lambda m: "v0.3.6" if m.group(0).startswith("v") else "0.3.6",
                line,
            )
            replacements += count
            updated_lines.append(new_line)
        else:
            updated_lines.append(line)
    return "\n".join(updated_lines), replacements


def _strip_previous_managed_blocks(content: str) -> str:
    """
    EN: Removes previously generated v0.3.6 blocks so updates remain idempotent.
    DE: Entfernt zuvor erzeugte v0.3.6-Blöcke für eine idempotente Aktualisierung.
    """
    text = content
    if BLOCK_START in text and BLOCK_END in text:
        before, rest = text.split(BLOCK_START, 1)
        _, after = rest.split(BLOCK_END, 1)
        text = f"{before.rstrip()}\n\n{after.lstrip()}".strip()

    legacy_idx = text.find(SECTION_HEADER)
    if legacy_idx != -1:
        text = text[:legacy_idx].rstrip()

    return text.rstrip()


def _build_managed_v036_block() -> str:
    return "\n".join(
        [
            BLOCK_START,
            SECTION_HEADER,
            "",
            "*Release date: `2026-12-01` | Package version: `0.3.6` | Author: Oleh Riabtsev (`MasterUaKi`)*",
            "",
            "### 1. Modular Architecture (`v0.3.6`, every module <= 500 lines)",
            "",
            "- **`src/wirtschaft_analyzer/feed_collector.py` (`MarketFeedCollector`):** Ingests live quotes and RSS headlines into `TemporalEventGraph`, parses Stooq CSV / Yahoo chart JSON fallbacks, caches verified fallback endpoints, and triggers `FeedSelfHealingService`.",
            "- **`src/wirtschaft_analyzer/reconciliation_engine.py` (`SkillReconciliationManager`):** Executes versioned System 1 skills (`VersionedSkillRegistry`), handles deterministic rollbacks, logs `BUY`/`SELL`/`HOLD` decisions, and runs `reconcile_and_evolve()` via `SkillEvolutionEngine`.",
            "- **`src/wirtschaft_analyzer/pipeline.py` (`MarketForecastPipeline`):** Compact closed-loop orchestrator coordinating feed collection, neuro-symbolic & semantic forecasting, probability calibration, verification, and monthly retrospectives.",
            "- **`src/wirtschaft_analyzer/capital_tracker.py` (`compute_cumulative_capital_report`):** Tracks cumulative EUR principal from daily `17.0 EUR` contributions (`~510 EUR/month` starting `2026-11-30`) alongside strategy signal PnL, ROI, hit rate, and per-ticker returns.",
            "",
            "### 2. Diversified 10-Stock Watchlist (`config/watchlist.json`)",
            "",
            "- **DAX / XETRA (5):** `SAP.DE` (SAP SE), `SIE.DE` (Siemens AG), `ALV.DE` (Allianz SE), `DTE.DE` (Deutsche Telekom AG), `MBG.DE` (Mercedes-Benz Group AG).",
            "- **US Equities (5):** `NVDA.US` (NVIDIA Corp.), `MSFT.US` (Microsoft Corp.), `AAPL.US` (Apple Inc.), `AMZN.US` (Amazon.com Inc.), `JNJ.US` (Johnson & Johnson).",
            "",
            "### 3. Daily Automation Runner (`scripts/run_daily.py`) & Test Suites",
            "",
            "```powershell",
            "cd C:\\Entwiklung\\wirtschaft-analyzer",
            ".\\.venv\\Scripts\\python.exe scripts/run_daily.py --data-dir data/live_10_stocks --daily-eur 17.0 --position-weight 0.10",
            "```",
            "",
            "- **Daily Artifacts:** Writes timestamped JSON and Markdown summaries to `data/live_10_stocks/daily_reports/daily_YYYY-MM-DD.{json,md}`.",
            "- **Offline Pytest Coverage (8/8 passing):** `tests/test_reconcile_and_skills.py`, `tests/test_feed_healing.py`, and `tests/test_strategy_and_retrospective.py` with `asyncio_default_fixture_loop_scope = \"function\"`.",
            "- *Note: `BUY`/`SELL`/`HOLD` signals and capital metrics are analytical research outputs only and do not constitute investment advice.*",
            "",
            "### 4. PyCognition Ecosystem & Related Repositories",
            "",
            "- **PyCognition (Core Framework):** [`https://github.com/MasterUaKi/pycognition`](https://github.com/MasterUaKi/pycognition) — Neuro-symbolic runtime (`v1.4.9`), bitemporal event graph, AST-guarded skill crystallization, versioning, and evolution engine.",
            "- **Wirtschaft Analyzer (`wirtschaft-analyzer`):** [`https://github.com/MasterUaKi/wirtschaft-analyzer`](https://github.com/MasterUaKi/wirtschaft-analyzer) — Modular closed-loop stock & news forecasting pipeline (`v0.3.6`).",
            "- **GrandHarvester (`grant-harvester`):** [`https://github.com/MasterUaKi/grant-harvester`](https://github.com/MasterUaKi/grant-harvester) — Automated grant discovery and harvesting workflows combining PyCognition capabilities with browser automation.",
            "- **AcademicJob (`academic-job-harvester`):** [`https://github.com/MasterUaKi/academic-job-harvester`](https://github.com/MasterUaKi/academic-job-harvester) — Academic job discovery, CV matching, cover-letter generation, and H1–H3 horizon digest workflows powered by PyCognition.",
            BLOCK_END,
            "",
        ]
    )


def update_readme(repo_root: Path, readme_rel: str = "README.md", dry_run: bool = False) -> Tuple[Path, List[str], int]:
    readme_path = repo_root / readme_rel
    existing_text = readme_path.read_text(encoding="utf-8") if readme_path.exists() else "# Wirtschaft Analyzer\n"
    findings = audit_readme(existing_text)

    cleaned_base = _strip_previous_managed_blocks(existing_text)
    upgraded_base, version_updates = _upgrade_version_references(cleaned_base)
    updated_text = f"{upgraded_base}\n\n{_build_managed_v036_block()}"

    if not dry_run:
        readme_path.write_text(updated_text, encoding="utf-8")
    return readme_path, findings, version_updates


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Audit and update wirtschaft-analyzer README.md with v0.3.6 modules, 10-stock runner, and links."
    )
    parser.add_argument("--repo-root", default=".", help="Path to wirtschaft-analyzer repository root.")
    parser.add_argument("--readme", default="README.md", help="Relative path to README file.")
    parser.add_argument("--dry-run", action="store_true", help="Audit README without writing changes.")
    args = parser.parse_args()

    target, findings, ver_count = update_readme(
        Path(args.repo_root).resolve(),
        readme_rel=args.readme,
        dry_run=args.dry_run,
    )
    print(f"README target: {target} (dry_run={args.dry_run})")
    print(f"Version tags normalized to v0.3.6: {ver_count}")
    for item in findings:
        print(f"  - {item}")


if __name__ == "__main__":
    main()
