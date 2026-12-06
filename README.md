<!-- File: README.md -->
<!-- Version: 0.5.0 | Release Date: 2026-12-05 -->
<!-- Author: Oleh Riabtsev (MasterUaKi) -->
<!-- Repository: https://github.com/MasterUaKi/wirtschaft-analyzer -->
<!-- EN: Project documentation, 4-month IdeaLab results, and release workflows. -->
<!-- DE: Projektdokumentation, 4-Monats-IdeaLab-Ergebnisse und Release-Workflows. -->

# Wirtschaft-Analyzer (`v0.5.0`)

EN: Closed-loop daily market forecast, decision journaling, System 1/System 2 skill evolution, and 27-idea strategy grid search (`StrategyIdeaLab`) built on `PyCognition`.
DE: Geschlossenes taegliches Marktprognose-, Journal-, System-1/System-2-Skill-Evolutions- und 27-Ideen-Strategie-Grid-System (`StrategyIdeaLab`) auf Basis von `PyCognition`.

## Release Highlights (`v0.5.0` · `2026-12-05`)

* **4-Month Strategy Grid (`4mo`, 27 Candidates, 0 LLM Tokens):** Evaluated 87 trading days (`61` train / `26` test) across probability (`0.52`, `0.55`, `0.58`), delta (`0.20%`, `0.35%`, `0.50%`), and headline count (`3`, `6`, `10`). Selected **`idea_12_p55_d20_h10`** (`min_calibrated_probability = 0.55`, `min_buy_delta_pct = 0.20%`, `max_sell_delta_pct = -0.20%`, `min_matched_headlines = 10`).
* **Weekend Zero-Delta Guard (`skip_reconcile_on_zero_delta`):** Skips outcome settlement when price change is zero (`abs(curr_px - base_px) <= 1e-9`) during weekends or market holidays so closed-market days do not record false misses.
* **Skill Evolution Freeze Flag (`freeze_skill_evolution`):** Allows disabling automatic skill re-synthesis when holding a validated baseline policy such as `sys1_market_signal_skill@2.0.0`.
* **Accurate Signal & Direction Metrics:** `summarize_journal_slice` reads `action_signal` and integer SQLite `direction_correct` flags consistently.

## 4-Month IdeaLab Benchmark (`4mo` · 87 Trading Days · `17 EUR/day`)

| Rank Cluster | Strategy Candidates (`prob / delta / headlines`) | Train Signals (`61d`) | Train ROI | Test Signals (`26d`) | Test ROI | Total Signals (`87d`) | Overall ROI / PnL |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1–3 (Winner)** | `idea_03` / **`idea_12`** / `idea_21` (`0.52–0.58` / `0.20%` / `10`) | 33 | **+0.48%** | 8 | **+0.32%** | **41** | **+0.80%** (`+11.86 EUR`) |
| **4–6** | `idea_01` / `idea_10` / `idea_19` (`0.52–0.58` / `0.20%` / `3`) | 85 | +0.32% | 8 | +0.32% | 93 | +0.65% (`+9.55 EUR`) |
| **7–9** | `idea_02` / `idea_11` / `idea_20` (`0.52–0.58` / `0.20%` / `6`) | 59 | -0.41% | 8 | +0.32% | 67 | -0.09% (`-1.27 EUR`) |
| **10–12** | `idea_06` / `idea_15` / `idea_24` (`0.52–0.58` / `0.35%` / `10`) | 3 | -0.29% | 4 | -0.40% | 7 | -0.70% (`-10.30 EUR`) |
| **19–21** | `idea_09` / `idea_18` / `idea_27` (`0.52–0.58` / `0.50%` / `10`) | 0 | 0.00% | 0 | 0.00% | 0 | 0.00% (`0.00 EUR`) |

## PowerShell Commands (EN/DE Output Only)

<Steps>
  <Step subtitle="PowerShell · ~5 sec" title="Run full pytest suite and check file line counts">
    Execute `pytest` across `tests/` and verify every modified file stays at or below 500 lines.
    *Verification:* All test cases pass with exit code `0` and line counts are `<= 500`.
  </Step>
  <Step subtitle="PowerShell · ~5 sec" title="Stage, commit, tag v0.5.0, and push to origin">
    Stage the updated files in Git, create the `v0.5.0` commit and annotated/lightweight tag `v0.5.0`, and push to `main`.
    *Verification:* `git status` shows a clean working tree and `git tag -l v0.5.0` prints `v0.5.0`.
  </Step>
</Steps>

```powershell
cd C:\Entwiklung\wirtschaft-analyzer

# EN: Run test suite and check line limits (<= 500 lines).
# DE: Testsuite ausfuehren und Zeilenlimits (<= 500 Zeilen) pruefen.
.\.venv\Scripts\python.exe -m pytest -v

if ($LASTEXITCODE -eq 0) {
    Get-ChildItem pyproject.toml, README.md, config\strategy_and_retrospective.json, src\wirtschaft_analyzer\reconciliation_engine.py, src\wirtschaft_analyzer\pipeline.py | ForEach-Object {
        "{0,-42} : {1} lines" -f $_.Name, (Get-Content$_.FullName).Count
    }

    # EN: Stage release v0.5.0 files, commit, tag, and push.
    # DE: Release-Dateien v0.5.0 vormerken, committen, taggen und pushen.
    git add pyproject.toml README.md config/strategy_and_retrospective.json src/wirtschaft_analyzer/reconciliation_engine.py src/wirtschaft_analyzer/pipeline.py src/wirtschaft_analyzer/progress_ui.py tests/test_backtest_engine.py tests/test_run_daily_versioning.py
    git commit -m "feat(v0.5.0): add weekend zero-delta guard, freeze flag, and 4mo idea_12 policy"
    git tag v0.5.0
    git push origin main --tags
}
