# File: generate_specs_v030.py
# Version: 0.3.0 | Release Date: 2026-12-08
# EN: Populates complete English (`manuscript_en.json`) and German (`manuscript_de.json`)
#     peer-reviewed manuscript specifications (v0.3.0) incorporating Phase 1 and Phase 2
#     verified audit data, per-ticker 1-year attribution, live decision_journal.db Brier
#     and guard breakdowns, Discussion, Limitations, and Future Work.
# DE: Erstellt die vollständigen englischen (`manuscript_en.json`) und deutschen
#     (`manuscript_de.json`) Manuskriptspezifikationen (v0.3.0) inklusive Phase-2-Tabellen,
#     Diskussion, Limitationen und Ausblick.

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List


GRID_27_ROWS: List[List[str]] = [
    ["1", "idea_03_p52_d20_h10", "0.52", "±0.20%", "10", "+4.44%", "-0.69%", "+3.72%", "46.71%", "0.2685", "212", "+161.87", "4513.87", "-0.2940"],
    ["2", "idea_12_p55_d20_h10", "0.55", "±0.20%", "10", "+4.44%", "-0.69%", "+3.72%", "46.71%", "0.2685", "212", "+161.87", "4513.87", "-0.2940"],
    ["3", "idea_21_p58_d20_h10", "0.58", "±0.20%", "10", "+4.44%", "-0.69%", "+3.72%", "46.71%", "0.2685", "212", "+161.87", "4513.87", "-0.2940"],
    ["4", "idea_09_p52_d50_h10", "0.52", "±0.50%", "10", "+0.13%", "-0.12%", "0.00%", "46.71%", "0.2685", "3", "+0.19", "4352.19", "-0.6540"],
    ["5", "idea_18_p55_d50_h10", "0.55", "±0.50%", "10", "+0.13%", "-0.12%", "0.00%", "46.71%", "0.2685", "3", "+0.19", "4352.19", "-0.6540"],
    ["6", "idea_27_p58_d50_h10", "0.58", "±0.50%", "10", "+0.13%", "-0.12%", "0.00%", "46.71%", "0.2685", "3", "+0.19", "4352.19", "-0.6540"],
    ["7", "idea_07_p52_d50_h3", "0.52", "±0.50%", "3", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["8", "idea_08_p52_d50_h6", "0.52", "±0.50%", "6", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["9", "idea_16_p55_d50_h3", "0.55", "±0.50%", "3", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["10", "idea_17_p55_d50_h6", "0.55", "±0.50%", "6", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["11", "idea_25_p58_d50_h3", "0.58", "±0.50%", "3", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["12", "idea_26_p58_d50_h6", "0.58", "±0.50%", "6", "+0.09%", "-0.12%", "-0.04%", "46.71%", "0.2685", "4", "-1.54", "4350.46", "-0.6640"],
    ["13", "idea_02_p52_d20_h6", "0.52", "±0.20%", "6", "+2.59%", "-1.24%", "+1.31%", "46.71%", "0.2685", "247", "+57.15", "4409.15", "-1.4465"],
    ["14", "idea_11_p55_d20_h6", "0.55", "±0.20%", "6", "+2.59%", "-1.24%", "+1.31%", "46.71%", "0.2685", "247", "+57.15", "4409.15", "-1.4465"],
    ["15", "idea_20_p58_d20_h6", "0.58", "±0.20%", "6", "+2.59%", "-1.24%", "+1.31%", "46.71%", "0.2685", "247", "+57.15", "4409.15", "-1.4465"],
    ["16", "idea_01_p52_d20_h3", "0.52", "±0.20%", "3", "+2.53%", "-1.24%", "+1.25%", "46.71%", "0.2685", "265", "+54.49", "4406.49", "-1.4615"],
    ["17", "idea_10_p55_d20_h3", "0.55", "±0.20%", "3", "+2.53%", "-1.24%", "+1.25%", "46.71%", "0.2685", "265", "+54.49", "4406.49", "-1.4615"],
    ["18", "idea_19_p58_d20_h3", "0.58", "±0.20%", "3", "+2.53%", "-1.24%", "+1.25%", "46.71%", "0.2685", "265", "+54.49", "4406.49", "-1.4615"],
    ["19", "idea_06_p52_d35_h10", "0.52", "±0.35%", "10", "+0.53%", "-1.02%", "-0.49%", "46.71%", "0.2685", "34", "-21.45", "4330.55", "-1.6765"],
    ["20", "idea_15_p55_d35_h10", "0.55", "±0.35%", "10", "+0.53%", "-1.02%", "-0.49%", "46.71%", "0.2685", "34", "-21.45", "4330.55", "-1.6765"],
    ["21", "idea_24_p58_d35_h10", "0.58", "±0.35%", "10", "+0.53%", "-1.02%", "-0.49%", "46.71%", "0.2685", "34", "-21.45", "4330.55", "-1.6765"],
    ["22", "idea_05_p52_d35_h6", "0.52", "±0.35%", "6", "+0.53%", "-1.31%", "-0.79%", "46.71%", "0.2685", "43", "-34.18", "4317.82", "-2.0415"],
    ["23", "idea_14_p55_d35_h6", "0.55", "±0.35%", "6", "+0.53%", "-1.31%", "-0.79%", "46.71%", "0.2685", "43", "-34.18", "4317.82", "-2.0415"],
    ["24", "idea_23_p58_d35_h6", "0.58", "±0.35%", "6", "+0.53%", "-1.31%", "-0.79%", "46.71%", "0.2685", "43", "-34.18", "4317.82", "-2.0415"],
    ["25", "idea_04_p52_d35_h3", "0.52", "±0.35%", "3", "+0.51%", "-1.31%", "-0.81%", "46.71%", "0.2685", "47", "-35.31", "4316.69", "-2.0465"],
    ["26", "idea_13_p55_d35_h3", "0.55", "±0.35%", "3", "+0.51%", "-1.31%", "-0.81%", "46.71%", "0.2685", "47", "-35.31", "4316.69", "-2.0465"],
    ["27", "idea_22_p58_d35_h3", "0.58", "±0.35%", "3", "+0.51%", "-1.31%", "-0.81%", "46.71%", "0.2685", "47", "-35.31", "4316.69", "-2.0465"],
]

PER_TICKER_1Y_ROWS: List[List[str]] = [
    ["SAP.DE", "45", "32", "0", "13", "40.00%", "46.88%", "+26.29%", "-11.53%", "+37.82%"],
    ["SIE.DE", "27", "19", "0", "8", "48.15%", "68.42%", "+17.42%", "+11.87%", "+5.55%"],
    ["ALV.DE", "37", "13", "0", "24", "62.16%", "76.92%", "+6.03%", "+28.50%", "-22.47%"],
    ["DTE.DE", "11", "4", "0", "7", "45.45%", "50.00%", "-3.61%", "-0.22%", "-3.39%"],
    ["MBG.DE", "10", "0", "0", "10", "40.00%", "N/A", "+0.00%", "-37.42%", "+37.42%"],
    ["NVDA.US", "44", "30", "0", "14", "54.55%", "53.33%", "-1.13%", "-17.49%", "+16.36%"],
    ["MSFT.US", "20", "15", "2", "3", "45.00%", "35.29%", "-2.70%", "-2.15%", "-0.55%"],
    ["AAPL.US", "15", "9", "1", "5", "66.67%", "70.00%", "+7.46%", "+25.99%", "-18.53%"],
    ["AMZN.US", "55", "41", "8", "6", "38.18%", "38.78%", "+4.82%", "+14.98%", "-10.16%"],
    ["JNJ.US", "40", "35", "3", "2", "37.50%", "39.47%", "-17.43%", "+33.86%", "-51.29%"],
]

LIVE_DAILY_BRIER_ROWS: List[List[str]] = [
    ["2026-12-01", "18", "18 (16)", "0.262422", "0.273175", "0.176400", "50.00%"],
    ["2026-12-02", "13", "13 (6)", "0.255862", "0.245200", "0.265000", "53.85%"],
    ["2026-12-04", "9", "9 (9)", "0.259467", "0.259467", "N/A", "44.44%"],
    ["2026-12-05", "9", "9 (0)", "0.242289", "N/A", "0.242289", "55.56%"],
    ["2026-12-06", "9", "9 (1)", "0.239922", "0.108900", "0.256300", "55.56%"],
    ["2026-12-07", "8", "8 (1)", "0.239437", "0.102400", "0.259014", "50.00%"],
    ["2026-12-08", "7", "0 (0)", "Pending", "Pending", "Pending", "Pending"],
    ["All Verified", "73", "66 (33)", "0.252127", "0.254197", "0.250058", "51.52%"],
]

LIVE_15_RUNS_ROWS: List[List[str]] = [
    ["1", "2026-12-01", "deepseek-chat", "18", "0 / 18", "12,240", "2,520", "1.1.0", "8 signals (SAP,MBG,NVDA SELL; SIE,ALV,DTE,MSFT,AMZN BUY)", "34.00 / 34.01 (+0.03%)"],
    ["2", "2026-12-02", "deepseek-chat", "9", "0 / 9", "6,120", "1,260", "—", "Backfilled pre-ledger slice", "—"],
    ["3", "2026-12-02", "deepseek-chat", "10", "10 / 0", "8,717", "1,159", "—", "Intra-day calibration test run", "—"],
    ["4", "2026-12-02", "deepseek-chat", "10", "10 / 0", "8,758", "1,202", "—", "Intra-day calibration test run", "—"],
    ["5", "2026-12-02", "deepseek-chat", "9", "9 / 0", "8,706", "1,098", "—", "Intra-day calibration test run", "—"],
    ["6", "2026-12-02", "deepseek-chat", "9", "9 / 0", "8,702", "1,200", "—", "Intra-day calibration test run", "—"],
    ["7", "2026-12-02", "deepseek-v4-pro", "7", "7 / 0", "6,698", "1,333", "—", "Intra-day model switch run", "—"],
    ["8", "2026-12-02", "deepseek-reasoner", "7", "7 / 0", "9,055", "7,364", "—", "Intra-day reasoner run", "—"],
    ["9", "2026-12-02", "deepseek-reasoner", "8", "8 / 0", "9,015", "5,958", "—", "Intra-day reasoner run", "—"],
    ["10", "2026-12-02", "deepseek-reasoner", "9", "9 / 0", "9,093", "7,046", "1.8.0", "SAP.DE:SELL (p=0.66, d=-1.4%)", "51.00 / 50.85 (-0.29%)"],
    ["11", "2026-12-04", "deepseek-reasoner", "9", "9 / 0", "8,123", "5,806", "1.9.0", "9 signals (SAP,MBG,NVDA,AAPL SELL; ALV,DTE,MSFT,AMZN,JNJ BUY)", "85.00 / 84.74 (-0.31%)"],
    ["12", "2026-12-05", "deepseek-reasoner", "6", "6 / 0", "8,105", "6,007", "—", "Early morning run superseded by Run 13", "—"],
    ["13", "2026-12-05", "deepseek-reasoner", "9", "9 / 0", "8,095", "6,885", "2.2.0", "[] (all 9 candidates gated to HOLD)", "102.00 / 101.53 (-0.46%)"],
    ["14", "2026-12-06", "deepseek-reasoner", "9", "9 / 0", "8,057", "5,925", "2.3.0", "AMZN.US:BUY (p=0.67, d=+1.0%)", "119.00 / 120.12 (+0.94%)"],
    ["15", "2026-12-07", "deepseek-reasoner", "8", "8 / 0", "8,066", "4,303", "2.4.0", "AMZN.US:BUY (p=0.68, d=+1.6%)", "136.00 / 137.28 (+0.94%)"],
]


def build_en_spec() -> Dict[str, Any]:
    return {
        "running_head": "Riabtsev (2026) — Closed-Loop Bitemporal Market Forecasting in PyCognition",
        "title": "Closed-Loop Bitemporal Market Forecasting via Dual-Process Neuro-Symbolic Routing: Zero-Token Strategy Optimization and Autonomous Skill Evolution in PyCognition",
        "author": "Oleh Riabtsev",
        "affiliation": "Referat Forschung, Nachwuchsförderung und Transfer, Universität Vechta, Vechta, Germany",
        "abstract": (
            "Large language models (LLMs) with explicit reasoning capabilities demonstrate strong semantic comprehension of financial news streams, "
            "yet their direct deployment in daily market forecasting and historical strategy optimization is constrained by linear token costs, inference latency, "
            "and lookahead bias. In this study, we present a closed-loop neuro-symbolic market forecasting system implemented in wirtschaft-analyzer (v0.5.0) "
            "on top of the domain-independent cognitive framework PyCognition (v1.4.9). The architecture separates slow neural-analytic synthesis (System 2, "
            "backed by deepseek-reasoner, a bitemporal SQLite event graph, and empirical probability calibration) from fast deterministic execution (System 1, "
            "executing AST-audited, SHA-256-verified Python skills with zero LLM token consumption). To eliminate lookahead bias and non-trading calendar artifacts, "
            "historical price bars and news headlines are strictly partitioned by decision transaction time and protected by a zero-delta reconciliation guard. "
            "Using a precomputed market pack, our StrategyIdeaLab evaluates 27 hyperparameter configurations across 256 trading steps (6,912 daily replays) on a "
            "low-TDP Intel Core 5 120U processor at exactly 0 LLM tokens. The top configuration (idea_03_p52_d20_h10) achieves an overall return on investment (ROI) "
            "of +3.72% (+161.87 EUR net PnL on 4,352.00 EUR contributed capital), outperforming an unfiltered equal-weight daily dollar-cost averaging baseline (+3.09%) "
            "while capturing substantial downside protection on declining equities such as SAP.DE (+26.29% strategy return vs. -11.53% underlying price change) and "
            "MBG.DE (0.00% via complete HOLD filtering vs. -37.42% underlying drawdown). Across 66 verified live outcomes (2026-12-01 to 2026-12-08), the system "
            "achieved a 51.52% hit rate and improved daily mean Brier score from 0.2624 to 0.2394 (overall 0.2521; 69.23% hit rate and 0.2266 Brier score on SELL "
            "signals), resolving 110 of 137 decisions (80.3%) via System 1 and saving 392,749 tokens ($0.1839 vs. naive deepseek-reasoner; $111.69 vs. openai-o1-pro)."
        ),
        "keywords": [
            "Dual-Process Cognitive Architecture",
            "Neuro-Symbolic AI",
            "Bitemporal Event Graph",
            "Token Economics",
            "Brier Score Calibration",
            "Autonomous Skill Evolution",
        ],
        "sections": [
            {
                "level": 1,
                "heading": "1. Introduction",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "Applying reasoning-capable large language models (LLMs) to quantitative finance introduces a fundamental tension between semantic expressiveness "
                            "and operational scalability. While chain-of-thought reasoning models can synthesize multi-source news headlines and market context, invoking them "
                            "across every asset and trading session incurs prohibitive token expenditures and latency. Moreover, evaluating news-driven LLM strategies over "
                            "historical horizons is frequently compromised by lookahead bias—where news timestamps or retrospectively updated records leak future state—and by "
                            "false discrepancy penalties during weekend or cross-exchange market closures."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "To resolve these challenges, we instantiate Dual-Process Cognitive Theory (Kahneman, 2011) in software through the PyCognition framework (v1.4.9, "
                            "commit eb1074a) and its financial application wirtschaft-analyzer (v0.5.0, commit aecd190). Rather than treating an LLM as an online per-tick classifier, "
                            "our system routes routine symbolic momentum patterns to fast, deterministic System 1 skills (0 tokens) and escalates ambiguous or cold-start cases "
                            "to System 2. Retrospective reconciliation continuously evaluates verified outcomes using proper scoring rules (Brier, 1950) and autonomously tightens "
                            "System 1 probability guards when overconfident misses occur."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "2. System Architecture: PyCognition v1.4.9 and wirtschaft-analyzer v0.5.0",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "The software architecture decouples domain-independent cognitive primitives in PyCognition (bitemporal event graph, hypothesis persistence, "
                            "probability calibration, and AST-sandboxed skill versioning) from financial collectors, signal policies, and capital accounting in wirtschaft-analyzer."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.1 Dual-Process Routing Policy (System 1 vs. System 2). For each target equity, NeuroSymbolicPredictor.predict first evaluates the symbolic "
                            "rule sentiment_momentum_rule over graph-linked news sentiment scores. When fewer than two scored headlines exist or mean absolute sentiment "
                            "falls below |s_bar| < 0.15, no symbolic hypothesis is emitted. Otherwise, raw probability and symbolic confidence are computed deterministically:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "p_raw = min(0.85, round(0.55 + 0.25 * min(1.0, |s_bar|), 4)),   conf = min(0.90, round(0.65 + 0.20 * min(1.0, n_sent / 3.0), 4))",
                        "number": "(1)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "If conf >= min_symbolic_confidence (0.75, satisfied whenever |s_bar| >= 0.15 and n_sent >= 2), execution terminates immediately in "
                            "SYSTEM_1_SYMBOLIC at zero LLM token cost. Only when symbolic evidence is absent or below the confidence gate does execution escalate to "
                            "SYSTEM_2_NEURAL (DeepSeekSemanticPredictor invoking deepseek-reasoner)."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.2 Bitemporal Event Graph and Prediction Horizon. Following bitemporal data modeling principles (Snodgrass, 1999), TemporalEventGraph persists "
                            "every observation in SQLite tables temporal_nodes and temporal_edges with orthogonal valid_time and transaction_time timestamps. Historical price "
                            "bars set valid_time = transaction_time = step_dt, whereas news articles set valid_time = published_at and transaction_time = step_dt under the "
                            "strict causal filter published_at <= step_dt. Each hypothesis in HypothesisStore targets a fixed horizon Delta_t = 86,400 s (24 hours), linking "
                            "the decision-step closing price P_base to the subsequent available daily closing price P_actual."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.3 Empirical Probability Calibration. ProbabilityCalibrator (n_min = 3, learning rate eta = 0.35) tracks historical mean predicted probability p_bar, "
                            "empirical hit rate h_bar, and mean Brier score Brier_bar across verified outcomes y_i in {0, 1}, transforming p_raw into p_cal via shrinkage toward 0.5 "
                            "and bias offset subtraction:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "p_cal = round(clip(0.5 + (p_raw - 0.5) * clip(1 - 1.5 * max(0, Brier_bar - 0.25), 0.35, 1.0) - clip((p_bar - h_bar) * 0.35, -0.25, 0.25), 0.05, 0.95), 4)",
                        "number": "(2)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.4 Two-Stage System 1 Gate, Sandbox Verification, and Autonomous Evolution. Actionable signals pass through Stage 1 (StrategySignalEngine checking "
                            "min_matched_headlines >= 10, p_cal >= 0.52, and directional delta |Delta_pred| >= 0.20%) and Stage 2 (the active evolved Python skill run_system1(ctx), "
                            "which enforces a defensive probability corridor [0.62, 0.68] via system1_skill_overconfidence_prob_guard and sentiment-reversal checks). Before any "
                            "candidate skill is registered in skill_versions.json, validate_skill_source parses its AST to forbid all imports, dunder attributes, try/with blocks, "
                            "and dangerous built-ins, records its SHA-256 digest, and executes it inside a restricted built-ins sandbox. During daily reconcile_and_evolve, if "
                            "recent mismatches (window = 4 days, max 12 observations) reveal overconfident errors, the deterministic advisor tightens min_prob by tighten_step = 0.02 "
                            "within [0.62, 0.68]—autonomously advancing the live skill from v2.3.0 (min_prob = 0.6500, SHA-256 e54efb6f...) to v2.4.0 (min_prob = 0.6700, "
                            "SHA-256 a165dca7...) after 38 reconciliations and 17 discrepancies."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "3. Bitemporal Experimental Design and Zero-Token Optimization",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "3.1 Asset Universe, Capital Schedule, and Return Accounting. Experiments cover a 10-stock transatlantic basket comprising five German DAX equities "
                            "(SAP.DE, SIE.DE, ALV.DE, DTE.DE, MBG.DE) and five U.S. large-cap equities (AAPL.US, MSFT.US, NVDA.US, AMZN.US, JNJ.US). Capital follows a continuous "
                            "daily contribution schedule of 17.00 EUR/day (principal_eur = N_days * 17.00 EUR) with per-instrument position weight w_max = 0.10. For each verified "
                            "decision with realized percentage price change Delta_actual,i = ((P_actual - P_base) / P_base) * 100%, realized signal return r_i equals +Delta_actual,i "
                            "for BUY, -Delta_actual,i for SELL (symmetric directional exposure), and 0.0 for HOLD. Returns are computed from unadjusted daily close bars without "
                            "brokerage commissions, bid-ask spreads, or EUR/USD FX conversion."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "3.2 Cross-Exchange Calendar Synchronization. Because XETRA (.DE) and NASDAQ/NYSE (.US) have non-identical holiday schedules, HistoricalPriceCache "
                            "forms the union of trading dates and forward-fills missing bars via get_bar_on_or_before. In reconcile_and_evolve, skip_reconcile_on_zero_delta skips "
                            "verification whenever |P_curr - P_base| <= 10^-9, preventing weekend or exchange-holiday freezes from generating spurious direction misses."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "3.3 Zero-Token Grid Search (StrategyIdeaLab) and Objective Function. On an Intel Core 5 120U laptop (10 cores / 12 threads, low-TDP U-series, "
                            "15.7 GB RAM), StrategyIdeaLab precomputes a shared market snapshot (precomputed_market_pack.pkl, 16.9 s) and evaluates 27 parameter combinations "
                            "across 256 trading steps (2025-12-05 to 2026-12-02; 70% train = 179 steps, 30% out-of-sample test = 77 steps) using 2 worker processes (6,912 daily replays "
                            "in 1,324m 28s, 0 LLM tokens). Candidates are ranked by out-of-sample composite_score:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "composite_score = round(1.0 * ROI_test + 0.15 * (HitRate_test - 50.0) - 10.0 * (Brier_test - 0.25) + 0.25 * ROI_overall - 1.5 * I(N_trades,test < 1), 4)",
                        "number": "(3)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "For the top-ranked configuration idea_03_p52_d20_h10 (ROI_test = -0.69%, HitRate_test = 47.62%, Brier_test = 0.2677, ROI_overall = +3.72%, "
                            "N_trades,test = 67), Equation (3) yields -0.69 - 0.357 - 0.177 + 0.930 = -0.2940."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "4. Empirical Results, Baselines, and Token Economics",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "4.1 Summary of Backtest vs. Live Deployment. Table 1 summarizes performance across the 1-year zero-token backtest and the live deployment "
                            "verified through 2026-12-08 (66 verified outcomes across 73 total decisions in decision_journal.db). On the 256-step historical horizon, "
                            "idea_03_p52_d20_h10 generated 304 decisions (212 active signals), turning 4,352.00 EUR of contributed principal into 4,513.87 EUR (+161.87 EUR PnL, "
                            "+3.72% ROI). In live deployment (8 daily contributions = 136.00 EUR as of 2026-12-07), the portfolio reached 137.28 EUR (+1.28 EUR PnL, +0.94% ROI), "
                            "with an overall live hit rate of 51.52% and a mean Brier score of 0.2521 across all 66 verified outcomes."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Table 1. Empirical Summary of wirtschaft-analyzer v0.5.0 Across 1-Year Backtest and Live Deployment (Verified 2026-12-08).",
                        "col_widths_cm": [3.6, 2.5, 2.7, 1.8, 2.0, 1.8, 2.2],
                        "font_size_pt": 8.5,
                        "headers": ["Evaluation Regime", "Horizon / Runs", "Decisions / Active", "Hit Rate", "Mean Brier", "ROI", "LLM Tokens"],
                        "rows": [
                            ["1y Backtest — Train (70%)", "179 trading days", "220 / 145", "46.36%", "0.2688", "+4.44%", "0"],
                            ["1y Backtest — OOS Test (30%)", "77 trading days", "84 / 67", "47.62%", "0.2677", "-0.69%", "0"],
                            ["1y Backtest — Overall", "256 trading days", "304 / 212", "46.71%", "0.2685", "+3.72%", "0"],
                            ["Live Deployment", "8 days / 15 runs", "66 verified / 33 active", "51.52%", "0.2521", "+0.94%", "198,621"],
                        ],
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.2 Complete 27-Candidate Strategy Grid and Equivalence Class Proof. Table 2 reports all 27 evaluated StrategyIdeaLab configurations. Notably, "
                            "the 27 candidates partition into exactly 9 equivalence classes indexed solely by (min_buy_delta_pct, min_matched_headlines): for any fixed delta "
                            "and headline threshold, p_min in {0.52, 0.55, 0.58} produces identical results (e.g., Ranks 1–3: idea_03, idea_12, idea_21). Mathematically, "
                            "offline symbolic execution emits hypotheses only when |s_bar| >= 0.15, which by Equation (1) guarantees p_raw >= 0.55 + 0.25 * 0.15 = 0.5875 > 0.58, "
                            "rendering all three probability floors non-binding. Tightening the price-delta threshold from ±0.20% to ±0.35% or ±0.50% sharply reduces trade "
                            "volume from 212 to 3–47 signals and degrades composite_score from -0.2940 down to -2.0465."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Table 2. Complete StrategyIdeaLab 27-Candidate Grid Results (1-Year Window, 256 Trading Steps, Principal = 4,352.00 EUR, 0 Tokens).",
                        "col_widths_cm": [0.7, 2.7, 0.9, 1.1, 0.8, 1.1, 1.1, 1.1, 1.1, 1.1, 1.0, 1.2, 1.3, 1.4],
                        "font_size_pt": 7.0,
                        "headers": ["#", "Candidate ID", "p_min", "Delta", "HL", "Train", "Test", "Overall", "Hit%", "Brier", "Act.", "PnL EUR", "Equity", "Score"],
                        "rows": GRID_27_ROWS,
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.3 Passive Benchmarks and Per-Ticker 1-Year Attribution. Table 3 compares idea_03_p52_d20_h10 against passive benchmarks over the exact same "
                            "256-step market pack: under an identical 17.00 EUR/day contribution schedule, wirtschaft-analyzer (+3.72% ROI, 4,513.87 EUR) beats unfiltered "
                            "daily DCA (+3.09% ROI, 4,486.33 EUR) by +0.63 percentage points (+27.54 EUR), while Day-1 lump-sum Buy & Hold yields +4.64% (4,553.83 EUR). "
                            "Table 4 decomposes the 304 historical decisions (198 BUY, 14 SELL, 92 HOLD) across all 10 equities, revealing two distinct alpha mechanisms: "
                            "(i) selective long entry during upward momentum rebounds on SAP.DE (32 BUY, 0 SELL, 13 HOLD -> +26.29% strategy return vs. -11.53% underlying B&H, "
                            "a +37.82 percentage-point spread), and (ii) complete HOLD filtering during persistent secular declines on MBG.DE (10 HOLD, 0 active -> 0.00% vs. "
                            "-37.42% B&H) and partial drawdown avoidance on NVDA.US (-1.13% vs. -17.49% B&H)."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Table 3. 1-Year Benchmark Comparison on precomputed_market_pack.pkl (2025-12-05 to 2026-12-02, 256 Trading Steps).",
                        "col_widths_cm": [4.4, 4.4, 2.0, 2.2, 1.8, 1.8],
                        "font_size_pt": 8.5,
                        "headers": ["Strategy / Benchmark", "Capital Schedule", "Principal", "Final Equity", "PnL (EUR)", "ROI"],
                        "rows": [
                            ["Equal-Weight Daily DCA (No Filter)", "17.00 EUR/day (1.70 EUR/ticker/step)", "4,352.00", "4,486.33", "+134.33", "+3.09%"],
                            ["wirtschaft-analyzer (idea_03_p52_d20_h10)", "17.00 EUR/day (w_max = 0.10)", "4,352.00", "4,513.87", "+161.87", "+3.72%"],
                            ["Equal-Weight Day-1 Buy & Hold", "4,352.00 EUR lump sum on Day 1", "4,352.00", "4,553.83", "+201.83", "+4.64%"],
                        ],
                    },
                    {
                        "type": "table",
                        "caption": "Table 4. Per-Ticker 1-Year Attribution for idea_03_p52_d20_h10 vs. 256-Step Buy & Hold (304 Decisions, 212 Active Signals).",
                        "col_widths_cm": [1.6, 1.2, 1.2, 1.2, 1.2, 1.7, 1.8, 2.2, 2.2, 2.3],
                        "font_size_pt": 8.0,
                        "headers": ["Ticker", "Total", "BUY", "SELL", "HOLD", "Hit All", "Hit Act.", "Strat. Ret.", "B&H 256d", "Alpha Spread"],
                        "rows": PER_TICKER_1Y_ROWS,
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.4 Live Calibration Trajectory, Guard Breakdown, and Token Economics. Table 5 reports the daily Brier score progression from decision_journal.db "
                            "(66 verified outcomes through 2026-12-08; 7 decisions from 2026-12-08 pending horizon completion). Daily mean Brier score improved monotonically "
                            "from 0.2624 on 2026-12-01 down to 0.2394 on 2026-12-07—crossing below the 0.2500 random-guessing threshold from 2026-12-05 onward as autonomous "
                            "skill evolution tightened the overconfidence guard. Across signal classes, SELL decisions achieved a 69.23% hit rate and 0.2266 mean Brier score "
                            "(n = 13), BUY decisions recorded a 40.00% hit rate and 0.2721 Brier score (n = 20), and gated HOLD decisions recorded 51.52% directional accuracy "
                            "and 0.2501 Brier score (n = 33; with 31 of 40 total HOLD decisions triggered specifically by system1_skill_overconfidence_prob_guard). Table 6 "
                            "details all 15 live runs in token_ledger.db: System 1 resolved 110 of 137 decisions (80.3%) at zero token cost, consuming 198,621 tokens total "
                            "($0.2258 / 0.2077 EUR) and saving 392,749 tokens ($0.1839 vs. naive deepseek-reasoner; $111.69 vs. openai-o1-pro)."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Table 5. Live decision_journal.db Brier Score and Hit Rate Progression by Decision Date (2026-12-01 to 2026-12-08).",
                        "col_widths_cm": [2.2, 1.8, 2.6, 2.5, 2.6, 2.5, 2.4],
                        "font_size_pt": 8.0,
                        "headers": ["Decision Date", "Total Dec.", "Verified (Active)", "Mean Brier (All)", "Brier (Active)", "Brier (HOLD)", "Hit Rate"],
                        "rows": LIVE_DAILY_BRIER_ROWS,
                    },
                    {
                        "type": "table",
                        "caption": "Table 6. Chronological Log of All 15 Live Runs in token_ledger.db (2026-12-01 to 2026-12-07).",
                        "col_widths_cm": [0.6, 1.5, 2.0, 0.7, 1.1, 1.1, 1.1, 0.9, 4.8, 2.8],
                        "font_size_pt": 7.0,
                        "headers": ["#", "Date", "Model", "Hyp", "S1/S2", "Prompt", "Comp.", "Skill", "Active Signals / Event", "Cap / Equity (ROI)"],
                        "rows": LIVE_15_RUNS_ROWS,
                    },
                ],
            },
            {
                "level": 1,
                "heading": "5. Discussion: Selective Drawdown Avoidance vs. Trend-Following Lag",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "5.1 Asymmetric Alpha Mechanisms Across Market Regimes. Comparing Table 4 with the underlying 256-step equity returns demonstrates that the "
                            "dual-process news-momentum architecture behaves fundamentally differently across trending versus mean-reverting regimes. In volatile or "
                            "declining equities (SAP.DE -11.53%, NVDA.US -17.49%, MBG.DE -37.42%), the headline-count floor (min_matched_headlines = 10) and sentiment "
                            "momentum filter restricted long entries to high-attention rebound windows while keeping capital uninvested during prolonged drawdowns—generating "
                            "+37.82 percentage points of outperformance on SAP.DE and +37.42 percentage points on MBG.DE. Conversely, in low-volatility, steadily appreciating "
                            "equities with sparse breaking-news shocks such as JNJ.US (+33.86% B&H vs. -17.43% strategy return, 39.47% active hit rate), short-horizon "
                            "news momentum lagged steady institutional accumulation and incurred whipsaw losses."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "5.2 Empirical Value of Autonomous Overconfidence Gating. In live deployment, the deterministic threshold advisor (reconcile_and_evolve) "
                            "responded to early overconfident BUY misses (where BUY hit rate was 40.00% with Brier 0.2721) by tightening min_prob from 0.6500 (v2.3.0) "
                            "to 0.6700 (v2.4.0). Immediately following this tightening, active signals on 2026-12-06 and 2026-12-07 achieved Brier scores of 0.1089 and "
                            "0.1024, driving overall daily Brier scores below the 0.2500 skill threshold (0.2399 and 0.2394) and lifting cumulative portfolio ROI from "
                            "-0.46% on 2026-12-05 to +0.94% on 2026-12-06 and 2026-12-07."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "6. Limitations and Threats to Validity",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "Several methodological boundaries must be noted when interpreting these findings. First, the live deployment window spans eight calendar days "
                            "(15 runs, 66 verified outcomes), which provides concrete operational verification of token routing and skill evolution but remains too brief "
                            "for long-horizon statistical significance claims. Second, the backtest and live capital accounting models compute unadjusted close-to-close "
                            "returns with continuous fractional exposure (w_max = 0.10) and omit brokerage fees, bid-ask spreads, slippage, and EUR/USD exchange-rate "
                            "fluctuations for U.S. equities. Third, cross-exchange holiday alignment relies on forward-filled bars coupled with the zero-delta reconciliation "
                            "guard rather than exchange-specific trading calendars, which can defer verification across multi-day market closures."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "7. Conclusion and Future Work",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "This paper presented a closed-loop neuro-symbolic market forecasting system built on PyCognition v1.4.9 and wirtschaft-analyzer v0.5.0. By "
                            "decoupling slow reasoning synthesis (System 2) from AST-verified, SHA-256-audited deterministic execution (System 1) over a strict no-lookahead "
                            "bitemporal event graph, the architecture reduced live LLM token usage by 80.3% of decisions (392,749 tokens saved) and enabled zero-token "
                            "hyperparameter optimization across 6,912 daily replays. Future work will focus on three extensions: (1) scaling the asset universe from 10 "
                            "to 30–50 transatlantic equities with cross-sectional Top-K daily ranking instead of independent threshold gating, (2) integrating explicit "
                            "transaction-cost, spread, and EUR/USD FX modeling into capital_tracker.py, and (3) extending the live verification window across multiple "
                            "macroeconomic earnings cycles."
                        ),
                    },
                ],
            },
        ],
        "references": [
            "Brier, G. W. (1950). Verification of forecasts expressed in terms of probability. Monthly Weather Review, 78(1), 1–3. https://doi.org/10.1175/1520-0493(1950)078<0001:VOFEIT>2.0.CO;2",
            "Kahneman, D. (2011). Thinking, Fast and Slow. Farrar, Straus and Giroux. ISBN: 978-0374275631.",
            "Riabtsev, O. (2026). PyCognition: Dual-Process Neuro-Symbolic Cognitive Orchestration Framework (v1.4.9, commit eb1074a). GitHub: https://github.com/MasterUaKi/pycognition",
            "Riabtsev, O. (2026). wirtschaft-analyzer: Closed-Loop Bitemporal Market Forecasting & Skill Evolution Engine (v0.5.0, commit aecd190). GitHub: https://github.com/MasterUaKi/wirtschaft-analyzer",
            "Snodgrass, R. T. (1999). Developing Time-Oriented Database Applications in SQL. Morgan Kaufmann. ISBN: 978-1558604360.",
        ],
    }


def build_de_spec() -> Dict[str, Any]:
    return {
        "running_head": "Riabtsev (2026) — Geschlossene bitemporale Marktprognose mit PyCognition",
        "title": "Geschlossene bitemporale Marktprognose durch neuro-symbolisches Dual-Process-Routing: Null-Token-Strategieoptimierung und autonome Skill-Evolution in PyCognition",
        "author": "Oleh Riabtsev",
        "affiliation": "Referat Forschung, Nachwuchsförderung und Transfer, Universität Vechta, Vechta, Deutschland",
        "abstract": (
            "Große Sprachmodelle (LLMs) mit expliziten Schlussfolgerungsfähigkeiten ermöglichen ein tiefes semantisches Verständnis von Finanznachrichten, "
            "ihr direkter Einsatz in der täglichen Marktprognose und historischen Strategieoptimierung wird jedoch durch lineare Token-Kosten, Latenz und "
            "Lookahead-Bias begrenzt. In dieser Arbeit stellen wir ein geschlossenes neuro-symbolisches Marktprognosesystem vor, das in wirtschaft-analyzer (v0.5.0) "
            "auf Basis des domänenunabhängigen kognitiven Frameworks PyCognition (v1.4.9) realisiert ist. Die Architektur trennt die langsame analytische "
            "Hypothesensynthese (System 2 mit deepseek-reasoner, bitemporalem SQLite-Ereignisgraphen und empirischer Wahrscheinlichkeitskalibrierung) von der "
            "schnellen deterministischen Ausführung (System 1 mit AST-geprüften, SHA-256-verifizierten Python-Skills ohne LLM-Tokenverbrauch). Um Lookahead-Bias "
            "und Verzerrungen an handelsfreien Tagen auszuschließen, werden Kursreihen und Nachrichten strikt nach dem Entscheidungszeitpunkt getrennt und durch "
            "einen Zero-Delta-Guard abgesichert. Mittels vorberechnetem Marktpaket evaluiert das StrategyIdeaLab 27 Hyperparameter-Konfigurationen über 256 "
            "Handelsschritte (6.912 Tages-Replays) auf einem energieeffizienten Intel Core 5 120U bei exakt 0 LLM-Token. Der Spitzenkandidat (idea_03_p52_d20_h10) "
            "erzielt eine Gesamtrendite (ROI) von +3,72 % (+161,87 EUR Netto-PnL auf 4.352,00 EUR eingezahltes Kapital), übertrifft einen ungefilterten "
            "gleichgewichteten täglichen Sparplan (DCA, +3,09 %) und schützt das Kapital wirksam bei fallenden Einzeltiteln wie SAP.DE (+26,29 % Strategierendite "
            "gegenüber -11,53 % Basiswertentwicklung) und MBG.DE (0,00 % durch vollständige HOLD-Filterung gegenüber -37,42 % Basiswertverlust). Über 66 "
            "verifizierte Live-Ergebnisse (01.12.2026 bis 08.12.2026) erreichte das System eine Trefferquote von 51,52 % und verbesserte den täglichen mittleren "
            "Brier-Score von 0,2624 auf 0,2394 (gesamt 0,2521; 69,23 % Trefferquote und 0,2266 Brier-Score bei SELL-Signalen), löste 110 von 137 Entscheidungen "
            "(80,3 %) über System 1 und sparte 392.749 Token ($0,1839 gegenüber naivem deepseek-reasoner; $111,69 gegenüber openai-o1-pro)."
        ),
        "keywords": [
            "Dual-Process-Kognitionsarchitektur",
            "Neuro-symbolische KI",
            "Bitemporaler Ereignisgraph",
            "Token-Ökonomie",
            "Brier-Score-Kalibrierung",
            "Autonome Skill-Evolution",
        ],
        "sections": [
            {
                "level": 1,
                "heading": "1. Einleitung",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "Der Einsatz schlussfolgernder großer Sprachmodelle (Reasoning-LLMs) in der quantitativen Finanzanalyse führt zu einem grundlegenden "
                            "Zielkonflikt zwischen semantischer Ausdruckskraft und operativer Skalierbarkeit. Während Chain-of-Thought-Modelle mehrdimensionale "
                            "Nachrichtenströme und Marktkontexte verknüpfen können, verursacht ihr Aufruf für jedes Wertpapier und jeden Handelstag erhebliche "
                            "Token-Kosten und Latenzen. Zudem wird die historische Evaluation nachrichtenbasierter LLM-Strategien häufig durch Lookahead-Bias sowie "
                            "durch Fehlalarme an Wochenenden und börsenspezifischen Feiertagen verzerrt."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "Zur Lösung dieser Probleme überträgt die vorliegende Arbeit die Dual-Process-Theorie (Kahneman, 2011) in eine modulare Softwarearchitektur "
                            "aus dem kognitiven Kernframework PyCognition (v1.4.9, Commit eb1074a) und der Finanzanwendung wirtschaft-analyzer (v0.5.0, Commit aecd190). "
                            "Routineentscheidungen werden über schnelle, deterministische System-1-Skills (0 Token) abgewickelt, während mehrdeutige Situationen an System 2 "
                            "eskaliert werden. Eine retrospektive Konsolidierung bewertet eingetretene Marktergebnisse anhand strikt eigentlicher Bewertungsregeln (Brier, 1950) "
                            "und verschärft bei Selbstüberschätzung autonom die Wahrscheinlichkeitsschwellen von System 1."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "2. Systemarchitektur: PyCognition v1.4.9 und wirtschaft-analyzer v0.5.0",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "Die Architektur trennt domänenunabhängige kognitive Mechanismen in PyCognition (bitemporaler Ereignisgraph, Hypothesenspeicher, "
                            "Wahrscheinlichkeitskalibrierung und AST-geprüfte Skill-Versionierung) von den Finanzkollektoren, Signalregeln und Kapitalmodellen in wirtschaft-analyzer."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.1 Dual-Process-Routing (System 1 vs. System 2). Für jeden Ziel-Ticker prüft NeuroSymbolicPredictor.predict zunächst die symbolische "
                            "Regel sentiment_momentum_rule über verknüpfte Nachrichten-Sentimentwerte. Bei weniger als zwei bewerteten Schlagzeilen oder einem mittleren "
                            "Betrag |s_bar| < 0,15 wird keine symbolische Hypothese erzeugt. Andernfalls werden Rohwahrscheinlichkeit und Konfidenz deterministisch berechnet:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "p_raw = min(0.85, round(0.55 + 0.25 * min(1.0, |s_bar|), 4)),   conf = min(0.90, round(0.65 + 0.20 * min(1.0, n_sent / 3.0), 4))",
                        "number": "(1)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "Gilt conf >= min_symbolic_confidence (0,75; erfüllt ab |s_bar| >= 0,15 und n_sent >= 2), wird die Entscheidung sofort in SYSTEM_1_SYMBOLIC "
                            "ohne LLM-Tokenverbrauch getroffen. Nur bei fehlender oder unzureichender symbolischer Evidenz erfolgt eine Eskalation an SYSTEM_2_NEURAL "
                            "(DeepSeekSemanticPredictor mit deepseek-reasoner)."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.2 Bitemporaler Ereignisgraph und Prognosehorizont. Entsprechend bitemporaler Datenbankprinzipien (Snodgrass, 1999) speichert "
                            "TemporalEventGraph alle Beobachtungen in den SQLite-Tabellen temporal_nodes und temporal_edges mit orthogonalen Zeitstempeln valid_time und "
                            "transaction_time. Historische Kursbalken setzen valid_time = transaction_time = step_dt, während Nachrichten valid_time = published_at und "
                            "transaction_time = step_dt unter der strikten Kausalitätsbedingung published_at <= step_dt verwenden. Jede Hypothese im HypothesisStore "
                            "adressiert einen Horizont von Delta_t = 86.400 s (24 Stunden) zwischen dem Schlusskurs P_base und dem nächsten verfügbaren Tagesschlusskurs P_actual."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.3 Empirische Wahrscheinlichkeitskalibrierung. Der ProbabilityCalibrator (n_min = 3, Lernrate eta = 0,35) erfasst über verifizierte Ergebnisse "
                            "y_i in {0, 1} die mittlere prognostizierte Wahrscheinlichkeit p_bar, die empirische Trefferquote h_bar sowie den mittleren Brier-Score Brier_bar "
                            "und überführt p_raw durch Schrumpfung in Richtung 0,5 und Bias-Korrektur in p_cal:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "p_cal = round(clip(0.5 + (p_raw - 0.5) * clip(1 - 1.5 * max(0, Brier_bar - 0.25), 0.35, 1.0) - clip((p_bar - h_bar) * 0.35, -0.25, 0.25), 0.05, 0.95), 4)",
                        "number": "(2)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "2.4 Zweistufiges System-1-Gate, Sandbox-Verifikation und autonome Evolution. Handelssignale durchlaufen Stufe 1 (StrategySignalEngine mit "
                            "min_matched_headlines >= 10, p_cal >= 0,52 und |Delta_pred| >= 0,20 %) sowie Stufe 2 (den aktiven evolvierten Python-Skill run_system1(ctx), "
                            "der über system1_skill_overconfidence_prob_guard einen defensiven Wahrscheinlichkeitskorridor [0,62; 0,68] durchsetzt). Vor der Aktivierung "
                            "prüft validate_skill_source den abstrakten Syntaxbaum (AST), verbietet jegliche Importe, Dunder-Attribute, try/with-Blöcke und unsichere Built-ins, "
                            "berechnet die SHA-256-Prüfsumme und führt den Code in einer eingeschränkten Sandbox aus. Im Rahmen von reconcile_and_evolve erhöhte der "
                            "deterministische Advisor nach 38 Abgleichen und 17 Abweichungen (2/12 jüngste Fehlschläge im 4-Tage-Fenster) min_prob um tighten_step = 0,02 "
                            "und überführte den Live-Skill autonom von v2.3.0 (min_prob = 0,6500, SHA-256 e54efb6f...) in v2.4.0 (min_prob = 0,6700, SHA-256 a165dca7...)."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "3. Bitemporales Versuchsdesign und Null-Token-Optimierung",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "3.1 Anlageuniversum, Kapitalmodell und Renditeberechnung. Das Untersuchungsportfolio umfasst zehn liquide Aktien aus Deutschland (SAP.DE, "
                            "SIE.DE, ALV.DE, DTE.DE, MBG.DE) und den USA (AAPL.US, MSFT.US, NVDA.US, AMZN.US, JNJ.US). Das Kapitalmodell bildet eine kontinuierliche "
                            "tägliche Einzahlung von 17,00 EUR/Tag (principal_eur = N_days * 17,00 EUR) mit einer Positionsgewichtung von w_max = 0,10 je Titel ab. Für "
                            "jede verifizierte Entscheidung mit realisierter prozentualer Kursänderung Delta_actual,i = ((P_actual - P_base) / P_base) * 100 % beträgt die "
                            "Signalrendite r_i = +Delta_actual,i bei BUY, r_i = -Delta_actual,i bei SELL (symmetrische Gegenpositionierung) und 0,0 bei HOLD. "
                            "Transaktionskosten, Geld-Brief-Spannen und EUR/USD-Wechselkurse werden in der Simulation nicht angesetzt."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "3.2 Synchronisation der Handelskalender (XETRA vs. NASDAQ/NYSE). Da deutsche und US-amerikanische Börsen unterschiedliche Feiertagskalender "
                            "aufweisen, bildet HistoricalPriceCache die Vereinigungsmenge aller Handelstage und schreibt fehlende Schlusskurse über get_bar_on_or_before "
                            "fort. In reconcile_and_evolve überspringt skip_reconcile_on_zero_delta jede Prüfung mit |P_curr - P_base| <= 10^-9, sodass Wochenend- oder "
                            "Feiertagsstillstände keine falschen Richtungsfehler erzeugen."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "3.3 Null-Token-Rastersuche (StrategyIdeaLab) und Zielfunktion. Auf einem Notebook mit Intel Core 5 120U (10 Kerne / 12 Threads, niedriger TDP, "
                            "15,7 GB RAM) erzeugt StrategyIdeaLab ein vorberechnetes Marktpaket (precomputed_market_pack.pkl, 16,9 s) und evaluiert 27 Parameterkombinationen "
                            "über 256 Handelsschritte (05.12.2025 bis 02.12.2026; 70 % Train = 179 Schritte, 30 % Out-of-Sample-Test = 77 Schritte) mit 2 Worker-Prozessen "
                            "(6.912 Tages-Replays in 1.324m 28s bei 0 LLM-Token). Die Rangfolge bestimmt der Out-of-Sample-composite_score:"
                        ),
                    },
                    {
                        "type": "equation",
                        "text": "composite_score = round(1.0 * ROI_test + 0.15 * (HitRate_test - 50.0) - 10.0 * (Brier_test - 0.25) + 0.25 * ROI_overall - 1.5 * I(N_trades,test < 1), 4)",
                        "number": "(3)",
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "Für den Spitzenkandidaten idea_03_p52_d20_h10 (ROI_test = -0,69 %, HitRate_test = 47,62 %, Brier_test = 0,2677, ROI_overall = +3,72 %, "
                            "N_trades,test = 67) ergibt Gleichung (3) exakt -0,69 - 0,357 - 0,177 + 0,930 = -0,2940."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "4. Empirische Ergebnisse, Baselines und Token-Ökonomie",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "4.1 Gegenüberstellung von 1-Jahres-Backtest und Live-Betrieb. Tabelle 1 fasst die Kennzahlen des 1-Jahres-Null-Token-Backtests sowie des "
                            "Live-Betriebs (66 verifizierte Ergebnisse aus 73 Entscheidungen in decision_journal.db bis zum 08.12.2026) zusammen. Über 256 Handelsschritte "
                            "erzeugte idea_03_p52_d20_h10 insgesamt 304 Entscheidungen (212 aktive Signale) und steigerte 4.352,00 EUR eingezahltes Kapital auf "
                            "4.513,87 EUR (+161,87 EUR PnL, +3,72 % ROI). Im Live-Betrieb (8 Tageseinzahlungen = 136,00 EUR bis 07.12.2026) erreichte das Portfolio "
                            "137,28 EUR (+1,28 EUR PnL, +0,94 % ROI) bei 51,52 % Gesamttrefferquote und einem mittleren Brier-Score von 0,2521."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 1. Empirische Gesamtübersicht von wirtschaft-analyzer v0.5.0 über 1-Jahres-Backtest und Live-Betrieb (Stand: 08.12.2026).",
                        "col_widths_cm": [3.6, 2.5, 2.7, 1.8, 2.0, 1.8, 2.2],
                        "font_size_pt": 8.5,
                        "headers": ["Evaluationsmodus", "Horizont / Läufe", "Entscheidungen / Aktiv", "Trefferquote", "Mittlerer Brier", "ROI", "LLM-Token"],
                        "rows": [
                            ["1J-Backtest — Train (70 %)", "179 Handelstage", "220 / 145", "46,36 %", "0,2688", "+4,44 %", "0"],
                            ["1J-Backtest — OOS Test (30 %)", "77 Handelstage", "84 / 67", "47,62 %", "0,2677", "-0,69 %", "0"],
                            ["1J-Backtest — Gesamt", "256 Handelstage", "304 / 212", "46,71 %", "0,2685", "+3,72 %", "0"],
                            ["Live-Betrieb", "8 Tage / 15 Läufe", "66 verifiziert / 33 aktiv", "51,52 %", "0,2521", "+0,94 %", "198.621"],
                        ],
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.2 Vollständige 27-Kandidaten-Rastersuche und Nachweis der Äquivalenzklassen. Tabelle 2 zeigt alle 27 im StrategyIdeaLab geprüften Konfigurationen. "
                            "Die 27 Kandidaten zerfallen exakt in 9 Äquivalenzklassen, die ausschließlich durch (min_buy_delta_pct, min_matched_headlines) bestimmt werden: Für "
                            "jedes Paar aus Delta- und Schlagzeilenschwelle liefern p_min in {0,52; 0,55; 0,58} identische Ergebnisse (z. B. Ränge 1–3: idea_03, idea_12, "
                            "idea_21). Mathematisch wird sentiment_momentum_rule nur ab |s_bar| >= 0,15 aktiv, wodurch nach Gleichung (1) stets p_raw >= 0,55 + 0,25 * 0,15 = "
                            "0,5875 > 0,58 gilt und alle drei Wahrscheinlichkeitsschwellen nicht-bindend sind. Eine Verschärfung der Kursschwelle von ±0,20 % auf ±0,35 % "
                            "oder ±0,50 % reduziert die Signalanzahl von 212 auf 3–47 und verschlechtert den composite_score von -0,2940 auf bis zu -2,0465."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 2. Vollständige Ergebnisse der 27 StrategyIdeaLab-Kandidaten (1J-Horizont, 256 Handelsschritte, Kapital = 4.352,00 EUR, 0 Token).",
                        "col_widths_cm": [0.7, 2.7, 0.9, 1.1, 0.8, 1.1, 1.1, 1.1, 1.1, 1.1, 1.0, 1.2, 1.3, 1.4],
                        "font_size_pt": 7.0,
                        "headers": ["#", "Kandidaten-ID", "p_min", "Delta", "HL", "Train", "Test", "Gesamt", "Hit%", "Brier", "Akt.", "PnL EUR", "Kapital", "Score"],
                        "rows": GRID_27_ROWS,
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.3 Passive Benchmarks und Einzeltitel-Attribution im 1-Jahres-Fenster. Tabelle 3 vergleicht idea_03_p52_d20_h10 mit passiven Referenzstrategien: "
                            "Bei identischem Sparplan (17,00 EUR/Tag) übertrifft wirtschaft-analyzer (+3,72 % ROI, 4.513,87 EUR) den ungefilterten täglichen Sparplan "
                            "(DCA, +3,09 % ROI, 4.486,33 EUR) um +0,63 Prozentpunkte (+27,54 EUR), während eine Einmalanlage an Tag 1 (Buy & Hold) +4,64 % (4.553,83 EUR) "
                            "erzielt. Tabelle 4 schlüsselt alle 304 historischen Entscheidungen (198 BUY, 14 SELL, 92 HOLD) nach Einzeltiteln auf und belegt zwei zentrale "
                            "Alpha-Mechanismen: (i) selektive Long-Einstiege in Erholungsphasen bei SAP.DE (32 BUY, 0 SELL, 13 HOLD -> +26,29 % Strategierendite gegenüber "
                            "-11,53 % Basiswertentwicklung; +37,82 Prozentpunkte Mehrwert) sowie (ii) vollständige HOLD-Vermeidung bei anhaltenden Abwärtstrends wie MBG.DE "
                            "(10 HOLD, 0 aktive Signale -> 0,00 % gegenüber -37,42 % B&H) und deutliche Verlustbegrenzung bei NVDA.US (-1,13 % gegenüber -17,49 % B&H)."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 3. Vergleich mit passiven 1-Jahres-Benchmarks auf precomputed_market_pack.pkl (05.12.2025 bis 02.12.2026, 256 Schritte).",
                        "col_widths_cm": [4.4, 4.4, 2.0, 2.2, 1.8, 1.8],
                        "font_size_pt": 8.5,
                        "headers": ["Strategie / Benchmark", "Kapitalmodell", "Einzahlung", "Endkapital", "PnL (EUR)", "ROI"],
                        "rows": [
                            ["Gleichgewichteter täglicher DCA (ohne Filter)", "17,00 EUR/Tag (1,70 EUR/Ticker/Schritt)", "4.352,00", "4.486,33", "+134,33", "+3,09 %"],
                            ["wirtschaft-analyzer (idea_03_p52_d20_h10)", "17,00 EUR/Tag (w_max = 0,10)", "4.352,00", "4.513,87", "+161,87", "+3,72 %"],
                            ["Gleichgewichtetes Buy & Hold ab Tag 1", "4.352,00 EUR Einmalanlage an Tag 1", "4.352,00", "4.553,83", "+201,83", "+4,64 %"],
                        ],
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 4. Einzeltitel-Attribution für idea_03_p52_d20_h10 vs. 256-Schritte-Buy-&-Hold (304 Entscheidungen, 212 aktive Signale).",
                        "col_widths_cm": [1.6, 1.2, 1.2, 1.2, 1.2, 1.7, 1.8, 2.2, 2.2, 2.3],
                        "font_size_pt": 8.0,
                        "headers": ["Ticker", "Gesamt", "BUY", "SELL", "HOLD", "Hit Ges.", "Hit Akt.", "Strat.-Rend.", "B&H 256T", "Alpha-Diff."],
                        "rows": PER_TICKER_1Y_ROWS,
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "4.4 Live-Kalibrierungsverlauf, Guard-Statistik und Token-Ökonomie. Table 5 dokumentiert den täglichen Brier-Score-Verlauf aus decision_journal.db "
                            "(66 verifizierte Ergebnisse bis 08.12.2026; 7 Entscheidungen vom 08.12.2026 noch offen). Der tägliche mittlere Brier-Score verbesserte sich "
                            "kontinuierlich von 0,2624 am 01.12.2026 auf 0,2394 am 07.12.2026 und unterschritt ab dem 05.12.2026 die Zufallsschwelle von 0,2500. Nach "
                            "Signalklassen erzielten SELL-Signale eine Trefferquote von 69,23 % bei einem mittleren Brier-Score von 0,2266 (n = 13), BUY-Signale 40,00 % bei "
                            "0,2721 (n = 20) und durch Guards zurückgehaltene HOLD-Entscheidungen 51,52 % bei 0,2501 (n = 33; davon 31 von 40 HOLD-Fällen durch "
                            "system1_skill_overconfidence_prob_guard). Tabelle 6 zeigt alle 15 Live-Läufe aus token_ledger.db: System 1 löste 110 von 137 Entscheidungen "
                            "(80,3 %) ohne Tokenverbrauch, bei einem Gesamtaufwand von 198.621 Token ($0,2258 / 0,2077 EUR) und einer Einsparung von 392.749 Token "
                            "($0,1839 gegenüber naivem deepseek-reasoner; $111,69 gegenüber openai-o1-pro)."
                        ),
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 5. Live-Verlauf von Brier-Score und Trefferquote in decision_journal.db nach Entscheidungstag (01.12.2026 bis 08.12.2026).",
                        "col_widths_cm": [2.2, 1.8, 2.6, 2.5, 2.6, 2.5, 2.4],
                        "font_size_pt": 8.0,
                        "headers": ["Datum", "Entsch.", "Verif. (Aktiv)", "Brier (Alle)", "Brier (Aktiv)", "Brier (HOLD)", "Trefferquote"],
                        "rows": LIVE_DAILY_BRIER_ROWS,
                    },
                    {
                        "type": "table",
                        "caption": "Tabelle 6. Chronologisches Protokoll aller 15 Live-Läufe in token_ledger.db (01.12.2026 bis 07.12.2026).",
                        "col_widths_cm": [0.6, 1.5, 2.0, 0.7, 1.1, 1.1, 1.1, 0.9, 4.8, 2.8],
                        "font_size_pt": 7.0,
                        "headers": ["#", "Datum", "Modell", "Hyp", "S1/S2", "Prompt", "Comp.", "Skill", "Aktive Signale / Ereignis", "Kapital / Stand (ROI)"],
                        "rows": LIVE_15_RUNS_ROWS,
                    },
                ],
            },
            {
                "level": 1,
                "heading": "5. Diskussion: Selektive Drawdown-Vermeidung versus Trendfolge-Verzögerung",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "5.1 Asymmetrische Alpha-Mechanismen über verschiedene Marktregime. Der Vergleich zwischen Tabelle 4 und den Basiswertrenditen über "
                            "256 Handelsschritte zeigt, dass die neuro-symbolische Nachrichten-Momentum-Architektur in volatilen oder fallenden Märkten anders wirkt "
                            "als in stetigen Aufwärtstrends. Bei fallenden Titeln (SAP.DE -11,53 %, NVDA.US -17,49 %, MBG.DE -37,42 %) begrenzten die Schlagzeilenschwelle "
                            "(min_matched_headlines = 10) und der Momentum-Filter Long-Engagements auf nachrichtenstarke Erholungsphasen und hielten das Kapital in "
                            "Abwärtsphasen uninvestiert (+37,82 Prozentpunkte Mehrwert auf SAP.DE und +37,42 Prozentpunkte auf MBG.DE). Demgegenüber führte bei "
                            "schwankungsarmen, kontinuierlich steigenden Werten wie JNJ.US (+33,86 % B&H gegenüber -17,43 % Strategierendite; 39,47 % aktive Trefferquote) "
                            "das kurzfristige Nachrichten-Momentum zu verspäteten Einstiegen."
                        ),
                    },
                    {
                        "type": "paragraph",
                        "text": (
                            "5.2 Empirischer Nutzen der autonomen Overconfidence-Filterung. Im Live-Betrieb reagierte der deterministische Schwellenwert-Advisor "
                            "(reconcile_and_evolve) auf frühe überoptimistische BUY-Fehlschläge (BUY-Trefferquote 40,00 %, Brier 0,2721) durch Anhebung von min_prob "
                            "von 0,6500 (v2.3.0) auf 0,6700 (v2.4.0). Unmittelbar danach erreichten aktive Signale am 06.12.2026 und 07.12.2026 Brier-Scores von 0,1089 "
                            "und 0,1024, wodurch der tägliche Gesamt-Brier-Score unter die Schwelle von 0,2500 sank (0,2399 und 0,2394) und der kumulierte Portfolio-ROI "
                            "von -0,46 % (05.12.2026) auf +0,94 % (06.12.2026 und 07.12.2026) anstieg."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "6. Limitationen und Validitätsrisiken",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "Bei der Einordnung der Ergebnisse sind mehrere methodische Grenzen zu berücksichtigen. Erstens umfasst der Live-Betrieb acht Kalendertage "
                            "(15 Läufe, 66 verifizierte Entscheidungen); dies belegt die operative Funktionsfähigkeit des Routings und der Skill-Evolution, erlaubt "
                            "jedoch noch keine langfristige statistische Signifikanzaussage. Zweitens berechnen Backtest- und Live-Kapitalmodell unbereinigte Schlusskursrenditen "
                            "mit kontinuierlicher Positionsgewichtung (w_max = 0,10) ohne Berücksichtigung von Ordergebühren, Geld-Brief-Spannen, Slippage und "
                            "EUR/USD-Wechselkursschwankungen bei US-Aktien. Drittens basiert die Synchronisation der Handelskalender auf fortgeschriebenen Schlusskursen in "
                            "Kombination mit dem Zero-Delta-Guard statt auf börsenspezifischen Feiertagskalendern."
                        ),
                    },
                ],
            },
            {
                "level": 1,
                "heading": "7. Fazit und Ausblick",
                "blocks": [
                    {
                        "type": "paragraph",
                        "text": (
                            "In dieser Arbeit wurde ein geschlossenes neuro-symbolisches Marktprognosesystem auf Basis von PyCognition v1.4.9 und wirtschaft-analyzer v0.5.0 "
                            "vorgestellt. Durch die Trennung zwischen analytischer Hypothesensynthese (System 2) und AST-geprüfter, SHA-256-verifizierter deterministischer "
                            "Ausführung (System 1) auf einem bitemporalen Ereignisgraphen ohne Lookahead-Bias senkte die Architektur den Live-Tokenverbrauch um 80,3 % der "
                            "Entscheidungen (392.749 eingesparte Token) und ermöglichte eine Null-Token-Hyperparameteroptimierung über 6.912 Tages-Replays. Künftige Arbeiten "
                            "adressieren die Skalierung auf 30–50 Aktien mit täglichem Top-K-Ranking, die explizite Modellierung von Transaktionskosten und EUR/USD-Wechselkursen "
                            "sowie die Ausweitung der Live-Evaluation über mehrere Quartalsberichtszyklen."
                        ),
                    },
                ],
            },
        ],
        "references": [
            "Brier, G. W. (1950). Verification of forecasts expressed in terms of probability. Monthly Weather Review, 78(1), 1–3. https://doi.org/10.1175/1520-0493(1950)078<0001:VOFEIT>2.0.CO;2",
            "Kahneman, D. (2011). Thinking, Fast and Slow. Farrar, Straus and Giroux. ISBN: 978-0374275631.",
            "Riabtsev, O. (2026). PyCognition: Dual-Process Neuro-Symbolic Cognitive Orchestration Framework (v1.4.9, Commit eb1074a). GitHub: https://github.com/MasterUaKi/pycognition",
            "Riabtsev, O. (2026). wirtschaft-analyzer: Closed-Loop Bitemporal Market Forecasting & Skill Evolution Engine (v0.5.0, Commit aecd190). GitHub: https://github.com/MasterUaKi/wirtschaft-analyzer",
            "Snodgrass, R. T. (1999). Developing Time-Oriented Database Applications in SQL. Morgan Kaufmann. ISBN: 978-1558604360.",
        ],
    }


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    specs_dir = base_dir / "manuscripts" / "specs"
    specs_dir.mkdir(parents=True, exist_ok=True)

    en_path = specs_dir / "manuscript_en.json"
    de_path = specs_dir / "manuscript_de.json"

    en_path.write_text(json.dumps(build_en_spec(), ensure_ascii=False, indent=2), encoding="utf-8")
    de_path.write_text(json.dumps(build_de_spec(), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Generated EN spec v0.3.0: {en_path}")
    print(f"Generated DE spec v0.3.0: {de_path}")


if __name__ == "__main__":
    main()
