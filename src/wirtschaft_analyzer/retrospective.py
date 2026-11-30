# File: src/wirtschaft_analyzer/retrospective.py
# Version: 0.3.0 | Release Date: 2026-11-30
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Monthly retrospective analyzer computing accuracy, Brier calibration lift, slice breakdowns, and algorithm improvements.
# DE: Monatlicher Retrospektiv-Analyzer zur Auswertung von Trefferquote, Brier-Kalibrierung, Segmenten und Verbesserungen.

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field

from wirtschaft_analyzer.journal import DecisionJournalStore


class SliceMetrics(BaseModel):
    slice_key: str
    total_decisions: int = 0
    verified_decisions: int = 0
    direction_accuracy: Optional[float] = None
    mean_brier_score: Optional[float] = None
    mean_raw_brier_score: Optional[float] = None
    mean_absolute_error: Optional[float] = None
    mean_calibrated_prob: Optional[float] = None


class MonthlyRetrospectiveReport(BaseModel):
    period_start: str
    period_end: str
    generated_at: str
    total_decisions: int = 0
    verified_decisions: int = 0
    pending_decisions: int = 0
    overall_direction_accuracy: Optional[float] = None
    overall_mean_brier_score: Optional[float] = None
    overall_raw_brier_score: Optional[float] = None
    calibration_brier_lift: Optional[float] = None
    overall_mean_absolute_error: Optional[float] = None
    by_ticker: List[SliceMetrics] = Field(default_factory=list)
    by_decision_mode: List[SliceMetrics] = Field(default_factory=list)
    by_direction: List[SliceMetrics] = Field(default_factory=list)
    by_fallback_usage: List[SliceMetrics] = Field(default_factory=list)
    top_root_causes: Dict[str, int] = Field(default_factory=dict)
    algorithm_recommendations: List[str] = Field(default_factory=list)


def _compute_slice_metrics(slice_key: str, rows: List[Dict[str, Any]]) -> SliceMetrics:
    verified = [r for r in rows if r.get("direction_correct") is not None]
    if not verified:
        return SliceMetrics(slice_key=slice_key, total_decisions=len(rows), verified_decisions=0)

    acc = sum(1 for r in verified if int(r["direction_correct"]) == 1) / len(verified)
    briers = [float(r["brier_score"]) for r in verified if r.get("brier_score") is not None]
    raw_briers: List[float] = []
    cal_probs: List[float] = []
    for r in verified:
        raw_p = float(r.get("raw_probability") or 0.5)
        cal_p = float(r.get("calibrated_probability") or raw_p)
        y = 1.0 if int(r["direction_correct"]) == 1 else 0.0
        raw_briers.append((raw_p - y) ** 2)
        cal_probs.append(cal_p)

    abs_errs = [float(r["absolute_error"]) for r in verified if r.get("absolute_error") is not None]
    return SliceMetrics(
        slice_key=slice_key,
        total_decisions=len(rows),
        verified_decisions=len(verified),
        direction_accuracy=round(acc, 4),
        mean_brier_score=round(sum(briers) / len(briers), 4) if briers else None,
        mean_raw_brier_score=round(sum(raw_briers) / len(raw_briers), 4) if raw_briers else None,
        mean_absolute_error=round(sum(abs_errs) / len(abs_errs), 4) if abs_errs else None,
        mean_calibrated_prob=round(sum(cal_probs) / len(cal_probs), 4) if cal_probs else None,
    )


class MonthlyRetrospectiveAnalyzer:
    """
    EN: Builds monthly strategy retrospectives from DecisionJournalStore and exports JSON + Markdown reports.
    DE: Erstellt monatliche Strategie-Retrospektiven aus DecisionJournalStore und exportiert JSON- sowie Markdown-Berichte.
    """

    def __init__(self, journal: DecisionJournalStore, reports_dir: Path | str) -> None:
        self.journal = journal
        self.reports_dir = Path(reports_dir)
        self.reports_dir.mkdir(parents=True, exist_ok=True)

    def _build_recommendations(
        self,
        report: MonthlyRetrospectiveReport,
        verified_rows: List[Dict[str, Any]],
    ) -> List[str]:
        recs: List[str] = []
        if report.verified_decisions == 0:
            recs.append(
                "EN: Accumulate verified forecast outcomes first before tuning thresholds or calibration weights. "
                "DE: Zuerst verifizierte Prognoseergebnisse sammeln, bevor Schwellenwerte oder Kalibrierung angepasst werden."
            )
            return recs

        if report.overall_direction_accuracy is not None and report.overall_direction_accuracy < 0.52:
            recs.append(
                "EN: Overall direction accuracy is below 52%; raise minimum sentiment/semantic confidence threshold "
                "and emit FLAT when signal strength is weak. "
                "DE: Gesamte Richtungstrefferquote liegt unter 52 %; Konfidenzschwelle anheben und bei schwachem Signal FLAT ausgeben."
            )
        elif report.overall_direction_accuracy is not None and report.overall_direction_accuracy >= 0.60:
            recs.append(
                "EN: Direction accuracy is solid (>=60%); keep core signal pipeline and focus on reducing magnitude error. "
                "DE: Richtungstrefferquote ist stabil (>=60 %); Kernpipeline beibehalten und Betragsfehler reduzieren."
            )

        if report.calibration_brier_lift is not None and report.calibration_brier_lift < -0.005:
            recs.append(
                "EN: ProbabilityCalibrator improved Brier score over raw probabilities; retain calibration in closed loop. "
                "DE: ProbabilityCalibrator hat den Brier-Score gegenüber Rohwahrscheinlichkeiten verbessert; Kalibrierung beibehalten."
            )
        elif report.calibration_brier_lift is not None and report.calibration_brier_lift > 0.01:
            recs.append(
                "EN: Calibrated Brier score is worse than raw probabilities; reduce learning_rate or increase min_samples. "
                "DE: Kalibrierter Brier-Score ist schlechter als Rohwerte; learning_rate senken oder min_samples erhöhen."
            )

        up_slice = next((s for s in report.by_direction if s.slice_key == "UP"), None)
        down_slice = next((s for s in report.by_direction if s.slice_key == "DOWN"), None)
        if (
            up_slice
            and down_slice
            and up_slice.direction_accuracy is not None
            and down_slice.direction_accuracy is not None
            and (down_slice.direction_accuracy - up_slice.direction_accuracy) > 0.10
        ):
            recs.append(
                "EN: DOWN predictions outperform UP predictions by >10 percentage points; apply stricter bullish confirmation "
                "or higher shrinkage on UP hypotheses. "
                "DE: DOWN-Prognosen übertreffen UP-Prognosen um >10 Prozentpunkte; strengere Bestätigung für UP-Signale verlangen."
            )

        low_news_verified = [
            r for r in verified_rows if int(r.get("matched_headlines_count") or 0) < 5
        ]
        if len(low_news_verified) >= 5:
            low_acc = sum(1 for r in low_news_verified if int(r["direction_correct"]) == 1) / len(low_news_verified)
            if low_acc < 0.50:
                recs.append(
                    "EN: Low-news forecasts (<5 matched headlines) have <50% accuracy; require higher headline evidence "
                    "before triggering non-FLAT calls. "
                    "DE: Prognosen mit wenigen Treffern (<5 Schlagzeilen) haben <50 % Trefferquote; mehr Evidenz vor UP/DOWN fordern."
                )

        if report.top_root_causes.get("DIRECTION_MISMATCH", 0) > max(2, report.verified_decisions // 3):
            recs.append(
                "EN: DIRECTION_MISMATCH dominates errors; review sentiment-to-direction polarity and horizon alignment. "
                "DE: DIRECTION_MISMATCH dominiert Fehler; Polaritätsabbildung und Prognosehorizont prüfen."
            )

        if not recs:
            recs.append(
                "EN: Strategy metrics are balanced; continue logging monthly cohorts and inspect worst-performing tickers. "
                "DE: Strategiemetriken sind ausgewogen; monatliche Kohorten weiter protokollieren und schwächste Ticker prüfen."
            )
        return recs

    def analyze_period(
        self,
        *,
        days: int = 30,
        end_time: Optional[datetime] = None,
        write_files: bool = True,
    ) -> MonthlyRetrospectiveReport:
        """
        EN: Computes a retrospective report across the trailing `days` window and optionally saves JSON and MD files.
        DE: Berechnet einen Retrospektivbericht über das letzte `days`-Fenster und speichert optional JSON- und MD-Dateien.
        """
        end_dt = end_time or datetime.now(timezone.utc)
        if end_dt.tzinfo is None:
            end_dt = end_dt.replace(tzinfo=timezone.utc)
        start_dt = end_dt - timedelta(days=max(1, int(days)))

        rows = self.journal.list_decisions_with_outcomes(start_dt=start_dt, end_dt=end_dt)
        verified = [r for r in rows if r.get("direction_correct") is not None]
        pending = [r for r in rows if r.get("direction_correct") is None]

        overall = _compute_slice_metrics("overall", rows)
        brier_lift: Optional[float] = None
        if overall.mean_brier_score is not None and overall.mean_raw_brier_score is not None:
            brier_lift = round(overall.mean_brier_score - overall.mean_raw_brier_score, 4)

        ticker_groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        mode_groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        dir_groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        fb_groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        cause_counts: Dict[str, int] = defaultdict(int)

        for r in rows:
            ticker_groups[str(r.get("ticker") or "UNKNOWN")].append(r)
            mode_groups[str(r.get("decision_mode") or "unknown")].append(r)
            dir_groups[str(r.get("predicted_direction") or "FLAT")].append(r)
            used_fb = bool(r.get("used_fallback_quote")) or bool(r.get("used_fallback_news"))
            fb_groups["fallback_assisted" if used_fb else "primary_feeds_only"].append(r)
            if r.get("direction_correct") is not None and int(r["direction_correct"]) == 0:
                cause = str(r.get("root_cause") or "UNCLASSIFIED")
                cause_counts[cause] += 1

        report = MonthlyRetrospectiveReport(
            period_start=start_dt.isoformat(),
            period_end=end_dt.isoformat(),
            generated_at=datetime.now(timezone.utc).isoformat(),
            total_decisions=len(rows),
            verified_decisions=len(verified),
            pending_decisions=len(pending),
            overall_direction_accuracy=overall.direction_accuracy,
            overall_mean_brier_score=overall.mean_brier_score,
            overall_raw_brier_score=overall.mean_raw_brier_score,
            calibration_brier_lift=brier_lift,
            overall_mean_absolute_error=overall.mean_absolute_error,
            by_ticker=[_compute_slice_metrics(k, v) for k, v in sorted(ticker_groups.items())],
            by_decision_mode=[_compute_slice_metrics(k, v) for k, v in sorted(mode_groups.items())],
            by_direction=[_compute_slice_metrics(k, v) for k, v in sorted(dir_groups.items())],
            by_fallback_usage=[_compute_slice_metrics(k, v) for k, v in sorted(fb_groups.items())],
            top_root_causes=dict(sorted(cause_counts.items(), key=lambda kv: kv[1], reverse=True)),
        )
        report.algorithm_recommendations = self._build_recommendations(report, verified)

        if write_files:
            tag = end_dt.strftime("%Y_%m_%d")
            json_path = self.reports_dir / f"retro_{tag}_{days}d.json"
            md_path = self.reports_dir / f"retro_{tag}_{days}d.md"
            json_path.write_text(json.dumps(report.model_dump(), indent=2, ensure_ascii=False), encoding="utf-8")
            md_path.write_text(self.render_markdown(report), encoding="utf-8")

        return report

    @staticmethod
    def render_markdown(report: MonthlyRetrospectiveReport) -> str:
        """
        EN: Renders a human-readable Markdown summary of a MonthlyRetrospectiveReport.
        DE: Erzeugt eine lesbare Markdown-Zusammenfassung eines MonthlyRetrospectiveReport.
        """
        lines = [
            f"# Monthly Strategy Retrospective ({report.period_start[:10]} .. {report.period_end[:10]})",
            "",
            "## Summary KPIs",
            f"- Total decisions: {report.total_decisions} (Verified: {report.verified_decisions}, Pending: {report.pending_decisions})",
            f"- Direction accuracy: {report.overall_direction_accuracy}",
            f"- Mean Brier score (calibrated): {report.overall_mean_brier_score} | Raw Brier: {report.overall_raw_brier_score} | Lift: {report.calibration_brier_lift}",
            f"- Mean absolute price error (MAE): {report.overall_mean_absolute_error}",
            "",
            "## By Decision Mode",
        ]
        for s in report.by_decision_mode:
            lines.append(
                f"- **{s.slice_key}**: n={s.verified_decisions}/{s.total_decisions}, "
                f"acc={s.direction_accuracy}, brier={s.mean_brier_score}, mae={s.mean_absolute_error}"
            )
        lines.extend(["", "## By Ticker"])
        for s in report.by_ticker:
            lines.append(
                f"- **{s.slice_key}**: n={s.verified_decisions}/{s.total_decisions}, "
                f"acc={s.direction_accuracy}, brier={s.mean_brier_score}, mae={s.mean_absolute_error}"
            )
        lines.extend(["", "## Algorithm Improvement Recommendations"])
        for rec in report.algorithm_recommendations:
            lines.append(f"- {rec}")
        lines.append("")
        return "\n".join(lines)
