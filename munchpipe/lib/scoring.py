"""Deterministic anomaly scoring rubric."""

from __future__ import annotations

from dataclasses import dataclass

from .config import ZoneConfig, ScoringConfig
from .quality import DistrictQualityReport
from .pbf import DistrictPBFResult


@dataclass
class AnomalyScore:
    anomaly_id: str | None
    district_name: str
    base_score: int
    penalties: dict[str, int]
    total_penalty: int
    final_score: int
    label: str
    gate_summary: str
    is_candidate: bool

    def to_dict(self) -> dict:
        return {
            "anomaly_id": self.anomaly_id or "",
            "district": self.district_name,
            "base_score": self.base_score,
            "penalties": self.penalties,
            "total_penalty": self.total_penalty,
            "final_score": self.final_score,
            "label": self.label,
            "gate_summary": self.gate_summary,
        }


def score_district(
    district_name: str,
    anomaly_id: str | None,
    quality_report: DistrictQualityReport,
    zone: ZoneConfig,
    is_candidate: bool = True,
) -> AnomalyScore:
    """Compute a deterministic anomaly score for a district."""
    base = zone.scoring.base_score
    penalties = dict(quality_report.penalties)
    total_penalty = sum(penalties.values())
    final_score = max(0, base + total_penalty)
    label = zone.scoring.label_for_score(final_score)

    # Build gate summary
    failed_gates = [g for g in quality_report.gate_results if not g.passed]
    if failed_gates:
        gate_summary = "; ".join(
            f"{g.gate_name}: {g.message}" for g in failed_gates
        )
    else:
        gate_summary = "All gates passed"

    return AnomalyScore(
        anomaly_id=anomaly_id,
        district_name=district_name,
        base_score=base,
        penalties=penalties,
        total_penalty=total_penalty,
        final_score=final_score,
        label=label,
        gate_summary=gate_summary,
        is_candidate=is_candidate,
    )


def rank_scores(scores: list[AnomalyScore]) -> list[AnomalyScore]:
    """Sort scores by final_score descending, candidates first."""
    return sorted(
        scores,
        key=lambda s: (s.is_candidate, s.final_score),
        reverse=True,
    )
