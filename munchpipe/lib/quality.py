"""Quality gates: automated checks derived from Phase 3-8 lessons."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .config import District, ZoneConfig, ScoringConfig, QualityGates
from .pbf import DistrictPBFResult
from .timeseries import build_cuisine_timeseries, detect_cuisine_spike


@dataclass
class GateResult:
    gate_name: str
    passed: bool
    severity: str  # "info", "warning", "critical"
    message: str
    penalty_key: str | None = None  # maps to scoring penalty


@dataclass
class DistrictQualityReport:
    district_name: str
    gate_results: list[GateResult] = field(default_factory=list)
    penalties: dict[str, int] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    @property
    def total_penalty(self) -> int:
        return sum(self.penalties.values())

    @property
    def has_critical(self) -> bool:
        return any(g.severity == "critical" for g in self.gate_results)

    @property
    def passed_all(self) -> bool:
        return all(g.passed for g in self.gate_results)


def check_bbox_sanity(district: District, gates: QualityGates) -> GateResult:
    """Gate 1: Reject oversized bboxes (catches Shubra 1098 km² artifact)."""
    area = district.area_km2
    if area > gates.max_bbox_km2:
        return GateResult(
            gate_name="bbox_sanity",
            passed=False,
            severity="critical",
            message=f"Bbox area {area:.0f} km² exceeds max {gates.max_bbox_km2} km² — likely captures multiple districts",
            penalty_key="low_coverage",
        )
    return GateResult(
        gate_name="bbox_sanity",
        passed=True,
        severity="info",
        message=f"Bbox area {area:.0f} km² within limits",
    )


def check_coverage_floor(result: DistrictPBFResult, gates: QualityGates) -> GateResult:
    """Gate 2: Flag districts with too few total nodes (catches Giza/Faisal 11-node case)."""
    if result.total_nodes < gates.min_total_nodes:
        return GateResult(
            gate_name="coverage_floor",
            passed=False,
            severity="critical",
            message=f"Only {result.total_nodes} total nodes — district is essentially unmapped, analysis untestable",
            penalty_key="low_coverage",
        )
    return GateResult(
        gate_name="coverage_floor",
        passed=True,
        severity="info",
        message=f"{result.total_nodes} total nodes — sufficient coverage",
    )


def check_campaign_dominance(
    result: DistrictPBFResult,
    enrichment: dict[str, Any],
    gates: QualityGates,
) -> list[GateResult]:
    """Gate 3: Detect mapping campaigns where one contributor dominates a year."""
    gate_results = []
    campaign_by_year = enrichment.get("campaign_by_year", {})
    for year, info in campaign_by_year.items():
        if info.get("is_campaign", False):
            gate_results.append(GateResult(
                gate_name=f"campaign_dominance_{year}",
                passed=False,
                severity="warning",
                message=f"Year {year}: {info['top_user']} contributed {info['top_pct']}% of POIs — mapping campaign detected",
                penalty_key="campaign_dominance",
            ))
        else:
            gate_results.append(GateResult(
                gate_name=f"campaign_dominance_{year}",
                passed=True,
                severity="info",
                message=f"Year {year}: top contributor {info.get('top_user', 'unknown')} at {info.get('top_pct', 0)}% — no campaign",
            ))
    return gate_results


def check_keyword_mismatch(
    result: DistrictPBFResult,
    hypothesis_keywords: dict[str, list[str]],
    baseline_year: str = "2023",
) -> GateResult:
    """Gate 4: Check if post-baseline POI names contain hypothesis keywords.
    Catches the Phase 8 finding where 2024 spike was modern cafes, not Sudanese food.
    """
    if not hypothesis_keywords:
        return GateResult(
            gate_name="keyword_mismatch",
            passed=True,
            severity="info",
            message="No hypothesis keywords configured",
        )

    post_baseline_pois = [p for p in result.food_pois if p.year >= baseline_year]
    if not post_baseline_pois:
        return GateResult(
            gate_name="keyword_mismatch",
            passed=True,
            severity="info",
            message="No post-baseline POIs to check",
        )

    all_keywords = []
    for kw_list in hypothesis_keywords.values():
        all_keywords.extend(kw_list)

    matches = []
    for poi in post_baseline_pois:
        name_lower = poi.name.lower()
        for kw in all_keywords:
            if kw in name_lower:
                matches.append({"name": poi.name, "keyword": kw, "year": poi.year})
                break

    if len(matches) == 0:
        return GateResult(
            gate_name="keyword_mismatch",
            passed=False,
            severity="warning",
            message=f"0 hypothesis keyword matches in {len(post_baseline_pois)} post-baseline POI names — causal link to hypothesis is weak",
            penalty_key="keyword_mismatch",
        )

    return GateResult(
        gate_name="keyword_mismatch",
        passed=True,
        severity="info",
        message=f"{len(matches)} hypothesis keyword matches found in post-baseline POI names",
    )


def check_control_differential(
    candidate: DistrictPBFResult,
    control_results: dict[str, DistrictPBFResult],
    gates: QualityGates,
    baseline_year: str = "2023",
) -> GateResult:
    """Gate 5: Check if candidate's post-baseline spike exceeds controls by threshold ratio."""
    candidate_spike = sum(
        c for y, c in candidate.by_year.items()
        if y == "2024"  # Focus on the spike year
    )
    if candidate_spike == 0:
        return GateResult(
            gate_name="control_differential",
            passed=True,
            severity="info",
            message="No 2024 spike to evaluate",
        )

    control_spikes = {}
    for name, result in control_results.items():
        spike = sum(c for y, c in result.by_year.items() if y == "2024")
        control_spikes[name] = spike

    max_control = max(control_spikes.values()) if control_spikes else 0
    if max_control == 0:
        ratio = float("inf")
    else:
        ratio = candidate_spike / max_control

    if ratio < gates.control_ratio_threshold:
        return GateResult(
            gate_name="control_differential",
            passed=False,
            severity="warning",
            message=f"2024 spike {candidate_spike} is only {ratio:.1f}x max control ({max_control}) — below threshold {gates.control_ratio_threshold}x",
            penalty_key="no_control_differential",
        )

    return GateResult(
        gate_name="control_differential",
        passed=True,
        severity="info",
        message=f"2024 spike {candidate_spike} is {ratio:.1f}x max control ({max_control})",
    )


def check_mapper_types(enrichment: dict[str, Any]) -> GateResult:
    """Gate 6: Check if all mappers are remote (no local ground-truth)."""
    profiles = enrichment.get("mapper_profiles", {})
    if not profiles:
        return GateResult(
            gate_name="mapper_types",
            passed=True,
            severity="info",
            message="No mapper profiles to evaluate",
        )

    classifications = [p.get("classification", "unknown") for p in profiles.values()]
    has_local = any(c == "local" for c in classifications)
    all_remote = all(c in ("remote", "campaign") for c in classifications)

    if all_remote and not has_local:
        return GateResult(
            gate_name="mapper_types",
            passed=False,
            severity="warning",
            message=f"All {len(profiles)} mappers classified as remote/campaign — no local ground-truth",
            penalty_key="remote_mapper_only",
        )

    return GateResult(
        gate_name="mapper_types",
        passed=True,
        severity="info",
        message=f"Mapper mix: {', '.join(set(classifications))}",
    )


def check_overpass_freshness(
    pbf_result: DistrictPBFResult,
    overpass_poi_count: int | None = None,
    gates: QualityGates | None = None,
) -> GateResult:
    """Gate 7: Check if PBF data is fresh by comparing PBF POI count vs Overpass live count.
    
    If Overpass returns significantly more POIs, the PBF may be stale.
    Uses pbf_overpass_divergence_pct from quality gates config (default 15%).
    """
    if overpass_poi_count is None:
        return GateResult(
            gate_name="overpass_freshness",
            passed=True,
            severity="info",
            message="Overpass freshness check skipped (no live count provided)",
        )

    pbf_count = pbf_result.total_food_pois
    if pbf_count == 0 and overpass_poi_count == 0:
        return GateResult(
            gate_name="overpass_freshness",
            passed=True,
            severity="info",
            message="Both PBF and Overpass report 0 food POIs",
        )

    if pbf_count == 0 and overpass_poi_count > 0:
        return GateResult(
            gate_name="overpass_freshness",
            passed=False,
            severity="warning",
            message=f"PBF has 0 food POIs but Overpass has {overpass_poi_count} — PBF may be stale or bbox mismatch",
        )

    divergence_pct = abs(overpass_poi_count - pbf_count) / max(pbf_count, 1) * 100
    threshold = gates.pbf_overpass_divergence_pct if gates else 15

    if divergence_pct > threshold:
        direction = "stale" if overpass_poi_count > pbf_count else "ahead"
        return GateResult(
            gate_name="overpass_freshness",
            passed=False,
            severity="warning",
            message=f"PBF ({pbf_count}) vs Overpass ({overpass_poi_count}) divergence {divergence_pct:.1f}% exceeds {threshold}% — PBF may be {direction}",
        )

    return GateResult(
        gate_name="overpass_freshness",
        passed=True,
        severity="info",
        message=f"PBF ({pbf_count}) vs Overpass ({overpass_poi_count}) divergence {divergence_pct:.1f}% within {threshold}% threshold",
    )


def check_pbf_overpass_divergence(
    pbf_result: DistrictPBFResult,
    overpass_poi_count: int | None = None,
    gates: QualityGates | None = None,
) -> GateResult:
    """Gate 8: Cross-validate PBF food POI count against Overpass live count.
    
    Catches cases where PBF extraction misses tags or Overpass has newer data.
    Distinct from freshness: this checks data integrity, not just staleness.
    """
    if overpass_poi_count is None:
        return GateResult(
            gate_name="pbf_overpass_divergence",
            passed=True,
            severity="info",
            message="Cross-validation skipped (no Overpass count provided)",
        )

    pbf_count = pbf_result.total_food_pois
    if pbf_count == 0:
        return GateResult(
            gate_name="pbf_overpass_divergence",
            passed=True,
            severity="info",
            message="PBF has 0 food POIs — nothing to cross-validate",
        )

    divergence_pct = abs(overpass_poi_count - pbf_count) / max(pbf_count, 1) * 100
    threshold = gates.pbf_overpass_divergence_pct if gates else 15

    if divergence_pct > threshold:
        return GateResult(
            gate_name="pbf_overpass_divergence",
            passed=False,
            severity="warning",
            message=f"PBF/Overpass count divergence {divergence_pct:.1f}% (PBF={pbf_count}, Overpass={overpass_poi_count}) exceeds {threshold}% — possible tag matching or extraction issue",
        )

    return GateResult(
        gate_name="pbf_overpass_divergence",
        passed=True,
        severity="info",
        message=f"PBF/Overpass count divergence {divergence_pct:.1f}% within {threshold}% threshold",
    )


def check_cross_source_divergence(
    pbf_result: DistrictPBFResult,
    google_poi_count: int | None = None,
    gates: QualityGates | None = None,
) -> GateResult:
    """Gate 9: Cross-validate OSM food POI count against Google Places count.

    Large divergence indicates either OSM over-mapping (campaigns inflating counts)
    or OSM under-mapping (sparse coverage). Either way, single-source analysis is
    unreliable for that district.
    """
    if google_poi_count is None:
        return GateResult(
            gate_name="cross_source_divergence",
            passed=True,
            severity="info",
            message="Cross-source check skipped (no Google Places count provided)",
        )

    osm_count = pbf_result.total_food_pois
    if osm_count == 0 and google_poi_count == 0:
        return GateResult(
            gate_name="cross_source_divergence",
            passed=True,
            severity="info",
            message="Both OSM and Google report 0 food POIs",
        )

    if osm_count == 0 and google_poi_count > 0:
        return GateResult(
            gate_name="cross_source_divergence",
            passed=False,
            severity="critical",
            message=f"OSM has 0 food POIs but Google has {google_poi_count} — OSM coverage critically sparse",
            penalty_key="low_coverage",
        )

    divergence_pct = abs(google_poi_count - osm_count) / max(osm_count, 1) * 100
    threshold = gates.cross_source_divergence_pct if gates else 50

    if divergence_pct > threshold:
        direction = "over-mapped" if osm_count > google_poi_count else "under-mapped"
        return GateResult(
            gate_name="cross_source_divergence",
            passed=False,
            severity="warning",
            message=f"OSM ({osm_count}) vs Google ({google_poi_count}) divergence {divergence_pct:.1f}% exceeds {threshold}% — OSM may be {direction}",
            penalty_key="cross_source_divergence",
        )

    return GateResult(
        gate_name="cross_source_divergence",
        passed=True,
        severity="info",
        message=f"OSM ({osm_count}) vs Google ({google_poi_count}) divergence {divergence_pct:.1f}% within {threshold}% threshold",
    )


def check_cuisine_signal_strength(
    result: DistrictPBFResult,
    zone: ZoneConfig,
    gates: QualityGates | None = None,
) -> GateResult:
    """Gate 10: Check if target-cuisine POIs show statistically significant post-baseline growth.

    Uses z-score spike detection on the target cuisine (derived from hypothesis keywords).
    A strong signal means the target cuisine is growing significantly faster post-baseline
    than pre-baseline, supporting the migration hypothesis.
    """
    # Determine target cuisine from hypothesis keywords
    hypothesis_groups = zone.hypothesis_keywords if hasattr(zone, "hypothesis_keywords") else {}
    if not hypothesis_groups:
        return GateResult(
            gate_name="cuisine_signal_strength",
            passed=True,
            severity="info",
            message="No hypothesis keywords configured — cuisine signal check skipped",
        )

    # Map hypothesis group names to cuisine taxonomy names
    group_to_cuisine = {
        "sudanese_cuisine": "sudanese",
        "gaza_displacement_cuisine": "palestinian",
        "israeli_cuisine": "israeli",
    }

    target_cuisines = []
    for group in hypothesis_groups:
        cuisine = group_to_cuisine.get(group, group)
        target_cuisines.append(cuisine)

    if not target_cuisines:
        return GateResult(
            gate_name="cuisine_signal_strength",
            passed=True,
            severity="info",
            message="No target cuisine identified from hypothesis keywords",
        )

    # Build time-series and check for spikes
    ts = build_cuisine_timeseries(result, zone.baseline_event_date)
    z_threshold = gates.cuisine_signal_z_threshold if gates else 2.0
    min_pois = gates.min_target_cuisine_pois if gates else 5

    best_spike = None
    for target in target_cuisines:
        spike = detect_cuisine_spike(ts, target)
        if spike and spike.post_baseline_count >= min_pois:
            if best_spike is None or spike.z_score > best_spike.z_score:
                best_spike = spike

    if best_spike is None:
        # Check if any target cuisine POIs exist at all
        target_counts = []
        for target in target_cuisines:
            count = result.by_cuisine.get(target, 0)
            target_counts.append(f"{target}={count}")
        return GateResult(
            gate_name="cuisine_signal_strength",
            passed=False,
            severity="warning",
            message=f"No target cuisine spike detected ({', '.join(target_counts)} — need ≥{min_pois} post-baseline POIs with z>{z_threshold})",
            penalty_key="cuisine_signal_strength",
        )

    if best_spike.is_spike and best_spike.z_score >= z_threshold:
        return GateResult(
            gate_name="cuisine_signal_strength",
            passed=True,
            severity="info",
            message=f"{best_spike.cuisine} signal: z={best_spike.z_score:.2f}, {best_spike.post_baseline_count} post-baseline POIs — supports hypothesis",
        )

    return GateResult(
        gate_name="cuisine_signal_strength",
        passed=False,
        severity="warning",
        message=f"{best_spike.cuisine} signal weak: z={best_spike.z_score:.2f} (need z≥{z_threshold}), {best_spike.post_baseline_count} post-baseline POIs",
        penalty_key="cuisine_signal_strength",
    )


def check_demographic_correlation(
    result: DistrictPBFResult,
    zone: ZoneConfig,
    displacement_series: object | None = None,
    gates: QualityGates | None = None,
) -> GateResult:
    """Gate 11: Check if food POI growth correlates with displacement data.

    A strong positive correlation (r > 0.5) between target-cuisine POI growth
    and refugee/displacement numbers supports the migration hypothesis.
    """
    if displacement_series is None or not getattr(displacement_series, 'records', None):
        return GateResult(
            gate_name="demographic_correlation",
            passed=True,
            severity="info",
            message="No displacement data available — correlation check skipped",
        )

    # Determine target cuisine
    group_to_cuisine = {
        "sudanese_cuisine": "sudanese",
        "gaza_displacement_cuisine": "palestinian",
        "israeli_cuisine": "israeli",
    }
    target_cuisine = "unknown"
    for group in zone.hypothesis_keywords:
        target_cuisine = group_to_cuisine.get(group, group)
        break

    if target_cuisine == "unknown":
        return GateResult(
            gate_name="demographic_correlation",
            passed=True,
            severity="info",
            message="No target cuisine identified — correlation check skipped",
        )

    from .timeseries import build_cuisine_timeseries
    from .demographics import correlate_food_vs_displacement

    ts = build_cuisine_timeseries(result, zone.baseline_event_date)
    corr = correlate_food_vs_displacement(ts, displacement_series, target_cuisine)

    if corr.n_observations < 3:
        return GateResult(
            gate_name="demographic_correlation",
            passed=True,
            severity="info",
            message=f"Insufficient overlapping data ({corr.n_observations} points) — correlation check skipped",
        )

    if corr.correlation > 0.5:
        return GateResult(
            gate_name="demographic_correlation",
            passed=True,
            severity="info",
            message=f"{target_cuisine} vs displacement: r={corr.correlation:.2f} — supports hypothesis",
        )

    if corr.correlation < -0.3:
        return GateResult(
            gate_name="demographic_correlation",
            passed=False,
            severity="warning",
            message=f"{target_cuisine} vs displacement: r={corr.correlation:.2f} — negative correlation, hypothesis not supported",
            penalty_key="demographic_correlation",
        )

    return GateResult(
        gate_name="demographic_correlation",
        passed=False,
        severity="warning",
        message=f"{target_cuisine} vs displacement: r={corr.correlation:.2f} — weak correlation (need r>0.5)",
        penalty_key="demographic_correlation",
    )


def run_quality_gates(
    district: District,
    result: DistrictPBFResult,
    enrichment: dict[str, Any],
    zone: ZoneConfig,
    control_results: dict[str, DistrictPBFResult] | None = None,
    overpass_poi_count: int | None = None,
    google_poi_count: int | None = None,
    displacement_series: object | None = None,
) -> DistrictQualityReport:
    """Run all quality gates for a district and return a report."""
    gates = zone.quality_gates
    report = DistrictQualityReport(district_name=district.name)
    baseline_year = zone.baseline_event_date[:4]

    # Gate 1: Bbox sanity
    g = check_bbox_sanity(district, gates)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 2: Coverage floor
    g = check_coverage_floor(result, gates)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 3: Campaign dominance
    campaign_gates = check_campaign_dominance(result, enrichment, gates)
    for g in campaign_gates:
        report.gate_results.append(g)
        if not g.passed and g.penalty_key:
            # Only apply campaign penalty once per district
            if g.penalty_key not in report.penalties:
                report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 4: Keyword mismatch
    g = check_keyword_mismatch(result, zone.hypothesis_keywords, baseline_year)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 5: Control differential (only for candidates)
    if district.role == "candidate" and control_results:
        g = check_control_differential(result, control_results, gates, baseline_year)
        report.gate_results.append(g)
        if not g.passed and g.penalty_key:
            report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 6: Mapper types
    g = check_mapper_types(enrichment)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 7: Overpass freshness
    g = check_overpass_freshness(result, overpass_poi_count, gates)
    report.gate_results.append(g)

    # Gate 8: PBF vs Overpass divergence
    g = check_pbf_overpass_divergence(result, overpass_poi_count, gates)
    report.gate_results.append(g)

    # Gate 9: Cross-source divergence (Google Places vs OSM)
    g = check_cross_source_divergence(result, google_poi_count, gates)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 10: Cuisine signal strength
    g = check_cuisine_signal_strength(result, zone, gates)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Gate 11: Demographic correlation (only if displacement data provided)
    g = check_demographic_correlation(result, zone, displacement_series, gates)
    report.gate_results.append(g)
    if not g.passed and g.penalty_key:
        report.penalties[g.penalty_key] = zone.scoring.penalty(g.penalty_key)

    # Single-source penalty (always applies — we only have OSM)
    report.penalties["single_source"] = zone.scoring.penalty("single_source")

    return report
