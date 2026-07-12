"""Migration signal assessment: combines cuisine time-series, demographic data,
and cross-validation results to assess whether food POI patterns support
a migration hypothesis for a given district.

Only districts that pass gate 9 (cross-source divergence) are assessed —
unreliable OSM data cannot support migration analysis.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .config import ZoneConfig
from .pbf import DistrictPBFResult
from .timeseries import build_cuisine_timeseries, detect_cuisine_spike, DistrictTimeSeries
from .demographics import (
    DemographicSeries, correlate_food_vs_displacement,
    compute_per_capita_food_pois, PerCapitaResult, CorrelationResult,
)


@dataclass
class MigrationSignal:
    """Migration signal assessment for a single district."""
    district_name: str
    zone_id: str
    reliable: bool  # passes gate 9 (cross-source divergence)
    target_cuisine: str
    target_cuisine_pois: int
    target_cuisine_growth: float  # post-baseline growth rate
    cuisine_spike_z: float  # z-score of spike detection
    has_spike: bool  # statistically significant spike
    displacement_correlation: float  # Pearson r with displacement data
    correlation_interpretation: str
    per_capita: PerCapitaResult | None = None
    signal_strength: str = "none"  # none, weak, moderate, strong
    confidence: float = 0.0  # 0-1
    assessment: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "district_name": self.district_name,
            "zone_id": self.zone_id,
            "reliable": self.reliable,
            "target_cuisine": self.target_cuisine,
            "target_cuisine_pois": self.target_cuisine_pois,
            "target_cuisine_growth": round(self.target_cuisine_growth, 4),
            "cuisine_spike_z": round(self.cuisine_spike_z, 2),
            "has_spike": self.has_spike,
            "displacement_correlation": round(self.displacement_correlation, 4),
            "correlation_interpretation": self.correlation_interpretation,
            "per_capita": self.per_capita.to_dict() if self.per_capita else None,
            "signal_strength": self.signal_strength,
            "confidence": round(self.confidence, 2),
            "assessment": self.assessment,
        }


def _determine_target_cuisine(zone: ZoneConfig) -> str:
    """Determine the primary target cuisine from zone hypothesis keywords."""
    group_to_cuisine = {
        "sudanese_cuisine": "sudanese",
        "gaza_displacement_cuisine": "palestinian",
        "israeli_cuisine": "israeli",
    }
    for group in zone.hypothesis_keywords:
        if group in group_to_cuisine:
            return group_to_cuisine[group]
    # Fall back to first group
    for group in zone.hypothesis_keywords:
        return group_to_cuisine.get(group, group)
    return "unknown"


def assess_migration_signal(
    zone: ZoneConfig,
    district_result: DistrictPBFResult,
    google_poi_count: int | None = None,
    cross_source_divergence_pct: float = 50.0,
    displacement_series: DemographicSeries | None = None,
    population: int | None = None,
) -> MigrationSignal:
    """Assess migration signal for a single district.

    Args:
        zone: Zone configuration.
        district_result: PBF analysis result with cuisine classifications.
        google_poi_count: Google Places POI count (for gate 9 check).
        cross_source_divergence_pct: Gate 9 threshold percentage.
        displacement_series: Demographic time-series for correlation.
        population: District population for per-capita normalization.

    Returns:
        MigrationSignal with assessment.
    """
    target_cuisine = _determine_target_cuisine(zone)
    district_name = district_result.district_name

    # Check reliability (gate 9)
    reliable = True
    if google_poi_count is not None:
        osm_count = district_result.total_food_pois
        if osm_count > 0:
            divergence = abs(google_poi_count - osm_count) / max(osm_count, 1) * 100
            reliable = divergence <= cross_source_divergence_pct
        elif google_poi_count > 0:
            reliable = False

    # Build time-series
    ts = build_cuisine_timeseries(district_result, zone.baseline_event_date)

    # Get target cuisine stats
    cuisine_ts = ts.cuisine_series.get(target_cuisine)
    target_pois = district_result.by_cuisine.get(target_cuisine, 0)
    growth_rate = 0.0
    spike_z = 0.0
    has_spike = False

    if cuisine_ts:
        growth_rate = cuisine_ts.growth_rate(zone.baseline_event_date)
        spike = detect_cuisine_spike(ts, target_cuisine)
        if spike:
            spike_z = spike.z_score
            has_spike = spike.is_spike

    # Correlate with displacement data
    corr_r = 0.0
    corr_interp = "No displacement data available"
    if displacement_series and displacement_series.records:
        corr = correlate_food_vs_displacement(ts, displacement_series, target_cuisine)
        corr_r = corr.correlation
        corr_interp = corr.interpretation

    # Per-capita normalization
    per_capita = None
    if population and population > 0:
        per_capita = compute_per_capita_food_pois(district_result, population, target_cuisine)

    # Determine signal strength
    signal_strength = "none"
    confidence = 0.0

    if not reliable:
        signal_strength = "none"
        confidence = 0.0
        assessment = (
            f"District not reliable (gate 9 fail: OSM vs Google divergence >{cross_source_divergence_pct}%). "
            f"Cannot assess migration signal from unreliable OSM data."
        )
    elif target_pois == 0:
        signal_strength = "none"
        confidence = 0.0
        assessment = f"No {target_cuisine} cuisine POIs found in district."
    else:
        # Score based on multiple factors
        factors = []

        # Factor 1: Cuisine spike (z-score)
        if has_spike and spike_z > 2.0:
            factors.append(("spike", 0.3, f"z={spike_z:.2f}"))
        elif spike_z > 1.0:
            factors.append(("spike", 0.15, f"z={spike_z:.2f}"))

        # Factor 2: Growth rate
        if growth_rate > 0.5:
            factors.append(("growth", 0.2, f"growth={growth_rate:.2f}/mo"))
        elif growth_rate > 0.1:
            factors.append(("growth", 0.1, f"growth={growth_rate:.2f}/mo"))

        # Factor 3: Displacement correlation
        if abs(corr_r) > 0.5:
            factors.append(("correlation", 0.3, f"r={corr_r:.2f}"))
        elif abs(corr_r) > 0.3:
            factors.append(("correlation", 0.15, f"r={corr_r:.2f}"))

        # Factor 4: Target cuisine volume
        if target_pois >= 20:
            factors.append(("volume", 0.2, f"n={target_pois}"))
        elif target_pois >= 5:
            factors.append(("volume", 0.1, f"n={target_pois}"))

        confidence = sum(f[1] for f in factors)

        if confidence >= 0.6:
            signal_strength = "strong"
        elif confidence >= 0.4:
            signal_strength = "moderate"
        elif confidence >= 0.2:
            signal_strength = "weak"
        else:
            signal_strength = "none"

        factor_strs = [f"{f[0]}({f[2]})" for f in factors]
        assessment = (
            f"Signal: {signal_strength} (confidence={confidence:.2f}). "
            f"Factors: {', '.join(factor_strs) if factor_strs else 'none'}. "
            f"Target cuisine: {target_cuisine} ({target_pois} POIs). "
            f"Correlation: {corr_interp}."
        )

    return MigrationSignal(
        district_name=district_name,
        zone_id=zone.zone_id,
        reliable=reliable,
        target_cuisine=target_cuisine,
        target_cuisine_pois=target_pois,
        target_cuisine_growth=growth_rate,
        cuisine_spike_z=spike_z,
        has_spike=has_spike,
        displacement_correlation=corr_r,
        correlation_interpretation=corr_interp,
        per_capita=per_capita,
        signal_strength=signal_strength,
        confidence=confidence,
        assessment=assessment,
    )


def assess_zone_migration_signals(
    zone: ZoneConfig,
    pbf_results: dict[str, DistrictPBFResult],
    cross_validation_results: dict[str, dict[str, Any]] | None = None,
    demographics: dict[str, Any] | None = None,
) -> list[MigrationSignal]:
    """Assess migration signals for all districts in a zone.

    Args:
        zone: Zone configuration.
        pbf_results: PBF analysis results per district.
        cross_validation_results: Cross-validation results with google_poi_count.
        demographics: Demographics dict from load_zone_demographics.

    Returns:
        List of MigrationSignal, sorted by confidence descending.
    """
    cv = cross_validation_results or {}
    demo = demographics or {}
    displacement = demo.get("displacement")
    populations = demo.get("populations", {})

    signals: list[MigrationSignal] = []

    for district in zone.districts:
        result = pbf_results.get(district.name)
        if not result:
            continue

        cv_result = cv.get(district.name)
        google_count = None
        if cv_result and not cv_result.get("error"):
            google_count = cv_result.get("google_poi_count")

        pop = populations.get(district.name)
        population = pop.population if pop else None

        signal = assess_migration_signal(
            zone=zone,
            district_result=result,
            google_poi_count=google_count,
            cross_source_divergence_pct=zone.quality_gates.cross_source_divergence_pct,
            displacement_series=displacement,
            population=population,
        )
        signals.append(signal)

    signals.sort(key=lambda s: s.confidence, reverse=True)
    return signals
