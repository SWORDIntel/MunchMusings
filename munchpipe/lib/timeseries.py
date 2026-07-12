"""Time-series analysis of food POI appearances by cuisine type.

Builds monthly time-series from changeset timestamps in the current PBF,
detects post-baseline cuisine spikes, and compares cuisine mix before vs after
the baseline event.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from .pbf import DistrictPBFResult, FoodPOI
from .cuisine import CuisineClassifier


@dataclass
class CuisineTimeSeries:
    """Monthly time-series for a single cuisine in a district."""
    cuisine: str
    monthly_counts: dict[str, int] = field(default_factory=dict)  # "YYYY-MM" -> count

    @property
    def total(self) -> int:
        return sum(self.monthly_counts.values())

    @property
    def pre_baseline_count(self) -> int:
        """Count of POIs before the baseline date (computed by caller)."""
        return sum(c for m, c in self.monthly_counts.items() if m < self._baseline_month)

    @property
    def post_baseline_count(self) -> int:
        """Count of POIs at or after the baseline date."""
        return sum(c for m, c in self.monthly_counts.items() if m >= self._baseline_month)

    _baseline_month: str = ""

    def set_baseline(self, baseline_date: str) -> None:
        """Set the baseline date (YYYY-MM-DD or YYYY-MM format)."""
        self._baseline_month = baseline_date[:7]

    def growth_rate(self, baseline_date: str) -> float:
        """Compute post-baseline monthly growth rate.

        Returns average POIs per month post-baseline minus pre-baseline average.
        """
        self.set_baseline(baseline_date)
        pre_months = set()
        post_months = set()
        pre_count = 0
        post_count = 0
        for month, count in self.monthly_counts.items():
            if month < baseline_date[:7]:
                pre_count += count
                pre_months.add(month)
            else:
                post_count += count
                post_months.add(month)

        pre_avg = pre_count / len(pre_months) if pre_months else 0.0
        post_avg = post_count / len(post_months) if post_months else 0.0
        return post_avg - pre_avg


@dataclass
class SpikeResult:
    """Result of spike detection for a cuisine."""
    cuisine: str
    pre_baseline_mean: float
    pre_baseline_std: float
    post_baseline_count: int
    post_baseline_months: int
    z_score: float
    is_spike: bool
    message: str


@dataclass
class CuisineMixComparison:
    """Comparison of cuisine distribution before vs after baseline."""
    pre_baseline: dict[str, float] = field(default_factory=dict)  # cuisine -> share
    post_baseline: dict[str, float] = field(default_factory=dict)
    shifts: dict[str, float] = field(default_factory=dict)  # cuisine -> change in share

    @property
    def largest_shifts(self) -> list[tuple[str, float]]:
        """Cuisines sorted by absolute share change, descending."""
        return sorted(self.shifts.items(), key=lambda x: abs(x[1]), reverse=True)


@dataclass
class DistrictTimeSeries:
    """Complete time-series analysis for a district."""
    district_name: str
    baseline_date: str
    cuisine_series: dict[str, CuisineTimeSeries] = field(default_factory=dict)
    total_series: CuisineTimeSeries = field(default_factory=dict)
    spikes: list[SpikeResult] = field(default_factory=list)
    mix_comparison: CuisineMixComparison | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "district_name": self.district_name,
            "baseline_date": self.baseline_date,
            "cuisine_series": {
                c: {"monthly_counts": ts.monthly_counts, "total": ts.total}
                for c, ts in self.cuisine_series.items()
            },
            "total_series": {
                "monthly_counts": self.total_series.monthly_counts,
                "total": self.total_series.total,
            },
            "spikes": [
                {
                    "cuisine": s.cuisine,
                    "pre_baseline_mean": round(s.pre_baseline_mean, 2),
                    "pre_baseline_std": round(s.pre_baseline_std, 2),
                    "post_baseline_count": s.post_baseline_count,
                    "post_baseline_months": s.post_baseline_months,
                    "z_score": round(s.z_score, 2),
                    "is_spike": s.is_spike,
                    "message": s.message,
                }
                for s in self.spikes
            ],
            "mix_comparison": {
                "pre_baseline": self.mix_comparison.pre_baseline,
                "post_baseline": self.mix_comparison.post_baseline,
                "shifts": self.mix_comparison.shifts,
                "largest_shifts": [
                    {"cuisine": c, "shift": round(v, 4)}
                    for c, v in self.mix_comparison.largest_shifts
                ],
            } if self.mix_comparison else None,
        }


def _month_key(timestamp: str) -> str:
    """Extract YYYY-MM from an ISO timestamp."""
    return timestamp[:7]


def build_cuisine_timeseries(
    district_result: DistrictPBFResult,
    baseline_date: str,
    classifier: CuisineClassifier | None = None,
) -> DistrictTimeSeries:
    """Build monthly time-series of cuisine-specific POI appearances.

    Args:
        district_result: PBF analysis result with food_pois.
        baseline_date: Baseline event date (YYYY-MM-DD).
        classifier: Optional pre-configured classifier. If None, creates default.

    Returns:
        DistrictTimeSeries with per-cuisine and total monthly counts.
    """
    if classifier is None:
        classifier = CuisineClassifier()

    pois = district_result.food_pois
    baseline_month = baseline_date[:7]

    # Build monthly counts per cuisine
    cuisine_monthly: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    total_monthly: dict[str, int] = defaultdict(int)

    for poi in pois:
        month = _month_key(poi.timestamp)
        cuisine = poi.cuisine_classification
        if not cuisine:
            result = classifier.classify_poi(poi)
            cuisine = result.cuisine
        cuisine_monthly[cuisine][month] += 1
        total_monthly[month] += 1

    # Build CuisineTimeSeries objects
    cuisine_series: dict[str, CuisineTimeSeries] = {}
    for cuisine, monthly in cuisine_monthly.items():
        ts = CuisineTimeSeries(cuisine=cuisine, monthly_counts=dict(sorted(monthly.items())))
        ts.set_baseline(baseline_date)
        cuisine_series[cuisine] = ts

    total_ts = CuisineTimeSeries(cuisine="total", monthly_counts=dict(sorted(total_monthly.items())))
    total_ts.set_baseline(baseline_date)

    # Detect spikes
    spikes = _detect_spikes(cuisine_series, baseline_date)

    # Compare cuisine mix
    mix = _compare_cuisine_mix(pois, baseline_date, classifier)

    return DistrictTimeSeries(
        district_name=district_result.district_name,
        baseline_date=baseline_date,
        cuisine_series=cuisine_series,
        total_series=total_ts,
        spikes=spikes,
        mix_comparison=mix,
    )


def _detect_spikes(
    cuisine_series: dict[str, CuisineTimeSeries],
    baseline_date: str,
    min_pre_baseline_months: int = 3,
    z_threshold: float = 2.0,
) -> list[SpikeResult]:
    """Detect statistically significant post-baseline spikes per cuisine.

    Uses z-score: (post_avg - pre_mean) / pre_std.
    A spike is flagged when z_score > z_threshold.

    Args:
        cuisine_series: Per-cuisine time-series.
        baseline_date: Baseline date string.
        min_pre_baseline_months: Minimum pre-baseline months for valid statistics.
        z_threshold: Z-score threshold for spike detection.

    Returns:
        List of SpikeResult, sorted by z_score descending.
    """
    baseline_month = baseline_date[:7]
    results: list[SpikeResult] = []

    for cuisine, ts in cuisine_series.items():
        if cuisine == "unknown":
            continue  # Skip unclassified for spike detection

        pre_counts: list[int] = []
        post_counts: list[int] = []
        pre_months: set[str] = set()
        post_months: set[str] = set()

        for month, count in ts.monthly_counts.items():
            if month < baseline_month:
                pre_counts.append(count)
                pre_months.add(month)
            else:
                post_counts.append(count)
                post_months.add(month)

        # Need enough pre-baseline data for statistics
        if len(pre_months) < min_pre_baseline_months:
            results.append(SpikeResult(
                cuisine=cuisine,
                pre_baseline_mean=0.0,
                pre_baseline_std=0.0,
                post_baseline_count=sum(post_counts),
                post_baseline_months=len(post_months),
                z_score=0.0,
                is_spike=False,
                message=f"Insufficient pre-baseline data ({len(pre_months)} months, need {min_pre_baseline_months})",
            ))
            continue

        pre_mean = sum(pre_counts) / len(pre_counts)
        pre_var = sum((c - pre_mean) ** 2 for c in pre_counts) / len(pre_counts)
        pre_std = math.sqrt(pre_var) if pre_var > 0 else 0.001  # Avoid div-by-zero

        post_total = sum(post_counts)
        post_months_count = len(post_months)
        post_avg = post_total / post_months_count if post_months_count else 0.0

        z_score = (post_avg - pre_mean) / pre_std if pre_std > 0 else 0.0

        is_spike = z_score > z_threshold and post_total > 0

        if is_spike:
            msg = f"{cuisine} spike: z={z_score:.2f} (post avg {post_avg:.1f}/mo vs pre avg {pre_mean:.1f}/mo)"
        elif post_total == 0:
            msg = f"No post-baseline {cuisine} POIs"
        else:
            msg = f"{cuisine} stable: z={z_score:.2f} (post avg {post_avg:.1f}/mo vs pre avg {pre_mean:.1f}/mo)"

        results.append(SpikeResult(
            cuisine=cuisine,
            pre_baseline_mean=pre_mean,
            pre_baseline_std=pre_std,
            post_baseline_count=post_total,
            post_baseline_months=post_months_count,
            z_score=z_score,
            is_spike=is_spike,
            message=msg,
        ))

    results.sort(key=lambda x: x.z_score, reverse=True)
    return results


def _compare_cuisine_mix(
    pois: list[FoodPOI],
    baseline_date: str,
    classifier: CuisineClassifier,
) -> CuisineMixComparison:
    """Compare cuisine distribution before vs after baseline.

    Args:
        pois: List of food POIs.
        baseline_date: Baseline date string.
        classifier: Cuisine classifier.

    Returns:
        CuisineMixComparison with pre/post shares and shifts.
    """
    baseline_month = baseline_date[:7]

    pre_counts: dict[str, int] = defaultdict(int)
    post_counts: dict[str, int] = defaultdict(int)
    pre_total = 0
    post_total = 0

    for poi in pois:
        month = _month_key(poi.timestamp)
        cuisine = poi.cuisine_classification
        if not cuisine:
            result = classifier.classify_poi(poi)
            cuisine = result.cuisine

        if month < baseline_month:
            pre_counts[cuisine] += 1
            pre_total += 1
        else:
            post_counts[cuisine] += 1
            post_total += 1

    pre_shares: dict[str, float] = {}
    post_shares: dict[str, float] = {}
    shifts: dict[str, float] = {}

    all_cuisines = set(pre_counts.keys()) | set(post_counts.keys())
    for cuisine in all_cuisines:
        pre_share = pre_counts[cuisine] / pre_total if pre_total else 0.0
        post_share = post_counts[cuisine] / post_total if post_total else 0.0
        pre_shares[cuisine] = round(pre_share, 4)
        post_shares[cuisine] = round(post_share, 4)
        shifts[cuisine] = round(post_share - pre_share, 4)

    return CuisineMixComparison(
        pre_baseline=pre_shares,
        post_baseline=post_shares,
        shifts=shifts,
    )


def compute_growth_rates(
    timeseries: DistrictTimeSeries,
    baseline_date: str,
) -> dict[str, float]:
    """Compute post-baseline growth rates per cuisine.

    Args:
        timeseries: District time-series.
        baseline_date: Baseline date string.

    Returns:
        Dict mapping cuisine to growth rate (post_avg - pre_avg per month).
    """
    rates: dict[str, float] = {}
    for cuisine, ts in timeseries.cuisine_series.items():
        rates[cuisine] = round(ts.growth_rate(baseline_date), 4)
    return rates


def detect_cuisine_spike(
    timeseries: DistrictTimeSeries,
    target_cuisine: str,
) -> SpikeResult | None:
    """Get spike detection result for a specific target cuisine.

    Args:
        timeseries: District time-series.
        target_cuisine: Cuisine name to look up.

    Returns:
        SpikeResult for the target cuisine, or None if not found.
    """
    for spike in timeseries.spikes:
        if spike.cuisine == target_cuisine:
            return spike
    return None
