"""Demographic data overlay for migration-food correlation.

Loads refugee/displacement data from CSV files and correlates with
cuisine-specific food POI time-series.
"""

from __future__ import annotations

import csv
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .timeseries import DistrictTimeSeries, build_cuisine_timeseries
from .pbf import DistrictPBFResult


REPO = Path(__file__).resolve().parent.parent.parent


@dataclass
class DemographicRecord:
    """A single monthly demographic data point."""
    month: str  # YYYY-MM
    value: int  # refugee count, displacement count, etc.
    source: str  # "unhcr", "iom", "census"
    label: str  # description of the value


@dataclass
class DemographicSeries:
    """Time-series of demographic data for a zone."""
    zone_id: str
    source: str
    records: list[DemographicRecord] = field(default_factory=list)

    @property
    def monthly_values(self) -> dict[str, int]:
        return {r.month: r.value for r in self.records}

    @property
    def total(self) -> int:
        return sum(r.value for r in self.records) if self.records else 0

    @property
    def latest(self) -> DemographicRecord | None:
        if not self.records:
            return None
        return max(self.records, key=lambda r: r.month)

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "source": self.source,
            "total": self.total,
            "latest_month": self.latest.month if self.latest else None,
            "latest_value": self.latest.value if self.latest else None,
            "records": [
                {"month": r.month, "value": r.value, "source": r.source, "label": r.label}
                for r in sorted(self.records, key=lambda r: r.month)
            ],
        }


@dataclass
class DistrictPopulation:
    """Population estimate for a district."""
    district_name: str
    population: int
    source: str
    year: str


@dataclass
class CorrelationResult:
    """Result of correlating food POI growth with displacement data."""
    correlation: float  # Pearson r, -1 to 1
    p_value_approx: float  # approximate p-value
    n_observations: int
    interpretation: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "correlation": round(self.correlation, 4),
            "p_value_approx": round(self.p_value_approx, 4),
            "n_observations": self.n_observations,
            "interpretation": self.interpretation,
        }


@dataclass
class PerCapitaResult:
    """Per-capita normalized food POI density."""
    district_name: str
    total_pois: int
    population: int
    pois_per_1k: float
    target_cuisine_pois: int
    target_cuisine_per_1k: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "district_name": self.district_name,
            "total_pois": self.total_pois,
            "population": self.population,
            "pois_per_1k": round(self.pois_per_1k, 2),
            "target_cuisine_pois": self.target_cuisine_pois,
            "target_cuisine_per_1k": round(self.target_cuisine_per_1k, 4),
        }


def load_demographic_csv(csv_path: Path, zone_id: str, source: str) -> DemographicSeries:
    """Load demographic data from a CSV file.

    Expected CSV format:
        month,value,label
        2023-04,500000,Sudanese refugees in Egypt
        2023-05,550000,Sudanese refugees in Egypt
        ...

    Args:
        csv_path: Path to CSV file.
        zone_id: Zone identifier.
        source: Source name (e.g., "unhcr", "iom").

    Returns:
        DemographicSeries with parsed records.
    """
    series = DemographicSeries(zone_id=zone_id, source=source)
    if not csv_path.exists():
        return series

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            month = row.get("month", "").strip()
            value_str = row.get("value", "0").strip()
            label = row.get("label", "").strip()
            try:
                value = int(value_str)
            except ValueError:
                continue
            if month:
                series.records.append(DemographicRecord(
                    month=month, value=value, source=source, label=label,
                ))

    return series


def load_district_populations(csv_path: Path) -> dict[str, DistrictPopulation]:
    """Load district population estimates from CSV.

    Expected CSV format:
        district_name,population,source,year
        Imbaba,300000,census,2023
        ...

    Args:
        csv_path: Path to CSV file.

    Returns:
        Dict mapping district name to DistrictPopulation.
    """
    populations: dict[str, DistrictPopulation] = {}
    if not csv_path.exists():
        return populations

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            name = row.get("district_name", "").strip()
            pop_str = row.get("population", "0").strip()
            source = row.get("source", "census").strip()
            year = row.get("year", "").strip()
            try:
                pop = int(pop_str)
            except ValueError:
                continue
            if name:
                populations[name] = DistrictPopulation(
                    district_name=name, population=pop, source=source, year=year,
                )

    return populations


def _pearson_correlation(x: list[float], y: list[float]) -> tuple[float, float]:
    """Compute Pearson correlation coefficient and approximate p-value.

    Args:
        x: First variable values.
        y: Second variable values (same length).

    Returns:
        Tuple of (r, p_value_approx).
    """
    n = len(x)
    if n < 3:
        return 0.0, 1.0

    mean_x = sum(x) / n
    mean_y = sum(y) / n

    numerator = sum((xi - mean_x) * (yi - mean_y) for xi, yi in zip(x, y))
    sum_sq_x = sum((xi - mean_x) ** 2 for xi in x)
    sum_sq_y = sum((yi - mean_y) ** 2 for yi in y)

    denominator = math.sqrt(sum_sq_x * sum_sq_y)
    if denominator == 0:
        return 0.0, 1.0

    r = numerator / denominator

    # Approximate p-value using t-distribution
    # t = r * sqrt(n-2) / sqrt(1-r^2)
    r_sq = r * r
    if r_sq >= 1.0:
        return r, 0.0
    t_stat = r * math.sqrt(n - 2) / math.sqrt(1 - r_sq)

    # Rough p-value approximation (two-tailed)
    # For small n, this is very approximate
    p_value = math.exp(-0.5 * t_stat * t_stat) / math.sqrt(2 * math.pi) * 2
    p_value = min(p_value, 1.0)

    return r, p_value


def correlate_food_vs_displacement(
    cuisine_ts: DistrictTimeSeries,
    displacement_series: DemographicSeries,
    target_cuisine: str,
) -> CorrelationResult:
    """Correlate target-cuisine POI growth with displacement data.

    Compares monthly cumulative target-cuisine POI counts against
    monthly displacement/refugee numbers.

    Args:
        cuisine_ts: District cuisine time-series.
        displacement_series: Demographic time-series.
        target_cuisine: Cuisine to correlate.

    Returns:
        CorrelationResult with Pearson r and interpretation.
    """
    cuisine_monthly = cuisine_ts.cuisine_series.get(target_cuisine)
    if not cuisine_monthly:
        return CorrelationResult(
            correlation=0.0, p_value_approx=1.0, n_observations=0,
            interpretation=f"No {target_cuisine} cuisine data in time-series",
        )

    disp_values = displacement_series.monthly_values
    if not disp_values:
        return CorrelationResult(
            correlation=0.0, p_value_approx=1.0, n_observations=0,
            interpretation="No displacement data available",
        )

    # Build cumulative cuisine counts aligned with displacement months
    sorted_months = sorted(set(cuisine_monthly.monthly_counts.keys()) & set(disp_values.keys()))
    if len(sorted_months) < 3:
        # Try cumulative approach: align by all months that have displacement data
        all_months = sorted(disp_values.keys())
        cumulative = 0
        x_vals: list[float] = []
        y_vals: list[float] = []
        for month in all_months:
            cumulative += cuisine_monthly.monthly_counts.get(month, 0)
            x_vals.append(float(cumulative))
            y_vals.append(float(disp_values[month]))
    else:
        # Direct monthly correlation
        x_vals = [float(cuisine_monthly.monthly_counts[m]) for m in sorted_months]
        y_vals = [float(disp_values[m]) for m in sorted_months]

    if len(x_vals) < 3:
        return CorrelationResult(
            correlation=0.0, p_value_approx=1.0, n_observations=len(x_vals),
            interpretation="Insufficient overlapping data points for correlation",
        )

    r, p = _pearson_correlation(x_vals, y_vals)

    if abs(r) > 0.7:
        strength = "strong"
    elif abs(r) > 0.5:
        strength = "moderate"
    elif abs(r) > 0.3:
        strength = "weak"
    else:
        strength = "none"

    direction = "positive" if r > 0 else "negative"
    interpretation = f"{strength} {direction} correlation (r={r:.3f}, p≈{p:.3f}, n={len(x_vals)})"

    return CorrelationResult(
        correlation=r,
        p_value_approx=p,
        n_observations=len(x_vals),
        interpretation=interpretation,
    )


def compute_per_capita_food_pois(
    district_result: DistrictPBFResult,
    population: int,
    target_cuisine: str | None = None,
) -> PerCapitaResult:
    """Compute per-capita normalized food POI density.

    Args:
        district_result: PBF analysis result.
        population: District population.
        target_cuisine: Optional cuisine to count separately.

    Returns:
        PerCapitaResult with total and target-cuisine per-1k rates.
    """
    total_pois = district_result.total_food_pois
    target_count = 0
    if target_cuisine:
        target_count = district_result.by_cuisine.get(target_cuisine, 0)

    pois_per_1k = (total_pois / population * 1000) if population > 0 else 0.0
    target_per_1k = (target_count / population * 1000) if population > 0 else 0.0

    return PerCapitaResult(
        district_name=district_result.district_name,
        total_pois=total_pois,
        population=population,
        pois_per_1k=pois_per_1k,
        target_cuisine_pois=target_count,
        target_cuisine_per_1k=target_per_1k,
    )


def load_zone_demographics(zone_id: str, demographics_dir: Path | None = None) -> dict[str, Any]:
    """Load all demographic data for a zone.

    Args:
        zone_id: Zone identifier (e.g., "cairo-giza-pilot").
        demographics_dir: Directory containing CSV files. Defaults to munchpipe/config/demographics/.

    Returns:
        Dict with "displacement" (DemographicSeries), "populations" (dict),
        and "zone_id" keys.
    """
    if demographics_dir is None:
        demographics_dir = REPO / "munchpipe" / "config" / "demographics"

    # Map zone IDs to file names
    zone_files = {
        "cairo-giza-pilot": {
            "displacement": "unhcr_egypt_refugees.csv",
            "iom": "iom_sudan_displacement.csv",
            "population": "egypt_population_districts.csv",
        },
        "israel-pilot": {
            "displacement": "unhcr_israel_refugees.csv",
            "iom": "iom_palestine_displacement.csv",
            "population": "israel_population_districts.csv",
        },
    }

    file_map = zone_files.get(zone_id, {})
    result: dict[str, Any] = {"zone_id": zone_id}

    # Load displacement data
    disp_file = demographics_dir / file_map.get("displacement", "")
    if disp_file.exists():
        result["displacement"] = load_demographic_csv(disp_file, zone_id, "unhcr")
    else:
        result["displacement"] = DemographicSeries(zone_id=zone_id, source="unhcr")

    # Load IOM data
    iom_file = demographics_dir / file_map.get("iom", "")
    if iom_file.exists():
        result["iom"] = load_demographic_csv(iom_file, zone_id, "iom")
    else:
        result["iom"] = DemographicSeries(zone_id=zone_id, source="iom")

    # Load district populations
    pop_file = demographics_dir / file_map.get("population", "")
    result["populations"] = load_district_populations(pop_file)

    return result
