"""Zone configuration loading and validation."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parent.parent.parent


@dataclass
class District:
    name: str
    role: str  # "candidate" or "control"
    bbox: tuple[float, float, float, float]  # (south, west, north, east)
    anomaly_id: str | None = None

    @property
    def south(self) -> float:
        return self.bbox[0]

    @property
    def west(self) -> float:
        return self.bbox[1]

    @property
    def north(self) -> float:
        return self.bbox[2]

    @property
    def east(self) -> float:
        return self.bbox[3]

    @property
    def area_km2(self) -> float:
        """Approximate area in km² using equirectangular projection."""
        import math
        lat_mid = (self.south + self.north) / 2
        lat_rad = math.radians(lat_mid)
        width_km = (self.east - self.west) * 111.32 * math.cos(lat_rad)
        height_km = (self.north - self.south) * 110.57
        return width_km * height_km


@dataclass
class ScoringConfig:
    base_score: int = 85
    penalties: dict[str, int] = field(default_factory=dict)
    labels: dict[str, dict[str, int]] = field(default_factory=dict)

    def label_for_score(self, score: int) -> str:
        for label, config in self.labels.items():
            if score >= config.get("min", 0):
                return label
        return "rejected"

    def penalty(self, key: str) -> int:
        return self.penalties.get(key, 0)


@dataclass
class QualityGates:
    max_bbox_km2: float = 500
    min_total_nodes: int = 1000
    campaign_threshold_pct: float = 50
    control_ratio_threshold: float = 2.0
    pbf_overpass_divergence_pct: float = 15
    cross_source_divergence_pct: float = 50
    cuisine_signal_z_threshold: float = 2.0
    min_target_cuisine_pois: int = 5


@dataclass
class ZoneConfig:
    zone_id: str
    zone_name: str
    country: str
    country_code: str
    pack_id: str
    baseline_event_date: str
    baseline_event_label: str
    pbf_url: str
    pbf_path: str
    tags: list[tuple[str, str]]
    hypothesis_keywords: dict[str, list[str]]
    districts: list[District]
    scoring: ScoringConfig
    quality_gates: QualityGates

    @property
    def candidates(self) -> list[District]:
        return [d for d in self.districts if d.role == "candidate"]

    @property
    def controls(self) -> list[District]:
        return [d for d in self.districts if d.role == "control"]

    @property
    def pbf_abs_path(self) -> Path:
        p = Path(self.pbf_path)
        if not p.is_absolute():
            p = REPO / p
        return p


def load_zone(config_path: str | Path) -> ZoneConfig:
    """Load and validate a zone configuration JSON file."""
    path = Path(config_path)
    if not path.is_absolute():
        path = REPO / "munchpipe" / "config" / "zones" / path
    if not path.suffix:
        path = path.with_suffix(".json")
    raw = json.loads(path.read_text())

    districts = [
        District(
            name=d["name"],
            role=d["role"],
            bbox=tuple(d["bbox"]),
            anomaly_id=d.get("anomaly_id"),
        )
        for d in raw["districts"]
    ]

    scoring = ScoringConfig(
        base_score=raw.get("scoring", {}).get("base_score", 85),
        penalties=raw.get("scoring", {}).get("penalties", {}),
        labels=raw.get("scoring", {}).get("labels", {}),
    )

    gates = QualityGates(
        max_bbox_km2=raw.get("quality_gates", {}).get("max_bbox_km2", 500),
        min_total_nodes=raw.get("quality_gates", {}).get("min_total_nodes", 1000),
        campaign_threshold_pct=raw.get("quality_gates", {}).get("campaign_threshold_pct", 50),
        control_ratio_threshold=raw.get("quality_gates", {}).get("control_ratio_threshold", 2.0),
        pbf_overpass_divergence_pct=raw.get("quality_gates", {}).get("pbf_overpass_divergence_pct", 15),
        cross_source_divergence_pct=raw.get("quality_gates", {}).get("cross_source_divergence_pct", 50),
        cuisine_signal_z_threshold=raw.get("quality_gates", {}).get("cuisine_signal_z_threshold", 2.0),
        min_target_cuisine_pois=raw.get("quality_gates", {}).get("min_target_cuisine_pois", 5),
    )

    return ZoneConfig(
        zone_id=raw["zone_id"],
        zone_name=raw["zone_name"],
        country=raw["country"],
        country_code=raw["country_code"],
        pack_id=raw["pack_id"],
        baseline_event_date=raw["baseline_event_date"],
        baseline_event_label=raw["baseline_event_label"],
        pbf_url=raw["pbf_url"],
        pbf_path=raw["pbf_path"],
        tags=[tuple(t) for t in raw["tags"]],
        hypothesis_keywords=raw.get("hypothesis_keywords", {}),
        districts=districts,
        scoring=scoring,
        quality_gates=gates,
    )
