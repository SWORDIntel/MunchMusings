"""PBF processing via osmium: extract, tags-filter, OPL parsing."""

from __future__ import annotations

import re
import subprocess
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from collections import defaultdict, Counter

from .config import District, ZoneConfig
from .cuisine import CuisineClassifier

REPO = Path(__file__).resolve().parent.parent.parent


@dataclass
class FoodPOI:
    osm_id: int
    timestamp: str
    year: str
    changeset: int
    uid: int
    user: str
    lat: float
    lon: float
    tags: dict[str, str] = field(default_factory=dict)
    name: str = ""
    shop: str = ""
    amenity: str = ""
    cuisine: str = ""
    cuisine_classification: str = "unknown"
    cuisine_confidence: float = 0.0


@dataclass
class DistrictPBFResult:
    district_name: str
    total_nodes: int
    total_ways: int
    total_relations: int
    food_pois: list[FoodPOI] = field(default_factory=list)
    by_year: dict[str, int] = field(default_factory=dict)
    by_changeset: dict[int, int] = field(default_factory=dict)
    by_tag: dict[str, int] = field(default_factory=dict)
    by_cuisine: dict[str, int] = field(default_factory=dict)
    named_pois: list[FoodPOI] = field(default_factory=list)

    @property
    def total_food_pois(self) -> int:
        return len(self.food_pois)

    @property
    def post_baseline(self) -> int:
        baseline_year = "2023"  # derived from config baseline_event_date
        return sum(c for y, c in self.by_year.items() if y >= baseline_year)

    @property
    def food_pois_per_1k_nodes(self) -> float:
        if self.total_nodes == 0:
            return 0.0
        return self.total_food_pois / self.total_nodes * 1000


def _run_osmium(args: list[str], timeout: int = 120) -> str:
    """Run osmium command and return stdout."""
    result = subprocess.run(
        ["osmium"] + args,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode != 0:
        raise RuntimeError(f"osmium failed: {result.stderr[:500]}")
    return result.stdout


def extract_district_pbf(zone: ZoneConfig, district: District, out_dir: Path) -> Path:
    """Extract a district bbox from the zone PBF using osmium."""
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{district.name.lower().replace('/', '_')}.osm.pbf"
    bbox_str = f"{district.west},{district.south},{district.east},{district.north}"
    _run_osmium([
        "extract", f"--bbox={bbox_str}",
        "--overwrite",
        "-o", str(out_path),
        str(zone.pbf_abs_path),
    ], timeout=120)
    return out_path


def count_elements(pbf_path: Path) -> dict[str, int]:
    """Count nodes, ways, relations in a PBF file."""
    opl = _run_osmium(["cat", str(pbf_path), "-f", "opl", "-o", "-"], timeout=120)
    nodes = sum(1 for line in opl.strip().split("\n") if line.startswith("n"))
    ways = sum(1 for line in opl.strip().split("\n") if line.startswith("w"))
    relations = sum(1 for line in opl.strip().split("\n") if line.startswith("r"))
    return {"nodes": nodes, "ways": ways, "relations": relations}


def _decode_opl_value(val: str) -> str:
    """Decode OPL %-encoded values.

    OPL encoding rules (osmium):
    - %20 -> space (standard ASCII percent encoding)
    - %XXXX -> Unicode code point U+XXXX (4 hex digits)
    - %% -> literal percent sign
    - %XX -> Unicode code point U+00XX (2 hex digits, for ASCII)
    """
    if not val:
        return ""
    result = []
    i = 0
    while i < len(val):
        if val[i] == "%":
            if i + 1 < len(val) and val[i + 1] == "%":
                # Literal percent
                result.append("%")
                i += 2
            elif i + 2 < len(val) and all(c in "0123456789abcdefABCDEF" for c in val[i+1:i+3]):
                # 2-digit hex — try this first (covers ASCII range 0x00-0xFF)
                code = int(val[i+1:i+3], 16)
                # Check if this is actually a 4-digit code by looking ahead
                # 4-digit codes are used for code points >= 0x100
                # If the 2-digit value is < 0x20 (control char) and there are 4 hex digits,
                # it's likely a 4-digit Unicode code point (e.g. %0633 for Arabic)
                if code < 0x20 and i + 4 < len(val) and all(c in "0123456789abcdefABCDEF" for c in val[i+3:i+5]):
                    # 4-digit Unicode code point
                    full_code = int(val[i+1:i+5], 16)
                    result.append(chr(full_code))
                    i += 5
                else:
                    # 2-digit hex
                    result.append(chr(code))
                    i += 3
            else:
                result.append(val[i])
                i += 1
        else:
            result.append(val[i])
            i += 1
    return "".join(result)


def _parse_opl_tags(tag_str: str) -> dict[str, str]:
    """Parse OPL tag section (after 'T' marker)."""
    tags = {}
    if not tag_str:
        return tags
    # Tags are comma-separated key=value pairs
    for pair in tag_str.split(","):
        if "=" in pair:
            k, v = pair.split("=", 1)
            tags[_decode_opl_value(k.strip())] = _decode_opl_value(v.strip())
    return tags


def parse_food_pois(opl_text: str, tags_config: list[tuple[str, str]]) -> list[FoodPOI]:
    """Parse OPL output and extract food POIs matching the tag config."""
    tag_lookup = {}
    for tk, tv in tags_config:
        tag_lookup[(tk, tv)] = True

    pois = []
    for line in opl_text.strip().split("\n"):
        if not line.startswith("n"):
            continue

        # OPL format: n{id} v{ver} dV c{changeset} t{timestamp} i{uid} u{user} T{tags} x{lon} y{lat}
        # Some fields may be empty (i0, u)
        try:
            # Extract fields with regex
            ts_match = re.search(r't(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)', line)
            cs_match = re.search(r'c(\d+)', line)
            uid_match = re.search(r'i(\d+)', line)
            x_match = re.search(r'x([\d.]+)', line)
            y_match = re.search(r'y([\d.]+)', line)
            id_match = re.match(r'n(\d+)', line)

            # Tags: ' T' marker (space + uppercase T) followed by tag data until ' x' (coordinates)
            tags_match = re.search(r' T(.+?)(?:\s+x[\d.]+|$)', line)

            if not ts_match or not x_match or not y_match:
                continue

            tags = _parse_opl_tags(tags_match.group(1) if tags_match else "")

            # Check if this node matches any of our food tags
            shop = tags.get("shop", "")
            amenity = tags.get("amenity", "")
            matched = False
            for tk, tv in tags_config:
                if tags.get(tk) == tv:
                    matched = True
                    break
            if not matched:
                continue

            poi = FoodPOI(
                osm_id=int(id_match.group(1)) if id_match else 0,
                timestamp=ts_match.group(1),
                year=ts_match.group(1)[:4],
                changeset=int(cs_match.group(1)) if cs_match else 0,
                uid=int(uid_match.group(1)) if uid_match else 0,
                user="",  # OPL doesn't include username in tags-filter output
                lat=float(y_match.group(1)),
                lon=float(x_match.group(1)),
                tags=tags,
                name=tags.get("name", ""),
                shop=shop,
                amenity=amenity,
                cuisine=tags.get("cuisine", ""),
            )
            pois.append(poi)
        except Exception:
            continue

    return pois


def analyze_district_pbf(
    zone: ZoneConfig,
    district: District,
    pbf_path: Path,
) -> DistrictPBFResult:
    """Full analysis of a district PBF: counts + food POI extraction."""
    # Count all elements
    counts = count_elements(pbf_path)

    # Extract food POIs with osmium tags-filter
    tag_args = []
    for tk, tv in zone.tags:
        tag_args.append(f"{tk}={tv}")

    opl = _run_osmium([
        "tags-filter", str(pbf_path)] + tag_args + [
        "-f", "opl", "-o", "-",
    ], timeout=60)

    food_pois = parse_food_pois(opl, zone.tags)

    # Classify cuisines
    classifier = CuisineClassifier(
        extra_keywords=zone.hypothesis_keywords if hasattr(zone, "hypothesis_keywords") else None
    )
    for poi in food_pois:
        result = classifier.classify_poi(poi)
        poi.cuisine_classification = result.cuisine
        poi.cuisine_confidence = result.confidence

    # Aggregate
    by_year: dict[str, int] = defaultdict(int)
    by_changeset: dict[int, int] = defaultdict(int)
    by_tag: dict[str, int] = Counter()
    by_cuisine: dict[str, int] = Counter()
    named_pois = []

    for poi in food_pois:
        by_year[poi.year] += 1
        if poi.changeset:
            by_changeset[poi.changeset] += 1
        tag_key = poi.shop if poi.shop else poi.amenity
        by_tag[tag_key] += 1
        by_cuisine[poi.cuisine_classification] += 1
        if poi.name:
            named_pois.append(poi)

    return DistrictPBFResult(
        district_name=district.name,
        total_nodes=counts["nodes"],
        total_ways=counts["ways"],
        total_relations=counts["relations"],
        food_pois=food_pois,
        by_year=dict(sorted(by_year.items())),
        by_changeset=dict(by_changeset),
        by_tag=dict(by_tag),
        by_cuisine=dict(by_cuisine.most_common()),
        named_pois=named_pois,
    )


def analyze_zone_pbf(zone: ZoneConfig, cache_dir: Path | None = None) -> dict[str, DistrictPBFResult]:
    """Extract and analyze all districts in a zone from the local PBF."""
    if cache_dir is None:
        cache_dir = REPO / "artifacts" / zone.zone_id / "pipeline" / "pbf"
    cache_dir.mkdir(parents=True, exist_ok=True)

    results = {}
    for district in zone.districts:
        print(f"  PBF extract: {district.name} ... ", end="", flush=True)
        try:
            district_pbf = extract_district_pbf(zone, district, cache_dir)
            result = analyze_district_pbf(zone, district, district_pbf)
            results[district.name] = result
            print(f"{result.total_nodes} nodes, {result.total_food_pois} food POIs")
        except Exception as exc:
            print(f"FAILED: {exc}")
            results[district.name] = DistrictPBFResult(
                district_name=district.name,
                total_nodes=0, total_ways=0, total_relations=0,
            )
    return results
