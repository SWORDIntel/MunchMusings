"""Google Places API client for cross-source validation of OSM food POI counts."""

from __future__ import annotations

import json
import math
import os
import time
import urllib.request
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path

UA = "MunchMusings-Research-Bot/0.1"
PLACES_BASE = "https://places.googleapis.com/v1/places:searchNearby"
TEXT_SEARCH_BASE = "https://places.googleapis.com/v1/places:searchText"
GEOCODING_BASE = "https://maps.googleapis.com/maps/api/geocode/json"


@dataclass
class PlacesResult:
    """Result of a Google Places cross-validation query for a district."""
    district_name: str
    google_poi_count: int = 0
    google_pois: list[dict] = field(default_factory=list)
    osm_poi_count: int = 0
    divergence_pct: float = 0.0
    error: str | None = None


def _load_api_key() -> str | None:
    """Load Google Maps API key from environment or .env file."""
    key = os.environ.get("GOOGLE_MAPS_API_KEY")
    if key:
        return key
    env_paths = [
        Path.home() / "Documents" / "smartcon" / ".env",
        Path("/home/john/Documents/smartcon/.env"),
        Path(".env"),
    ]
    for env_path in env_paths:
        if not env_path.exists():
            continue
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if line.startswith("GOOGLE_MAPS_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"')
    return None


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Haversine distance in meters."""
    r = 6371000
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _tile_bbox(south: float, west: float, north: float, east: float,
               tile_radius_m: float = 1000) -> list[tuple[float, float]]:
    """Generate a grid of center points to tile a bbox with circular searches.

    Returns list of (lat, lon) center points.
    """
    lat_step = tile_radius_m / 111000  # ~1 degree lat = 111km
    cos_lat = math.cos(math.radians((south + north) / 2))
    lon_step = tile_radius_m / (111000 * max(cos_lat, 0.01))

    points = []
    lat = south
    while lat <= north:
        lon = west
        while lon <= east:
            points.append((lat, lon))
            lon += lon_step * 1.5  # 1.5x overlap for coverage
        lat += lat_step * 1.5

    return points


def _nearby_search(api_key: str, lat: float, lon: float, radius_m: int = 1000,
                   included_types: list[str] | None = None,
                   retries: int = 3) -> list[dict]:
    """Perform a Google Places Nearby Search and return place objects.

    Uses the Places API (New) v1 endpoint.
    """
    if included_types is None:
        included_types = [
            "restaurant", "cafe", "bakery", "bar",
            "meal_takeaway", "meal_delivery",
            "grocery_store", "supermarket",
            "convenience_store",
        ]

    body = json.dumps({
        "locationRestriction": {
            "circle": {
                "center": {"latitude": lat, "longitude": lon},
                "radius": radius_m,
            }
        },
        "includedTypes": included_types,
        "languageCode": "en",
    }).encode()

    headers = {
        "Content-Type": "application/json",
        "X-Goog-Api-Key": api_key,
        "X-Goog-FieldMask": "places.displayName,places.location,places.id",
    }

    all_places = []
    for attempt in range(retries):
        try:
            req = urllib.request.Request(PLACES_BASE, data=body, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=30) as r:
                data = json.loads(r.read().decode("utf-8"))
                all_places.extend(data.get("places", []))
                # Handle pagination
                next_page_token = data.get("nextPageToken")
                while next_page_token:
                    time.sleep(2)  # Google requires delay before using next_page_token
                    body_paginated = json.dumps({
                        "pageToken": next_page_token,
                    }).encode()
                    req2 = urllib.request.Request(PLACES_BASE, data=body_paginated, headers=headers, method="POST")
                    with urllib.request.urlopen(req2, timeout=30) as r2:
                        data2 = json.loads(r2.read().decode("utf-8"))
                        all_places.extend(data2.get("places", []))
                        next_page_token = data2.get("nextPageToken")
                return all_places
        except Exception as exc:
            if attempt < retries - 1:
                wait = 5 * (attempt + 1)
                print(f"    Google Places search attempt {attempt+1}/{retries} failed: {exc}; retry in {wait}s")
                time.sleep(wait)
            else:
                raise

    return all_places


def cross_validate_district(
    district_name: str,
    south: float, west: float, north: float, east: float,
    osm_poi_count: int,
    api_key: str | None = None,
    tile_radius_m: float = 1000,
) -> PlacesResult:
    """Cross-validate OSM food POI count with Google Places for a district bbox.

    Tiles the bbox with circular searches, deduplicates by place ID,
    and compares the total with the OSM PBF count.
    """
    result = PlacesResult(district_name=district_name, osm_poi_count=osm_poi_count)

    key = api_key or _load_api_key()
    if not key:
        result.error = "No Google Maps API key found"
        return result

    try:
        points = _tile_bbox(south, west, north, east, tile_radius_m)
        print(f"    {district_name}: tiling bbox with {len(points)} search points")

        seen_ids: set[str] = set()
        all_pois: list[dict] = []

        for i, (lat, lon) in enumerate(points):
            if i > 0 and i % 10 == 0:
                time.sleep(1)  # Rate limit courtesy
            try:
                places = _nearby_search(key, lat, lon, radius_m=int(tile_radius_m))
                for p in places:
                    pid = p.get("id", "")
                    if pid and pid not in seen_ids:
                        seen_ids.add(pid)
                        all_pois.append(p)
            except Exception as exc:
                print(f"    {district_name}: search point {i+1}/{len(points)} failed: {exc}")
                continue

        result.google_poi_count = len(all_pois)
        result.google_pois = all_pois

        if osm_poi_count > 0:
            result.divergence_pct = abs(result.google_poi_count - osm_poi_count) / osm_poi_count * 100

        print(f"    {district_name}: Google={result.google_poi_count}, OSM={osm_poi_count}, divergence={result.divergence_pct:.1f}%")

    except Exception as exc:
        result.error = str(exc)

    return result


def cross_validate_zone(
    districts: list[tuple[str, float, float, float, float, int]],
    api_key: str | None = None,
) -> list[PlacesResult]:
    """Cross-validate multiple districts.

    Args:
        districts: list of (name, south, west, north, east, osm_poi_count)
        api_key: Google Maps API key (auto-loaded if None)

    Returns:
        list of PlacesResult for each district
    """
    results = []
    for i, (name, s, w, n, e, osm_count) in enumerate(districts):
        if i > 0:
            time.sleep(2)
        print(f"  Cross-validating {name} ({i+1}/{len(districts)})...")
        result = cross_validate_district(name, s, w, n, e, osm_count, api_key=api_key)
        results.append(result)
    return results
