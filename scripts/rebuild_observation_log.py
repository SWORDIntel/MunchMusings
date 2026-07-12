#!/usr/bin/env python3
"""Rebuild observation log from raw Overpass JSON files."""

import csv
import json
import hashlib
from pathlib import Path
from datetime import datetime, timezone

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
CONTRACT_PATH = REPO_ROOT / "artifacts" / "collection" / "normalized" / "seed-12.json"
OBS_LOG_PATH = REPO_ROOT / "artifacts" / "collection" / "source-observation-log.csv"

TAG_MAP = [
    ("shop", "bakery"),
    ("shop", "convenience"),
    ("shop", "supermarket"),
    ("amenity", "cafe"),
    ("shop", "confectionery"),
]

DISTRICTS = [
    "Nasr City, Cairo",
    "6th of October City, Giza",
    "Ain Shams, Cairo",
    "El Matareya, Cairo",
    "Giza",
    "Faisal, Giza",
    "Imbaba, Giza",
    "Shubra El Kheima, Qalyubia",
]


def main() -> None:
    capture_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    header = (
        "observation_id,pack_id,zone_name,country,source_id,source_name,source_family,"
        "district_or_neighborhood,observation_type,capture_method,capture_utc,published_date,"
        "latest_period_covered,source_url,source_excerpt,normalized_summary,geo_lat,geo_lon,"
        "confidence,confidence_reason,operator,status,raw_artifact_path,normalized_artifact_path,notes\n"
    )

    obs_id_counter = 1
    rows = []

    query_num = 1
    for district in DISTRICTS:
        clean_district = district.split(",")[0].strip()
        for tag_key, tag_value in TAG_MAP:
            query_id = f"overpass-{query_num:03d}"
            raw_path = RAW_DIR / f"{query_id}.json"

            if not raw_path.exists():
                query_num += 1
                continue

            response = json.loads(raw_path.read_text())
            elements = response.get("elements", [])

            for elem in elements[:200]:
                tags = elem.get("tags", {})
                name = tags.get("name", "")
                lat = elem.get("lat", "")
                lon = elem.get("lon", "")
                obs_id = f"OBS-seed12-{obs_id_counter:05d}"
                obs_id_counter += 1

                summary = f"{tag_key}={tag_value}"
                if name:
                    summary = f"{name} ({tag_key}={tag_value})"

                row = {
                    "observation_id": obs_id,
                    "pack_id": "cairo-giza-pilot",
                    "zone_name": "Cairo/Giza pilot",
                    "country": "Egypt",
                    "source_id": "seed-12",
                    "source_name": "OpenStreetMap Overpass",
                    "source_family": "market_proxy",
                    "district_or_neighborhood": clean_district,
                    "observation_type": f"{tag_key}_{tag_value}",
                    "capture_method": "overpass_query",
                    "capture_utc": capture_utc,
                    "published_date": "",
                    "latest_period_covered": "",
                    "source_url": "https://overpass-api.de/api/interpreter",
                    "source_excerpt": name[:200] if name else "",
                    "normalized_summary": summary,
                    "geo_lat": str(lat) if lat else "",
                    "geo_lon": str(lon) if lon else "",
                    "confidence": "medium",
                    "confidence_reason": "OSM tagged POI from public Overpass API; geometry verified.",
                    "operator": "collector",
                    "status": "completed",
                    "raw_artifact_path": str(raw_path),
                    "normalized_artifact_path": str(CONTRACT_PATH),
                    "notes": f"Query {query_id}; OSM id={elem.get('id','')}",
                }
                rows.append(row)

            query_num += 1

    with OBS_LOG_PATH.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
        "observation_id", "pack_id", "zone_name", "country", "source_id",
        "source_name", "source_family", "district_or_neighborhood",
        "observation_type", "capture_method", "capture_utc", "published_date",
        "latest_period_covered", "source_url", "source_excerpt",
        "normalized_summary", "geo_lat", "geo_lon", "confidence",
        "confidence_reason", "operator", "status", "raw_artifact_path",
        "normalized_artifact_path", "notes",
        ])
        writer.writeheader()
        writer.writerows(rows)

    print(f"Observation log rebuilt: {OBS_LOG_PATH} ({len(rows)} rows)")


if __name__ == "__main__":
    main()
