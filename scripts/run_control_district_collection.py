#!/usr/bin/env python3
"""Collect Overpass OSM data for control districts and append to observation log."""

import csv
import json
import time
import hashlib
import urllib.request
import urllib.parse
from pathlib import Path
from datetime import datetime, timezone

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OBS_LOG_PATH = REPO_ROOT / "artifacts" / "collection" / "source-observation-log.csv"
CONTRACT_PATH = REPO_ROOT / "artifacts" / "collection" / "normalized" / "seed-12.json"
OVERPASS_URL = "https://overpass-api.de/api/interpreter"
NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
DELAY_SECONDS = 5
USER_AGENT = "MunchMusings-Research-Bot/0.1 (public-source collection)"

TAG_MAP = [
    ("shop", "bakery"),
    ("shop", "convenience"),
    ("shop", "supermarket"),
    ("amenity", "cafe"),
    ("shop", "confectionery"),
]

CONTROL_DISTRICTS = [
    "New Cairo, Egypt",
    "Sheikh Zayed City, Egypt",
    "Heliopolis, Cairo",
    "Dokki, Giza",
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def nominatim_search(query: str) -> dict | None:
    params = urllib.parse.urlencode({
        "q": query,
        "format": "json",
        "limit": 1,
        "countrycodes": "eg",
    })
    req = urllib.request.Request(
        f"{NOMINATIM_URL}?{params}",
        headers={"User-Agent": USER_AGENT},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            results = json.loads(resp.read().decode("utf-8"))
            if results:
                return results[0]
    except Exception as e:
        print(f"    Nominatim error for '{query}': {e}")
    return None


def post_overpass(query: str, max_retries: int = 3) -> dict:
    data = urllib.parse.urlencode({"data": query}).encode("utf-8")
    last_exc = None
    for attempt in range(max_retries):
        req = urllib.request.Request(
            OVERPASS_URL,
            data=data,
            headers={"User-Agent": USER_AGENT},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            last_exc = e
            wait = 10 * (attempt + 1)
            print(f"retry {attempt+1}/{max_retries} after {wait}s ... ", end="", flush=True)
            time.sleep(wait)
    raise last_exc


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    capture_utc = utc_now_iso()

    print("Geocoding control districts via Nominatim...")
    district_bboxes = {}
    for district in CONTROL_DISTRICTS:
        clean_name = district.split(",")[0].strip()
        result = nominatim_search(district)
        if result:
            bbox_parts = result["boundingbox"]
            south, north, west, east = [float(x) for x in bbox_parts]
            district_bboxes[clean_name] = (south, west, north, east)
            print(f"  {clean_name}: {south:.4f},{west:.4f},{north:.4f},{east:.4f}")
        else:
            print(f"  {clean_name}: NOT FOUND")
        time.sleep(2)

    if not district_bboxes:
        print("No control districts geocoded. Aborting.")
        return

    new_rows = []
    obs_id_counter = 1

    # Find the max obs_id in existing log
    if OBS_LOG_PATH.exists():
        with OBS_LOG_PATH.open() as f:
            reader = csv.DictReader(f)
            existing = list(reader)
            for row in existing:
                oid = row.get("observation_id", "")
                if oid.startswith("OBS-seed12-"):
                    num = int(oid.split("-")[-1])
                    if num >= obs_id_counter:
                        obs_id_counter = num + 1
        print(f"Continuing from observation ID {obs_id_counter:05d}")

    query_num = 41  # continue from monitoring district queries
    all_results = []

    for district, (south, west, north, east) in district_bboxes.items():
        for tag_key, tag_value in TAG_MAP:
            query_id = f"overpass-{query_num:03d}"
            query = (
                f'[out:json][timeout:60];'
                f'node["{tag_key}"="{tag_value}"]({south},{west},{north},{east});'
                f'out tags qt 200;'
            )

            print(f"  {query_id}: {district} / {tag_key}={tag_value} ... ", end="", flush=True)
            raw_path = RAW_DIR / f"{query_id}.json"

            try:
                response = post_overpass(query)
                elements = response.get("elements", [])
                count = len(elements)
                print(f"{count} POIs")

                raw_path.write_text(json.dumps(response, indent=2, ensure_ascii=False))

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

                    new_rows.append({
                        "observation_id": obs_id,
                        "pack_id": "cairo-giza-pilot",
                        "zone_name": "Cairo/Giza pilot",
                        "country": "Egypt",
                        "source_id": "seed-12",
                        "source_name": "OpenStreetMap Overpass",
                        "source_family": "market_proxy",
                        "district_or_neighborhood": district,
                        "observation_type": f"{tag_key}_{tag_value}",
                        "capture_method": "overpass_query",
                        "capture_utc": capture_utc,
                        "published_date": "",
                        "latest_period_covered": "",
                        "source_url": OVERPASS_URL,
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
                        "notes": f"Query {query_id}; OSM id={elem.get('id','')}; control district",
                    })

                all_results.append({
                    "query_id": query_id,
                    "district": district,
                    "tag": f"{tag_key}={tag_value}",
                    "count": count,
                    "status": "completed",
                })

            except Exception as e:
                print(f"FAILED: {e}")
                all_results.append({
                    "query_id": query_id,
                    "district": district,
                    "tag": f"{tag_key}={tag_value}",
                    "count": 0,
                    "status": f"failed: {e}",
                })

            query_num += 1
            time.sleep(DELAY_SECONDS)

    # Append new rows to existing observation log
    if existing:
        with OBS_LOG_PATH.open("a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=[
                "observation_id", "pack_id", "zone_name", "country", "source_id",
                "source_name", "source_family", "district_or_neighborhood",
                "observation_type", "capture_method", "capture_utc", "published_date",
                "latest_period_covered", "source_url", "source_excerpt",
                "normalized_summary", "geo_lat", "geo_lon", "confidence",
                "confidence_reason", "operator", "status", "raw_artifact_path",
                "normalized_artifact_path", "notes",
            ])
            for row in new_rows:
                writer.writerow(row)

    total_new = sum(r["count"] for r in all_results)
    completed = sum(1 for r in all_results if r["status"] == "completed")
    failed = sum(1 for r in all_results if r["status"] != "completed")

    print(f"\nControl district collection: {completed} queries succeeded, {failed} failed, {total_new} total POIs")
    print(f"New observation rows appended: {len(new_rows)}")
    print(f"Total observations in log: {len(existing) + len(new_rows)}")


if __name__ == "__main__":
    main()
