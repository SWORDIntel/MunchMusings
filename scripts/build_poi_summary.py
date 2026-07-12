#!/usr/bin/env python3
"""Build POI density summary by district/tag from Overpass observation log."""

import csv
import json
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone

REPO_ROOT = Path(__file__).resolve().parent.parent
OBS_LOG = REPO_ROOT / "artifacts" / "collection" / "source-observation-log.csv"
RAW_DIR = REPO_ROOT / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
SUMMARY_PATH = REPO_ROOT / "artifacts" / "v0_1" / "poi-density-summary.csv"
EVIDENCE_PACKET_DIR = REPO_ROOT / "artifacts" / "v0_1" / "evidence-packets"


def main() -> None:
    EVIDENCE_PACKET_DIR.mkdir(parents=True, exist_ok=True)

    # Read observation log
    with OBS_LOG.open() as f:
        reader = csv.DictReader(f)
        observations = list(reader)

    # Build density summary
    district_tag_counts = defaultdict(lambda: defaultdict(int))
    district_totals = defaultdict(int)
    tag_totals = defaultdict(int)

    for obs in observations:
        district = obs["district_or_neighborhood"]
        obs_type = obs["observation_type"]
        district_tag_counts[district][obs_type] += 1
        district_totals[district] += 1
        tag_totals[obs_type] += 1

    # Write density summary CSV
    tag_types = ["shop_bakery", "shop_convenience", "shop_supermarket", "amenity_cafe", "shop_confectionery"]
    header = "district,shop_bakery,shop_convenience,shop_supermarket,amenity_cafe,shop_confectionery,total_pois\n"

    with SUMMARY_PATH.open("w") as f:
        f.write(header)
        for district in sorted(district_tag_counts.keys()):
            counts = district_tag_counts[district]
            row = [
                district,
                str(counts.get("shop_bakery", 0)),
                str(counts.get("shop_convenience", 0)),
                str(counts.get("shop_supermarket", 0)),
                str(counts.get("amenity_cafe", 0)),
                str(counts.get("shop_confectionery", 0)),
                str(district_totals[district]),
            ]
            f.write(",".join(row) + "\n")

    print(f"POI density summary: {SUMMARY_PATH}")
    print(f"Total POIs: {len(observations)}")
    print("\nBy district:")
    for d in sorted(district_totals, key=district_totals.get, reverse=True):
        print(f"  {d}: {district_totals[d]}")
    print("\nBy tag:")
    for t in sorted(tag_totals, key=tag_totals.get, reverse=True):
        print(f"  {t}: {tag_totals[t]}")

    # Build evidence packets per district
    capture_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    for district in sorted(district_tag_counts.keys()):
        district_obs = [o for o in observations if o["district_or_neighborhood"] == district]
        if not district_obs:
            continue

        packet = {
            "pack_id": f"EGY-EP-{district.replace(' ', '_').replace('/', '_')}",
            "zone_name": "Cairo/Giza pilot",
            "country": "Egypt",
            "district": district,
            "source_id": "seed-12",
            "source_name": "OpenStreetMap Overpass",
            "capture_utc": capture_utc,
            "total_observations": len(district_obs),
            "tag_breakdown": {
                t: district_tag_counts[district].get(t, 0)
                for t in tag_types
            },
            "observations": [
                {
                    "observation_id": o["observation_id"],
                    "observation_type": o["observation_type"],
                    "normalized_summary": o["normalized_summary"],
                    "geo_lat": o["geo_lat"],
                    "geo_lon": o["geo_lon"],
                    "source_excerpt": o["source_excerpt"],
                }
                for o in district_obs[:50]  # cap at 50 per packet
            ],
            "evidence_path": str(SUMMARY_PATH),
            "raw_artifact_dir": str(RAW_DIR),
        }

        packet_path = EVIDENCE_PACKET_DIR / f"{packet['pack_id']}.json"
        packet_path.write_text(json.dumps(packet, indent=2, ensure_ascii=False))

    print(f"\nEvidence packets: {EVIDENCE_PACKET_DIR} ({len(district_tag_counts)} files)")


if __name__ == "__main__":
    main()
