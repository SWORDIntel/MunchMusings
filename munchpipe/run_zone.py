#!/usr/bin/env python3
"""MunchPipe: config-driven OSINT zone analysis pipeline.

Usage:
    python -m munchpipe.run_zone cairo-giza
    python -m munchpipe.run_zone cairo-giza --skip-download
    python -m munchpipe.run_zone cairo-giza --district Imbaba
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from .lib.config import load_zone, ZoneConfig, District
from .lib.pbf import analyze_zone_pbf, DistrictPBFResult
from .lib.osm_api import OSMApiClient, enrich_district_changesets
from .lib.quality import run_quality_gates, DistrictQualityReport
from .lib.scoring import score_district, rank_scores, AnomalyScore
from .lib.reports import write_worksheet, generate_brief_sections, write_pipeline_json
from .lib.google_places import cross_validate_district, PlacesResult

REPO = Path(__file__).resolve().parent.parent


def download_pbf(zone: ZoneConfig, force: bool = False) -> bool:
    """Download the zone PBF via aria2c if not present."""
    pbf_path = zone.pbf_abs_path
    if pbf_path.exists() and pbf_path.stat().st_size > 10_000_000 and not force:
        print(f"  PBF exists: {pbf_path} ({pbf_path.stat().st_size / 1e6:.1f} MB)")
        return True

    pbf_path.parent.mkdir(parents=True, exist_ok=True)
    print(f"  Downloading {zone.pbf_url} via aria2c ...")
    try:
        result = subprocess.run(
            [
                "aria2c", "-x", "8", "-s", "8",
                "-d", str(pbf_path.parent),
                "-o", pbf_path.name,
                zone.pbf_url,
                "--user-agent=MunchMusings-Research-Bot/0.1",
            ],
            timeout=600,
        )
        if result.returncode == 0:
            print(f"  Downloaded: {pbf_path} ({pbf_path.stat().st_size / 1e6:.1f} MB)")
            return True
        else:
            print(f"  aria2c failed with code {result.returncode}")
            return False
    except FileNotFoundError:
        print("  aria2c not found, falling back to wget ...")
        result = subprocess.run(
            ["wget", "-O", str(pbf_path), zone.pbf_url],
            timeout=600,
        )
        return result.returncode == 0
    except Exception as exc:
        print(f"  Download failed: {exc}")
        return False


def run_zone(zone_name: str, skip_download: bool = False, district_filter: str | None = None, check_freshness: bool = False, cross_validate: bool = False) -> None:
    """Run the full pipeline for a zone."""
    start_time = time.time()

    # Load config
    config_path = REPO / "munchpipe" / "config" / "zones" / f"{zone_name}.json"
    if not config_path.exists():
        print(f"ERROR: Zone config not found: {config_path}")
        sys.exit(1)

    zone = load_zone(config_path)
    print(f"\nZone: {zone.zone_name} ({zone.zone_id})")
    print(f"Districts: {len(zone.candidates)} candidates, {len(zone.controls)} controls")
    print(f"Baseline event: {zone.baseline_event_label} ({zone.baseline_event_date})")
    print(f"Tags: {zone.tags}")
    print()

    # Step 1: Download PBF
    if not skip_download:
        print("=== Step 1: PBF Download ===")
        if not download_pbf(zone):
            print("  PBF download failed, aborting.")
            sys.exit(1)
    else:
        print("=== Step 1: PBF Download (skipped) ===")
        if not zone.pbf_abs_path.exists():
            print(f"  ERROR: PBF not found at {zone.pbf_abs_path}")
            sys.exit(1)

    # Step 2: PBF Analysis
    print("\n=== Step 2: PBF Analysis (osmium) ===")
    districts_to_analyze = zone.districts
    if district_filter:
        districts_to_analyze = [d for d in zone.districts if d.name == district_filter]
        if not districts_to_analyze:
            print(f"  District '{district_filter}' not found in zone config")
            sys.exit(1)

    pbf_results = analyze_zone_pbf(zone)

    # Step 2b: Overpass Freshness Check (optional)
    overpass_counts: dict[str, int] = {}
    if check_freshness:
        print("\n=== Step 2b: Overpass Freshness Check ===")
        from .lib.osm_api import overpass_fetch_changeset_ids
        for di, district in enumerate(districts_to_analyze):
            if di > 0:
                time.sleep(3)  # Avoid 429 rate limiting
            try:
                osm_to_cs = overpass_fetch_changeset_ids(
                    district.south, district.west, district.north, district.east,
                    zone.tags,
                )
                overpass_counts[district.name] = len(osm_to_cs)
                pbf_count = pbf_results.get(district.name, None)
                pbf_n = pbf_count.total_food_pois if pbf_count else 0
                print(f"  {district.name}: PBF={pbf_n}, Overpass={len(osm_to_cs)}")
            except Exception as exc:
                print(f"  {district.name}: Overpass check failed — {exc}")

    # Step 3: Changeset Enrichment
    print("\n=== Step 3: Changeset Enrichment (OSM API) ===")
    cache_dir = REPO / "munchpipe" / "cache"
    client = OSMApiClient(cache_dir=cache_dir)

    enrichments = {}
    for district in districts_to_analyze:
        result = pbf_results.get(district.name)
        if not result or result.total_food_pois == 0:
            enrichments[district.name] = {"contributors_by_year": {}, "mapper_profiles": {}}
            continue
        print(f"  {district.name}:")
        enrichment = enrich_district_changesets(result, client, district=district, zone=zone)
        enrichments[district.name] = enrichment

    # Step 3b: Google Places Cross-Validation (optional, before quality gates)
    cross_validation_results: dict[str, PlacesResult] = {}
    if cross_validate:
        print("\n=== Step 3b: Google Places Cross-Validation ===")
        for district in districts_to_analyze:
            pbf_res = pbf_results.get(district.name)
            osm_count = pbf_res.total_food_pois if pbf_res else 0
            result = cross_validate_district(
                district.name,
                district.south, district.west, district.north, district.east,
                osm_poi_count=osm_count,
            )
            cross_validation_results[district.name] = result
            if result.error:
                print(f"  {district.name}: ERROR — {result.error}")
            else:
                print(f"  {district.name}: Google={result.google_poi_count}, OSM={osm_count}, divergence={result.divergence_pct:.1f}%")

    # Step 4: Quality Gates
    print("\n=== Step 4: Quality Gates ===")
    quality_reports = {}
    control_pbf_results = {
        d.name: pbf_results[d.name]
        for d in zone.controls
        if d.name in pbf_results
    }

    for district in districts_to_analyze:
        result = pbf_results.get(district.name)
        if not result:
            quality_reports[district.name] = DistrictQualityReport(district_name=district.name)
            continue
        enrichment = enrichments.get(district.name, {})
        cv_result = cross_validation_results.get(district.name)
        google_count = cv_result.google_poi_count if cv_result and not cv_result.error else None
        report = run_quality_gates(
            district, result, enrichment, zone,
            control_results=control_pbf_results if district.role == "candidate" else None,
            overpass_poi_count=overpass_counts.get(district.name),
            google_poi_count=google_count,
        )
        quality_reports[district.name] = report
        status = "PASS" if report.passed_all else "FAIL"
        print(f"  {district.name}: {status} — {len(report.penalties)} penalties, total {report.total_penalty}")

    # Step 5: Scoring
    print("\n=== Step 5: Scoring ===")
    scores = []
    for district in districts_to_analyze:
        qr = quality_reports.get(district.name, DistrictQualityReport(district_name=district.name))
        score = score_district(
            district_name=district.name,
            anomaly_id=district.anomaly_id,
            quality_report=qr,
            zone=zone,
            is_candidate=(district.role == "candidate"),
        )
        scores.append(score)
        print(f"  {district.name}: {score.final_score} {score.label} (penalty {score.total_penalty})")

    # Step 6: Reports
    print("\n=== Step 6: Report Generation ===")
    write_worksheet(zone, scores, quality_reports, pbf_results, enrichments)
    write_pipeline_json(zone, scores, quality_reports, pbf_results, enrichments)

    # Save cross-validation results if collected
    if cross_validation_results:
        cv_path = REPO / "artifacts" / zone.zone_id / "pipeline" / "cross-validation.json"
        cv_path.parent.mkdir(parents=True, exist_ok=True)
        cv_data = {}
        for name, result in cross_validation_results.items():
            cv_data[name] = {
                "google_poi_count": result.google_poi_count,
                "osm_poi_count": result.osm_poi_count,
                "divergence_pct": round(result.divergence_pct, 1),
                "error": result.error,
                "google_pois": [
                    {"id": p.get("id", ""), "name": p.get("displayName", {}).get("text", ""),
                     "lat": p.get("location", {}).get("latitude", 0),
                     "lon": p.get("location", {}).get("longitude", 0)}
                    for p in result.google_pois
                ],
            }
        cv_path.write_text(json.dumps(cv_data, indent=2, ensure_ascii=False))
        print(f"  Cross-validation: {cv_path}")

    brief_sections = generate_brief_sections(zone, scores, quality_reports, pbf_results, enrichments)
    brief_path = REPO / "artifacts" / zone.zone_id / "pipeline" / "brief-sections.md"
    brief_path.parent.mkdir(parents=True, exist_ok=True)
    brief_path.write_text(brief_sections)
    print(f"  Brief sections: {brief_path}")

    # Summary
    elapsed = time.time() - start_time
    print(f"\n{'='*60}")
    print(f"Pipeline complete in {elapsed:.1f}s")
    print(f"{'='*60}")
    ranked = rank_scores(scores)
    print(f"\nFinal Scores:")
    for s in ranked:
        if s.is_candidate:
            print(f"  {s.anomaly_id or '-':12s} {s.district_name:20s} {s.final_score:3d} {s.label}")

    print(f"\nNext: review {REPO / 'artifacts' / zone.zone_id / 'pipeline'}/")


def main():
    parser = argparse.ArgumentParser(description="MunchPipe zone analysis pipeline")
    parser.add_argument("zone", help="Zone config name (e.g. cairo-giza)")
    parser.add_argument("--skip-download", action="store_true", help="Skip PBF download")
    parser.add_argument("--district", help="Analyze only this district")
    parser.add_argument("--check-freshness", action="store_true", help="Run Overpass freshness check (gate 7+8)")
    parser.add_argument("--cross-validate", action="store_true", help="Cross-validate with Google Places API")
    args = parser.parse_args()

    run_zone(args.zone, skip_download=args.skip_download, district_filter=args.district, check_freshness=args.check_freshness, cross_validate=args.cross_validate)


if __name__ == "__main__":
    main()
