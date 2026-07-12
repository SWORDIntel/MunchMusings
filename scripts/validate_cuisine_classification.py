#!/usr/bin/env python3
"""Validate cuisine classification accuracy by sampling POIs for manual review.

Samples N random named POIs from each zone, outputs a CSV for manual labeling,
and (after labeling) computes classification accuracy metrics.

Usage:
    # Sample POIs for manual labeling
    python scripts/validate_cuisine_classification.py --zone cairo-giza --sample-size 50

    # After manual labeling, compute accuracy
    python scripts/validate_cuisine_classification.py --zone cairo-giza --evaluate labeled-sample.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from munchpipe.lib.config import load_zone
from munchpipe.lib.pbf import analyze_district_pbf
from munchpipe.lib.cuisine import CuisineClassifier


def sample_pois(zone_name: str, sample_size: int, out_path: Path) -> Path:
    """Sample random named POIs from a zone and write CSV for manual labeling.

    Args:
        zone_name: Zone config name (e.g., "cairo-giza").
        sample_size: Number of POIs to sample.
        out_path: Output CSV path.

    Returns:
        Path to the written CSV.
    """
    zone = load_zone(zone_name)
    classifier = CuisineClassifier(
        extra_keywords=zone.hypothesis_keywords if hasattr(zone, "hypothesis_keywords") else None
    )

    all_named_pois = []
    for district in zone.districts:
        try:
            result = analyze_district_pbf(zone, district, zone.pbf_abs_path.parent / "cache")
            for poi in result.named_pois:
                all_named_pois.append({
                    "district": district.name,
                    "osm_id": poi.osm_id,
                    "name": poi.name,
                    "shop": poi.shop,
                    "amenity": poi.amenity,
                    "cuisine_tag": poi.cuisine,
                    "classified_cuisine": poi.cuisine_classification,
                    "confidence": round(poi.cuisine_confidence, 2),
                    "match_reason": classifier.classify_poi(poi).match_reason,
                    "timestamp": poi.timestamp,
                    "manual_label": "",  # To be filled by reviewer
                })
        except Exception as e:
            print(f"  WARNING: Failed to analyze {district.name}: {e}")
            continue

    if not all_named_pois:
        print("  No named POIs found in zone.")
        return out_path

    # Sample
    sample = random.sample(all_named_pois, min(sample_size, len(all_named_pois)))

    # Write CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(sample[0].keys()), quoting=csv.QUOTE_ALL)
        writer.writeheader()
        writer.writerows(sample)

    print(f"  Sampled {len(sample)} POIs from {zone.zone_name} -> {out_path}")
    print(f"  Fill the 'manual_label' column with the correct cuisine, then run with --evaluate")
    return out_path


def evaluate_accuracy(labeled_path: Path) -> dict:
    """Compute classification accuracy from a labeled CSV.

    Args:
        labeled_path: Path to CSV with manual_label column filled.

    Returns:
        Dict with accuracy metrics.
    """
    with labeled_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    total = 0
    correct = 0
    confusion: dict[str, dict[str, int]] = {}
    mismatches = []

    for row in rows:
        manual = row.get("manual_label", "").strip().lower()
        classified = row.get("classified_cuisine", "").strip().lower()
        if not manual:
            continue

        total += 1
        if manual == classified:
            correct += 1
        else:
            mismatches.append({
                "name": row.get("name", ""),
                "classified": classified,
                "manual": manual,
                "confidence": row.get("confidence", ""),
            })

        # Confusion matrix
        if classified not in confusion:
            confusion[classified] = {}
        confusion[classified][manual] = confusion[classified].get(manual, 0) + 1

    accuracy = correct / total if total > 0 else 0.0

    # Per-class precision/recall
    per_class: dict[str, dict[str, float]] = {}
    all_labels = set()
    for row in rows:
        manual = row.get("manual_label", "").strip().lower()
        if manual:
            all_labels.add(manual)
        classified = row.get("classified_cuisine", "").strip().lower()
        all_labels.add(classified)

    for label in all_labels:
        tp = sum(1 for r in rows if r.get("manual_label", "").strip().lower() == label
                 and r.get("classified_cuisine", "").strip().lower() == label)
        fp = sum(1 for r in rows if r.get("manual_label", "").strip().lower() != label
                 and r.get("classified_cuisine", "").strip().lower() == label)
        fn = sum(1 for r in rows if r.get("manual_label", "").strip().lower() == label
                 and r.get("classified_cuisine", "").strip().lower() != label)

        precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0

        per_class[label] = {
            "precision": round(precision, 3),
            "recall": round(recall, 3),
            "f1": round(f1, 3),
            "tp": tp, "fp": fp, "fn": fn,
        }

    result = {
        "total_labeled": total,
        "correct": correct,
        "accuracy": round(accuracy, 3),
        "per_class": per_class,
        "confusion_matrix": confusion,
        "mismatches": mismatches[:20],  # First 20 for review
    }

    print(f"\n  Classification Accuracy: {accuracy:.1%} ({correct}/{total})")
    print(f"\n  Per-class metrics:")
    for label, metrics in sorted(per_class.items()):
        print(f"    {label}: P={metrics['precision']:.2f} R={metrics['recall']:.2f} F1={metrics['f1']:.2f}")

    if mismatches:
        print(f"\n  Top {min(20, len(mismatches))} mismatches:")
        for m in mismatches[:20]:
            print(f"    '{m['name']}' -> classified={m['classified']}, manual={m['manual']} (conf={m['confidence']})")

    return result


def main():
    parser = argparse.ArgumentParser(description="Validate cuisine classification accuracy")
    parser.add_argument("--zone", help="Zone config name (e.g., cairo-giza)")
    parser.add_argument("--sample-size", type=int, default=50, help="Number of POIs to sample")
    parser.add_argument("--evaluate", help="Path to labeled CSV for accuracy evaluation")
    parser.add_argument("--output", default=None, help="Output path for sample CSV")

    args = parser.parse_args()

    if args.evaluate:
        labeled_path = Path(args.evaluate)
        if not labeled_path.exists():
            print(f"ERROR: Labeled file not found: {labeled_path}")
            sys.exit(1)
        result = evaluate_accuracy(labeled_path)
        # Save metrics
        metrics_path = labeled_path.with_suffix(".metrics.json")
        metrics_path.write_text(json.dumps(result, indent=2))
        print(f"\n  Metrics saved: {metrics_path}")
    elif args.zone:
        out_path = Path(args.output) if args.output else REPO / "artifacts" / args.zone / "cuisine-validation-sample.csv"
        sample_pois(args.zone, args.sample_size, out_path)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
