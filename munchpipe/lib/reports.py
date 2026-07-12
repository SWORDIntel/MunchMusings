"""Report generation: anomaly worksheet CSV + zone brief data sections."""

from __future__ import annotations

import csv
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .config import ZoneConfig
from .scoring import AnomalyScore, rank_scores
from .pbf import DistrictPBFResult
from .quality import DistrictQualityReport
from .timeseries import build_cuisine_timeseries
from .migration_signal import MigrationSignal

REPO = Path(__file__).resolve().parent.parent.parent

WORKSHEET_FIELDS = [
    "anomaly_id", "district", "base_score", "penalties", "total_penalty",
    "final_score", "label", "gate_summary",
]


def write_worksheet(
    zone: ZoneConfig,
    scores: list[AnomalyScore],
    quality_reports: dict[str, DistrictQualityReport],
    pbf_results: dict[str, DistrictPBFResult],
    enrichments: dict[str, dict[str, Any]],
    out_path: Path | None = None,
) -> Path:
    """Write the anomaly review worksheet CSV with proper quoting."""
    if out_path is None:
        out_path = REPO / "artifacts" / zone.zone_id / "pipeline" / "anomaly-worksheet.csv"
    out_path.parent.mkdir(parents=True, exist_ok=True)

    ranked = rank_scores(scores)
    rows = []
    for score in ranked:
        if not score.is_candidate:
            continue
        district = score.district_name
        qr = quality_reports.get(district)
        pbf = pbf_results.get(district)
        enr = enrichments.get(district, {})

        # Build detailed fields
        penalties_str = "; ".join(f"{k}={v}" for k, v in score.penalties.items())

        # Confound notes from gate results
        confound_notes = "; ".join(
            g.message for g in (qr.gate_results if qr else []) if not g.passed
        )

        # Counterevidence from gate results that passed
        counterevidence = "; ".join(
            g.message for g in (qr.gate_results if qr else []) if g.passed
        )

        # Key stats
        total_pois = pbf.total_food_pois if pbf else 0
        post_baseline = pbf.post_baseline if pbf else 0
        spike_2024 = pbf.by_year.get("2024", 0) if pbf else 0

        rows.append({
            "anomaly_id": score.anomaly_id or "",
            "district": district,
            "base_score": score.base_score,
            "confound_penalty": penalties_str,
            "total_penalty": score.total_penalty,
            "final_score": score.final_score,
            "label": score.label,
            "total_food_pois": total_pois,
            "post_baseline_pois": post_baseline,
            "spike_2024": spike_2024,
            "top_cuisine": pbf.by_cuisine and list(pbf.by_cuisine.keys())[0] or "",
            "top_cuisine_count": pbf.by_cuisine and list(pbf.by_cuisine.values())[0] or 0,
            "cuisine_breakdown": "; ".join(f"{k}={v}" for k, v in (pbf.by_cuisine or {}).items()),
            "confound_notes": confound_notes,
            "counterevidence": counterevidence,
            "gate_summary": score.gate_summary,
        })

    with out_path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys() if rows else WORKSHEET_FIELDS, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        writer.writerows(rows)

    print(f"  Worksheet: {out_path} ({len(rows)} rows)")
    return out_path


def generate_brief_sections(
    zone: ZoneConfig,
    scores: list[AnomalyScore],
    quality_reports: dict[str, DistrictQualityReport],
    pbf_results: dict[str, DistrictPBFResult],
    enrichments: dict[str, dict[str, Any]],
) -> str:
    """Generate the data-driven sections of the zone brief as markdown."""
    ranked = rank_scores(scores)
    candidates = [s for s in ranked if s.is_candidate]

    lines = []
    lines.append("## Pipeline-Generated Scores\n")

    # Score table
    lines.append("| ID | District | Score | Label | 2024 Spike | Total POIs | Key Gates |")
    lines.append("|---|---|---|---|---|---|---|")
    for s in candidates:
        pbf = pbf_results.get(s.district_name)
        spike = pbf.by_year.get("2024", 0) if pbf else 0
        total = pbf.total_food_pois if pbf else 0
        qr = quality_reports.get(s.district_name)
        failed = sum(1 for g in (qr.gate_results if qr else []) if not g.passed)
        gates_str = f"{failed} failed" if failed else "all passed"
        lines.append(
            f"| {s.anomaly_id or '-'} | {s.district_name} | {s.final_score} | {s.label} | "
            f"{spike} | {total} | {gates_str} |"
        )
    lines.append("")

    # Per-district details
    lines.append("### Per-District Quality Gate Details\n")
    for s in candidates:
        qr = quality_reports.get(s.district_name)
        if not qr:
            continue
        lines.append(f"#### {s.district_name} (score {s.final_score}, {s.label})\n")
        for g in qr.gate_results:
            icon = "PASS" if g.passed else "FAIL"
            lines.append(f"- **{g.gate_name}** [{g.severity}]: {icon} — {g.message}")
        lines.append(f"- **Penalties**: {s.total_penalty} ({'; '.join(f'{k}={v}' for k, v in s.penalties.items())})")
        lines.append("")

    # Mapper profiles summary
    lines.append("### Mapper Profiles\n")
    for s in candidates:
        enr = enrichments.get(s.district_name, {})
        profiles = enr.get("mapper_profiles", {})
        if not profiles:
            continue
        lines.append(f"#### {s.district_name}\n")
        for uid, p in profiles.items():
            lines.append(
                f"- **{p['username']}** (uid={uid}): {p['classification']} — "
                f"{p['classification_reason']} ({p['years_experience']}yr exp, "
                f"{p.get('zone_area_changesets', p.get('egypt_area_changesets', 0))}/{p['total_changesets_fetched']} zone)"
            )
        lines.append("")

    # Contributor overlap
    lines.append("### Contributor Overlap Analysis\n")
    for s in candidates:
        enr = enrichments.get(s.district_name, {})
        contributors = enr.get("contributors_by_year", {})
        if not contributors:
            continue
        lines.append(f"#### {s.district_name}\n")
        users_2020 = set(contributors.get("2020", []))
        users_2024 = set(contributors.get("2024", []))
        overlap = users_2020 & users_2024
        new_2024 = users_2024 - users_2020
        lines.append(f"- 2020 contributors: {len(users_2020)} — {sorted(users_2020)}")
        lines.append(f"- 2024 contributors: {len(users_2024)} — {sorted(users_2024)}")
        lines.append(f"- Overlap: {len(overlap)} shared, {len(new_2024)} new")
        lines.append("")

    return "\n".join(lines)


def generate_cuisine_section(
    zone: ZoneConfig,
    pbf_results: dict[str, DistrictPBFResult],
) -> str:
    """Generate cuisine breakdown section for the zone brief."""
    lines = []
    lines.append("## Cuisine Distribution Analysis\n")

    for name, pbf in pbf_results.items():
        if not pbf.by_cuisine:
            continue
        lines.append(f"### {name}\n")
        lines.append("| Cuisine | Count | Share |")
        lines.append("|---|---|---|")
        total = sum(pbf.by_cuisine.values())
        for cuisine, count in pbf.by_cuisine.items():
            share = count / total * 100 if total else 0
            lines.append(f"| {cuisine} | {count} | {share:.1f}% |")
        lines.append("")

        # Time-series summary
        ts = build_cuisine_timeseries(pbf, zone.baseline_event_date)
        if ts.spikes:
            lines.append("**Cuisine Spike Detection:**\n")
            for spike in ts.spikes[:5]:  # Top 5
                icon = "SPIKE" if spike.is_spike else "stable"
                lines.append(f"- {spike.cuisine}: {icon} (z={spike.z_score:.2f}, {spike.post_baseline_count} post-baseline)")
            lines.append("")

        if ts.mix_comparison:
            lines.append("**Cuisine Mix Shift (pre vs post baseline):**\n")
            for cuisine, shift in ts.mix_comparison.largest_shifts[:5]:
                direction = "+" if shift > 0 else ""
                lines.append(f"- {cuisine}: {direction}{shift:.1%}")
            lines.append("")

    return "\n".join(lines)


def generate_migration_signal_section(
    zone: ZoneConfig,
    migration_signals: list[MigrationSignal],
) -> str:
    """Generate migration signal assessment section for the zone brief."""
    lines = []
    lines.append("## Migration Signal Assessment\n")
    lines.append(f"Baseline event: {zone.baseline_event_label} ({zone.baseline_event_date})\n")

    if not migration_signals:
        lines.append("No migration signals assessed.\n")
        return "\n".join(lines)

    # Summary table
    lines.append("| District | Reliable | Target Cuisine | POIs | Spike (z) | Correlation (r) | Signal | Confidence |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for sig in migration_signals:
        reliable = "YES" if sig.reliable else "NO"
        lines.append(
            f"| {sig.district_name} | {reliable} | {sig.target_cuisine} | "
            f"{sig.target_cuisine_pois} | {sig.cuisine_spike_z:.2f} | "
            f"{sig.displacement_correlation:.2f} | {sig.signal_strength} | {sig.confidence:.2f} |"
        )
    lines.append("")

    # Per-district assessments
    lines.append("### Per-District Assessments\n")
    for sig in migration_signals:
        lines.append(f"#### {sig.district_name}\n")
        lines.append(f"- {sig.assessment}")
        if sig.per_capita:
            lines.append(f"- Per-capita: {sig.per_capita.target_cuisine_per_1k:.4f} target-cuisine POIs per 1k population")
        lines.append("")

    return "\n".join(lines)


def generate_cross_validation_section(
    zone: ZoneConfig,
    cross_validation_results: dict[str, dict[str, Any]],
) -> str:
    """Generate cross-validation summary section for the zone brief."""
    lines = []
    lines.append("## Cross-Validation Summary (OSM vs Google Places)\n")

    if not cross_validation_results:
        lines.append("No cross-validation data available.\n")
        return "\n".join(lines)

    lines.append("| District | OSM Count | Google Count | Divergence | Status |")
    lines.append("|---|---|---|---|---|")
    for name, cv in cross_validation_results.items():
        if cv.get("error"):
            lines.append(f"| {name} | - | - | - | ERROR: {cv['error']} |")
            continue
        osm = cv.get("osm_poi_count", 0)
        google = cv.get("google_poi_count", 0)
        div = cv.get("divergence_pct", 0)
        status = "PASS" if div <= zone.quality_gates.cross_source_divergence_pct else "FAIL"
        lines.append(f"| {name} | {osm} | {google} | {div:.1f}% | {status} |")
    lines.append("")

    return "\n".join(lines)


def write_pipeline_json(
    zone: ZoneConfig,
    scores: list[AnomalyScore],
    quality_reports: dict[str, DistrictQualityReport],
    pbf_results: dict[str, DistrictPBFResult],
    enrichments: dict[str, dict[str, Any]],
    out_dir: Path | None = None,
) -> Path:
    """Write all pipeline results as a single JSON for auditability."""
    if out_dir is None:
        out_dir = REPO / "artifacts" / zone.zone_id / "pipeline"
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = {
        "zone_id": zone.zone_id,
        "zone_name": zone.zone_name,
        "scores": [s.to_dict() for s in rank_scores(scores)],
        "districts": {},
    }

    for name, pbf in pbf_results.items():
        summary["districts"][name] = {
            "total_nodes": pbf.total_nodes,
            "total_ways": pbf.total_ways,
            "total_relations": pbf.total_relations,
            "total_food_pois": pbf.total_food_pois,
            "by_year": pbf.by_year,
            "by_tag": pbf.by_tag,
            "by_cuisine": pbf.by_cuisine,
            "named_pois_count": len(pbf.named_pois),
            "post_baseline": pbf.post_baseline,
            "food_pois_per_1k_nodes": round(pbf.food_pois_per_1k_nodes, 2),
            "enrichment": enrichments.get(name, {}),
            "quality_gates": [
                {
                    "gate": g.gate_name,
                    "passed": g.passed,
                    "severity": g.severity,
                    "message": g.message,
                }
                for g in (quality_reports.get(name, DistrictQualityReport(name)).gate_results)
            ],
        }

    out_path = out_dir / "pipeline-results.json"
    out_path.write_text(json.dumps(summary, indent=2, default=str))
    print(f"  Pipeline JSON: {out_path}")
    return out_path
