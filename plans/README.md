# Plans

This folder turns the repo's strategy documents into accountable execution.

## Purpose
- Define agent roles, handoffs, and stop conditions.
- Keep a machine-readable work queue.
- Maintain a recent-accounting ledger that proves what has been checked, when, and against which source.
- Govern the `munchpipe` config-driven zone analysis pipeline.

## Two Operating Modes

### Source Accounting (bootstrap.py)
The original control plane for source freshness, verification sprints, and staged external collection. Still used for humanitarian baseline sources, trade statistics, and non-OSM collection.

### Zone Analysis (munchpipe)
The config-driven pipeline that replaces the phase-based OSM scripts. One command analyses all districts in a zone from a local PBF, enriches with OSM API changeset data, runs automated quality gates, scores anomalies, and generates reports.

```bash
python -m munchpipe.run_zone cairo-giza --skip-download
```

New zones require only a config file:
```bash
# 1. Create munchpipe/config/zones/<zone>.json
# 2. Run:
python -m munchpipe.run_zone <zone>
```

## Core Files
- `zone_brief_template.md`: fillable zone briefing structure.
- `review_decision_template.md`: operator decision record for approve/defer/downgrade/reject.
- `source_observation_log_template.csv`: normalized public-source observation log.
- `claim_register_template.csv`: claim registry with provenance and review state.
- `anomaly_card_template.csv`: anomaly scoring row for zone-level assessment.
- `agent_registry.md`: agent contracts and deliverables.
- `work_queue.csv`: execution backlog and dependencies.
- `work_queue.md`: human-readable queue summary for the active operator surface.
- `source_verification_findings.csv`: canonical analyst overlay for publication dates, coverage windows, and evidence links that should survive reruns.
- `source_verification_sprint.csv`: source-by-source verification sprint tracker for publication dates, coverage windows, and evidence links.
- `source_freshness_policy.md`: rules for `current`, `due_now`, `overdue`, `blocked`, and `manual_review`.
- `recent_accounting_schema.md`: field definitions for the recency ledger.
- `evidence_packet_template.json`: normalized review packet shape.
- `baseline_event_template.csv`: normalized humanitarian baseline rows.
- `zone_evidence_pack_template.json`: machine-readable skeleton for the briefing pack.
- `collection_runbook.md`: operating sequence for lawful public-source collection and zone analysis.
- `normalization_spec.md`: shared record shapes for raw-to-normalized conversion and pipeline outputs.
- `collection_directory_contract.md`: required directories and file naming rules for `artifacts/collection/` and `artifacts/<zone>/pipeline/`.
- `evidence_loop_crosswalk.md`: mapping from normalized outputs and pipeline results to anomaly cards and claims.
- `optimistic_improvement_roadmap.md`: current roadmap reflecting pipeline-built state.
- `llm_context_summary.md`: rolling context snapshot for LLM-assisted sessions.

## Historical Phase Plans
- `phase_01_egypt_baseline.md`: completed — baseline accounting superseded by pipeline.
- `phase_02_market_proxy.md`: completed — market-proxy collection superseded by pipeline.

## Pipeline Architecture

```
munchpipe/
  run_zone.py              # entrypoint: python -m munchpipe.run_zone <zone>
  config/zones/<zone>.json # zone config: districts, bboxes, controls, tags, keywords, scoring
  lib/
    config.py              # zone config loader + dataclasses
    pbf.py                 # osmium wrappers + OPL parser (custom Arabic-aware decoder)
    osm_api.py             # bulk changeset fetch + user profiles + disk cache + mapper classification + Overpass fallback
    quality.py             # 6 automated quality gates
    scoring.py             # deterministic scoring rubric
    reports.py             # worksheet CSV + brief sections + pipeline JSON
  cache/                   # persistent JSON cache for changesets + user profiles
```

### Pipeline Outputs (per zone run)
- `artifacts/<zone>/pipeline/pipeline-results.json` — full audit JSON
- `artifacts/<zone>/pipeline/anomaly-worksheet.csv` — scored anomaly rows
- `artifacts/<zone>/pipeline/brief-sections.md` — data-driven brief sections (paste into zone brief)
- `artifacts/<zone>/pipeline/pbf/<district>.osm.pbf` — extracted district PBFs

### Quality Gates (automated)
1. **bbox_sanity** — reject oversized bboxes (catches Shubra 1098 km² artifact)
2. **coverage_floor** — flag districts with too few nodes (catches Giza/Faisal 11-node case)
3. **campaign_dominance** — detect mapping campaigns where one contributor >50% per year
4. **keyword_mismatch** — check if post-baseline POI names contain hypothesis keywords
5. **control_differential** — verify candidate spike exceeds controls by threshold ratio
6. **mapper_types** — flag if all mappers are remote (no local ground-truth)

## Refresh Commands

```bash
# Source accounting ledger
python bootstrap.py --recent-accounting

# Verification sprint tracker
python bootstrap.py --verification-sprint

# Zone analysis pipeline
python -m munchpipe.run_zone cairo-giza --skip-download

# Run tests
python -m pytest tests/ -q
```

## Operating Rule
If a claim does not have a source row, access timestamp, publication date, and next action in this folder, it is not recent enough to treat as accounted for. If an anomaly does not have a pipeline-generated score and quality gate report, it is not briefing-grade.
