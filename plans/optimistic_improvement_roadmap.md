# Improvement Roadmap

_Updated: 2026-07-06. Reflects munchpipe pipeline completion._

## Current State

The repo now has two complementary operating modes:

1. **Source Accounting** (`bootstrap.py`) — mature, handles source freshness, verification sprints, and staged external collection for humanitarian and trade sources.
2. **Zone Analysis** (`munchpipe`) — newly built, replaces the phase-based OSM scripts with a config-driven pipeline that runs PBF extraction, changeset enrichment, quality gates, scoring, and report generation in a single command.

The Cairo/Giza pilot zone has been validated end-to-end through both systems. The phase-based scripts (Phases 1-8) are preserved as historical artifacts but superseded by the pipeline.

## Operating Principles
- Keep lawful public-source collection as the boundary.
- PBF-first for OSM analysis; Overpass only for freshness checks and changeset ID fallback.
- Config-driven zone scaling: new zone = new JSON config + PBF download.
- Automated quality gates codify lessons from Phases 3-8.
- Deterministic scoring: same inputs produce same scores.
- Analyst prose in zone briefs remains manual; data sections are pipeline-generated.

## Completed Milestones

### Milestone A: Control Plane Verified ✅
Source ledger, verification sprint, and work queue are aligned. Only `seed-33` remains as a tier-1 recency blocker.

### Milestone B: Collection Loop Stable ✅
`bootstrap.py --collect-ready` and `scripts/run_operating_cycle.py` provide rerunnable collection with durable state.

### Milestone C: Zone Analysis Pipeline Built ✅
`munchpipe` package delivers config-driven zone analysis with 6 automated quality gates, deterministic scoring, and report generation. Validated against Cairo/Giza with 103 passing tests.

### Milestone D: Cairo/Giza Pilot Validated ✅
Pipeline results match Phase 8 manual findings on all key metrics: node counts, food POI counts, campaign detection, mapper classification, keyword mismatch. Score difference (68 vs 74) reflects more conservative automated penalties.

## Priority Order (Current Cycle)

### 1. Multi-Zone Scaling
The pipeline is designed for new zones via config. The next priority is proving this works.

Deliverables:
- Create zone configs for Israel pilot zones (Tel Aviv, Jerusalem corridor).
- Test PBF availability for Israel via Geofabrik.
- Run pipeline against a second zone and verify quality gates fire correctly.
- Document zone config authoring guide.

Success looks like:
- A second zone runs end-to-end with only a new JSON config.
- Quality gates catch zone-specific issues without code changes.

### 2. Source Accounting Maintenance
Keep the ledger honest for non-OSM sources that the pipeline does not cover.

Deliverables:
- Resolve `seed-33` Ashdod port recency blocker.
- Keep `ACC-RA-*` rows current for humanitarian sources.
- Sync `source_verification_findings.csv` with any new publication dates.

Success looks like:
- Tier-1 sources remain current or explicitly blocked with notes.
- The work queue reflects real due work, not stale entries.

### 3. Pipeline Enhancement
Iterate on pipeline capabilities based on validation findings.

Deliverables:
- Add Overpass freshness check (compare PBF timestamp vs latest OSM updates).
- Add PBF vs Overpass cross-validation gate (food POI count divergence).
- Improve control differential gate to use tight bboxes for controls (configurable).
- Add Mapillary coverage gate (when API token available).
- Add UNHCR population data integration for district-level context.

Success looks like:
- Quality gates catch more edge cases without manual intervention.
- The pipeline produces richer context for analyst review.

### 4. Decision-Grade Reporting
Connect pipeline outputs to the briefing template and review decision flow.

Deliverables:
- Auto-populate zone brief data sections from `brief-sections.md`.
- Auto-populate anomaly worksheet from `pipeline-results.json`.
- Integrate pipeline scores into the claim register.
- Produce a weekly operating picture from pipeline + ledger.

Success looks like:
- A zone brief can be assembled by pasting pipeline sections + writing analyst prose.
- Review decisions reference pipeline-generated scores and gate results.

### 5. Historical Phase Script Deprecation
Phase scripts remain in `scripts/` but are no longer the primary analysis path.

Deliverables:
- Add deprecation header to each `run_osint_phase*.py` script.
- Ensure all reusable logic has been migrated to `munchpipe/lib/`.
- Keep scripts as reference for edge cases not yet covered by the pipeline.

## Agent Roles (Updated)

### Agent 1: Source Accounting
Own the non-OSM source ledger and freshness work.

Immediate tasks:
- Keep `seed-33` honest.
- Refresh humanitarian source publication dates as new reports appear.
- Maintain `ACC-RA-*` queue rows.

### Agent 2: Zone Analysis Pipeline
Own the `munchpipe` package and zone configs.

Immediate tasks:
- Create Israel zone configs.
- Enhance quality gates based on new zone findings.
- Maintain pipeline tests and cache.

### Agent 3: Briefing Synthesis
Own the docs-to-operator translation and review decisions.

Immediate tasks:
- Assemble Cairo/Giza zone brief from pipeline outputs.
- Prepare review decision for EGY-A-005 using pipeline score.
- Keep roadmap and plans directory synchronized with actual repo state.

## Next Actions
1. Create first Israel zone config and run the pipeline against it.
2. Assemble the Cairo/Giza zone brief using pipeline-generated sections.
3. Keep `seed-33` as the only open recency blocker unless a newer Ashdod publication appears.
4. Add Overpass freshness check and PBF vs Overpass cross-validation gate.
