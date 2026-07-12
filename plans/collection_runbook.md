# Collection Runbook

## Purpose
Define the minimum operating sequence for lawful public-source collection and zone analysis.

## Two Operating Modes

### Mode 1: Source Accounting Collection (bootstrap.py)
For humanitarian baseline sources, trade statistics, and non-OSM collection.

### Mode 2: Zone Analysis Pipeline (munchpipe)
For OSM-based district analysis with quality gates, scoring, and report generation.

## Inputs
- `plans/recent_accounting.csv`
- `plans/work_queue.md`
- `plans/work_queue.csv`
- `plans/connector_readiness.csv`
- `plans/source_specs/*.json`
- `artifacts/collection/source-adapter-registry.csv`
- `artifacts/collection/collection-run-manifest.csv`
- `artifacts/collection/district-collection-plan.csv`
- `artifacts/collection/overpass-query-seeds.csv`
- `munchpipe/config/zones/<zone>.json`

## Source Accounting Run Sequence
1. Check source freshness, ownership, and active queue items.
2. Confirm the current district scope and control pairings.
3. Run `python bootstrap.py --collect-ready --max-runs <n>` against only the current `ready` rows.
4. Separate results into `completed` and `staged_external` paths before doing anything else.
5. For `completed` rows, confirm raw outputs in `artifacts/collection/raw/<source_id>/` and normalized outputs in `artifacts/collection/normalized/`.
6. For `staged_external` rows, start with `plans/work_queue.md` for the active summary, then use the matching `EXT-*` task in `plans/work_queue.csv` as the row-level operator action surface and the staged normalized/raw contracts as the execution surface.
7. Re-run `python bootstrap.py --verification-sprint` after external collection state changes; it refreshes recent accounting, finalizes completed external captures, and rebuilds the queue.
8. Feed verified observations into the briefing pack only after freshness, provenance, and any completed external captures are synced.

## Zone Analysis Run Sequence
1. Ensure the zone PBF exists (or let the pipeline download it via aria2c).
2. Run `python -m munchpipe.run_zone <zone> --skip-download` for cached PBF, or without `--skip-download` to fetch.
3. Pipeline executes automatically:
   - PBF extraction per district via osmium
   - Food POI extraction and OPL parsing
   - Overpass fallback for changeset IDs (if PBF has c0)
   - Bulk OSM API changeset fetch (100/req, disk-cached)
   - Mapper profile fetch and classification (local/remote/campaign)
   - 6 quality gates (bbox, coverage, campaign, keyword, control, mapper types)
   - Deterministic scoring with penalty accumulation
   - Report generation (worksheet CSV, brief sections, pipeline JSON)
4. Review outputs in `artifacts/<zone>/pipeline/`:
   - `pipeline-results.json` — full audit trail
   - `anomaly-worksheet.csv` — scored rows
   - `brief-sections.md` — paste into zone brief
5. Run `python -m pytest tests/ -q` to verify pipeline integrity.

## Adding a New Zone
1. Create `munchpipe/config/zones/<zone>.json` with:
   - Districts (candidates + controls) with bboxes
   - Food tags (shop/amenity key-value pairs)
   - Hypothesis keywords (e.g. cuisine indicators)
   - Scoring config (base score, penalties, labels)
   - Quality gate thresholds
   - PBF URL (Geofabrik or other)
2. Run `python -m munchpipe.run_zone <zone>` (downloads PBF on first run).
3. Review quality gate results and adjust config if needed.
4. Assemble zone brief from `brief-sections.md` + analyst prose.

## Staged External Procedure
1. Start with `plans/work_queue.md` to identify the active staged-external tasks.
2. Open the matching `EXT-*` task in `plans/work_queue.csv`.
3. Read the `next_action` on that `EXT-*` row first; it should tell you whether the task is credential-blocked, query-ready, manual-capture only, or browser-export only.
4. Use the same `EXT-*` row to confirm the staged `source_spec_path`, `request_method`, connector state, and any query context already surfaced into the queue.
5. Open the staged normalized artifact referenced by that `EXT-*` row in `artifacts/collection/normalized/<source_id>.json` when you need the full contract payload.
6. Use `plans/connector_readiness.csv` to confirm the synced connector state and any supporting notes.
7. Open the staged raw artifact in `artifacts/collection/raw/<source_id>/` when you need the exact request payload or capture surface.
8. Treat the staged raw artifact as the authoritative execution contract for that run.
9. Confirm the matching source spec in `plans/source_specs/` for path templates, extraction targets, quality checks, and operator steps.

## Collection Rules
- Do not collect without a source row and a manifest row.
- Do not normalize without preserving the raw capture path.
- Do not treat a staged request spec as a completed capture.
- Do not score any anomaly until the source is in the ledger or the pipeline has run.
- Do not overwrite raw captures.
- Do not delete phase scripts; they are historical reference.

## Stop Conditions
- A source URL changes materially.
- A source returns ambiguous publication dates.
- A district lacks a defensible control.
- Collection volume starts to outpace review capacity.
- A staged external row lacks enough contract detail to execute safely.
- A pipeline quality gate fires critical severity (bbox or coverage).

## Hand-Off
- Raw captures go to normalization.
- Normalized rows go to the evidence log.
- Evidence rows go to briefing assembly.
- Staged external rows go to operator execution first, then back through recent accounting and verification sprint refresh.
- Pipeline outputs go directly to briefing assembly (data sections) and review (scores + gates).
