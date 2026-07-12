# LLM Context Summary - 2026-07-06

## Status Overview
The repo now operates in two modes: source accounting (bootstrap.py) and zone analysis (munchpipe). The Cairo/Giza pilot has been validated end-to-end through both systems. The phase-based OSM scripts are superseded by the config-driven pipeline.

## Current Live State
- `munchpipe` package is built and tested (103 tests passing).
- `munchpipe/config/zones/cairo-giza.json` defines 6 candidate + 4 control districts.
- Pipeline validated against Cairo/Giza: 128 food POIs in Imbaba, 6 quality gates, score 68 (Tentative).
- `plans/work_queue.csv` has 3 blocked + 9 pending + 12 completed tasks.
- `plans/source_verification_sprint.csv` narrowed to `seed-25` and `seed-33`.
- `seed-33` remains the only tier-1 recency blocker (Ashdod port statistics).

## Two Operating Modes

### Source Accounting (bootstrap.py)
- `python bootstrap.py --recent-accounting` — refresh the source ledger.
- `python bootstrap.py --verification-sprint` — refresh verification tracker and work queue.
- `python bootstrap.py --collect-ready --max-runs <n>` — run collection for ready sources.

### Zone Analysis (munchpipe)
- `python -m munchpipe.run_zone cairo-giza --skip-download` — full zone analysis from local PBF.
- `python -m munchpipe.run_zone cairo-giza --district Imbaba` — single district.
- New zone: create `munchpipe/config/zones/<zone>.json` + run.

## Key Artifacts
- `munchpipe/` — pipeline package (config, lib, run_zone.py, cache).
- `munchpipe/config/zones/cairo-giza.json` — zone config schema.
- `artifacts/cairo-giza-pilot/pipeline/pipeline-results.json` — full pipeline audit JSON.
- `artifacts/cairo-giza-pilot/pipeline/anomaly-worksheet.csv` — scored anomaly rows.
- `artifacts/cairo-giza-pilot/pipeline/brief-sections.md` — data-driven brief sections.
- `artifacts/v0_1/anomaly-review-worksheet.csv` — historical manual worksheet (Phases 3-8).
- `artifacts/v0_1/zone-brief-cairo-giza-pilot.md` — historical manual zone brief.
- `plans/optimistic_improvement_roadmap.md` — current roadmap.
- `plans/work_queue.csv` + `plans/work_queue.md` — execution backlog.
- `plans/recent_accounting.csv` — source freshness ledger.

## Validation Results (Cairo/Giza)
- Imbaba: 118,682 nodes, 128 food POIs, 2024 spike 23, score 68 (Tentative).
- MustafaQasim 2020 campaign: 60.5% — correctly detected.
- BartemX: classified local (59% Egypt, survey) — matches Phase 8.
- Marsupium: classified remote (0 Egypt, imagery) — matches Phase 8.
- tanzwiese: classified remote (0 Egypt, imagery) — matches Phase 8.
- Keyword mismatch: 0 Sudanese keywords in 40 post-baseline POIs — matches Phase 8.
- Control differential: 1.2x vs New Cairo (19 POIs in 2024) — more conservative than Phase 8's tight-bbox comparison.

## Remaining Gaps
- `seed-33` Ashdod port recency blocker still open.
- Pipeline does not yet cover non-OSM sources (humanitarian, trade).
- Israel zone configs not yet created.
- Overpass freshness check and PBF vs Overpass cross-validation gate not yet implemented.
- Zone brief auto-assembly from pipeline outputs not yet wired.

## Immediate Next Actions
1. Create first Israel zone config and validate pipeline against it.
2. Assemble Cairo/Giza zone brief using pipeline-generated `brief-sections.md`.
3. Keep `seed-33` honest while waiting for newer Ashdod publication.
4. Add Overpass freshness check and PBF vs Overpass cross-validation gate.
