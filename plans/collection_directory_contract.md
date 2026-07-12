# Collection Directory Contract

## Root
- `artifacts/collection/`
- `artifacts/<zone>/pipeline/`

## Source Accounting Directories
### Required Subdirectories
- `raw/`
- `normalized/`

### Required Artifacts
- `source-adapter-registry.csv`
- `collection-run-manifest.csv`
- `district-collection-plan.csv`
- `places-query-seeds.csv`
- `overpass-query-seeds.csv`
- `evidence-capture-log.csv`
- `collection-pipeline-summary.md`

## Pipeline Directories
### Required Subdirectories
- `pbf/` — extracted district PBFs
- (output files are written directly to `artifacts/<zone>/pipeline/`)

### Required Artifacts
- `pipeline-results.json` — full audit JSON with scores, districts, quality gates, enrichments
- `anomaly-worksheet.csv` — scored anomaly rows with penalties and gate summaries
- `brief-sections.md` — data-driven markdown sections for zone brief assembly

### Cache Directory
- `munchpipe/cache/` — persistent JSON cache for OSM changesets and user profiles
- Survives across runs; delete to force re-fetch

## Raw Layer
- One directory per source ID.
- Store immutable captures only.
- Preserve the original file name whenever possible.

## Normalized Layer
- One normalized artifact per source ID or observation family.
- Use stable IDs and UTC timestamps.
- Avoid lossy field reduction when a source provides structured metadata.

## Evidence Layer
- Evidence rows belong in `evidence-capture-log.csv`.
- Each evidence row should point back to raw and normalized paths.
- Each evidence row should be traceable to a run manifest row.

## Naming Rules
- Use lowercase ASCII names.
- Prefer `seed-XX` source IDs.
- Use `YYYY-MM-DDTHH:MM:SSZ` for timestamps.
- Do not store hidden operator notes in raw filenames.
- District PBFs: `<district_lowercase>.osm.pbf` (spaces → underscores, slashes → underscores).
