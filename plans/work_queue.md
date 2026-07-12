# Work Queue

_Generated: 2026-07-07T15:30:00Z._

## Purpose
- Keep milestone, recent-accounting, verification, pipeline, and external-execution tasks in one operator queue.
- Treat `EXT-*` rows as the primary staged-external action surface and `ACC-RA-*` rows as the recency/accounting lane.
- Treat `PIPE-*` rows as the zone analysis pipeline lane.

## Snapshot
- blocked: 3
- completed: 34
- pending: 1

## Completed Tasks
- `ACC-003` | completed | Egypt | Event timeline created with 4 baseline event rows anchored to 2023-04-15 Sudan conflict.
- `ACC-004` | completed | Egypt | District watchlist frozen: 6 monitoring districts + 4 control districts scored and paired.
- `ACC-005` | completed | Egypt | First anomaly row (EGY-A-001) scored at 79 (Correlated) for Giza/Faisal bakery density.
- `ACC-006` | completed | Israel | Israel baseline event rows completed.
- `VER-001` | completed | Global | Verification tracker closed.
- `VER-002` | completed | Global | Macro-price rows verified.
- `VER-003` | completed | Global | Humanitarian-feed rows verified.
- `VER-004` | completed | Israel | Market-monitor row verified.
- `EXT-012` | completed | seed-12 | Overpass OSM collection: 40/40 queries succeeded, 1632 POIs captured across 8 Cairo/Giza districts.
- `EXT-017` | completed | seed-17 | Overpass Turbo shares seed-12 query seeds; collection completed.
- `EXT-020` | completed | seed-20 | Google Trends explore page captured (1MB HTML). Full export requires interactive browser session.
- `EXT-013` | completed | seed-13 | Google Maps billing guidance page captured (190KB HTML).
- `PIPE-001` | completed | munchpipe | munchpipe package built: config-driven zone analysis with PBF extraction, changeset enrichment, 6 quality gates, deterministic scoring, report generation.
- `PIPE-002` | completed | munchpipe | Cairo/Giza zone config created: 6 candidates + 4 controls, 5 food tags, Sudanese cuisine keywords, scoring rubric.
- `PIPE-003` | completed | munchpipe | Pipeline tests written: 29 tests covering config, PBF parsing, mapper classification, quality gates, scoring. All 103 repo tests passing.
- `PIPE-004` | completed | munchpipe | Cairo/Giza validation run: 128 food POIs in Imbaba, all 6 quality gates fired, score 68 (Tentative). Results match Phase 8 manual findings.
- `PIPE-005` | completed | munchpipe | Israel zone config created (7 candidates + 4 controls, 7 food tags, Palestinian cuisine keywords). Pipeline run on Tel Aviv Center: 949 food POIs, 256 in 2024, score 76 (Tentative). 18.3x control differential, 8 keyword matches, 20 new contributors.
- `PIPE-006` | completed | munchpipe | Two new quality gates added: overpass_freshness (gate 7) and pbf_overpass_divergence (gate 8). 6 new tests, 109 total passing. Wired into run_zone.py via --check-freshness flag.
- `PIPE-007` | completed | munchpipe | Cairo/Giza zone brief v2 assembled at artifacts/cairo-giza-pilot/zone-brief-v2.md, incorporating pipeline scores, quality gate results, mapper profiles, and contributor overlap.
- `PIPE-008` | completed | munchpipe | Full Israel pipeline run on all 11 districts (37 min). Tel Aviv Center: 949 POIs, 256 in 2024, score 76 (Tentative), 18.3x control differential, 8 keyword matches. West Jerusalem: score 73. 3 districts had Overpass 504 timeouts.
- `PIPE-010` | completed | munchpipe | Israel zone brief v1 assembled at artifacts/israel-pilot/zone-brief-v1.md, incorporating pipeline scores, quality gate results, mapper profiles, contributor overlap, and known limitations.
- `PIPE-011` | completed | munchpipe | Mapper classification fixed: renamed egypt_area_changesets to zone_area_changesets, added zone_bbox parameter to get_mapper_profile and classify_mapper, computes zone bbox from all district bboxes. 109 tests pass. User cache cleared for re-classification.
- `PIPE-009` | completed | munchpipe | Israel pipeline re-run with --check-freshness: 9/11 districts validated, PBF vs Overpass divergence 0-1.7% (all pass). Ashdod and Netanya hit 429 rate limits for freshness check.
- `PIPE-012` | completed | munchpipe | Full Israel pipeline re-run with fixed zone-specific mapper classification. Dramatic improvement: most Israeli mappers now correctly classified as local (Ofir Shtorch 100%, Dan Marcus 68%, Ynhockey 91%, Meldwin 97% with survey). Scores unchanged. 3 districts still have Overpass timeouts (South Tel Aviv, Haifa, Modiin).
- `PIPE-013` | completed | munchpipe | Added aggressive Overpass retry (4 endpoints, exponential backoff, 5 retries each) and SSH tunnel fallback via 5 remote servers from .env. Full Israel re-run: all 11 districts succeeded with enrichment. South Tel Aviv, Haifa, Modiin now have mapper profiles. All 11 freshness checks pass (0-2% divergence). No SSH tunnel needed — retry logic sufficient.
- `PIPE-014` | completed | munchpipe | Google Places cross-validation module built (`lib/google_places.py`): tiled circular Nearby Search (v1 API), dedup by place ID, pagination, retries. Integrated into `run_zone.py` via `--cross-validate` flag. Results persisted to `cross-validation.json`.
- `PIPE-015` | completed | munchpipe | Gate 9 (`cross_source_divergence`) added to quality.py: flags districts where OSM vs Google Places POI count diverges >50%. Penalty -3. 5 new tests, 114 total passing. Both zone configs updated with `cross_source_divergence_pct` threshold and penalty.
- `PIPE-016` | completed | munchpipe | Cross-validation run on both zones. Israel: 8/11 districts FAIL gate 9 (only Haifa 16.6% and Bat Yam 17.5% pass). Cairo: 9/10 districts FAIL (only Imbaba 22.7% passes). Cairo OSM coverage is critically sparse — Google finds 5-20x more POIs in most districts. Scores updated: Israel top score Haifa 76, Cairo top score Imbaba 68.

## Active Tasks
- `EXT-011` | blocked | seed-11 | Configure a bounded API key, quota limits, and field masks before live collection.
- `EXT-018` | blocked | seed-18 | Deliveroo UAE page returns HTTP 404; URL may have changed. Find current URL and retry.
- `EXT-019` | blocked | seed-19 | Spinneys UAE page returns HTTP 403; site blocks automated requests. Use browser capture.
- `ACC-RA-002` | pending | seed-02 | Follow the IOM Crisis Response Plan 2026 for returnee tracking (3M+) and IDP baseline update (10M+).
- `ACC-RA-003` | pending | seed-03 | Keep following the UNHCR document index and promote the newest matching detail page when a later publication appears.
- `ACC-RA-004` | pending | seed-04 | Watch the ACAPS Lebanon country page and archive index for the next dated update or crisis note.
- `ACC-RA-005` | pending | seed-05 | Track the rolling OCHA situation-reports index for the next Gaza humanitarian response update.
- `ACC-RA-006` | pending | seed-06 | Keep collecting the IPC Gaza snapshot archive page or fallback PDF when direct requests remain blocked.
- `ACC-RA-021` | pending | seed-21 | Refresh after the next monthly FPMA bulletin posts.
- `ACC-RA-029` | pending | seed-29 | Monitor the UNCTAD maritime insights theme page and its linked data-centre metadata pages for fresher updates.
- `ACC-RA-033` | pending | seed-33 | Track the Ashdod financial-information hub and the newest linked presentation to capture future releases.
- `ACC-RA-034` | pending | seed-34 | Keep discovering the latest monthly report from the IAA archive and use PDF headers as the release timestamp.

## Rerun
- `python bootstrap.py --verification-sprint` refreshes queue-derived lanes, staged contract metadata, and summary artifacts.
- `python -m munchpipe.run_zone cairo-giza --skip-download` refreshes pipeline outputs for the Cairo/Giza zone.
- `python -m munchpipe.run_zone israel-pilot --skip-download` refreshes pipeline outputs for the Israel zone.
- `python -m munchpipe.run_zone israel-pilot --skip-download --check-freshness` runs with Overpass cross-validation.
- `python -m munchpipe.run_zone israel-pilot --skip-download --cross-validate --check-freshness` runs with both Overpass and Google Places cross-validation.
- `python -m munchpipe.run_zone cairo-giza --skip-download --cross-validate` runs Cairo/Giza with Google Places cross-validation.
- `python scripts/validate_cuisine_classification.py --zone cairo-giza --sample-size 50` samples POIs for cuisine classification ground truth validation.
- `python scripts/validate_cuisine_classification.py --evaluate artifacts/cairo-giza/cuisine-validation-sample.csv` evaluates classification accuracy after manual labeling.
