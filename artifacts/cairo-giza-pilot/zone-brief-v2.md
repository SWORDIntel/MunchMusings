# Zone Brief: Cairo/Giza Pilot (Pipeline v2)

## Header
- `pack_id`: EGY-PACK-001
- `generated_utc`: 2026-07-07T00:00:00Z
- `zone_name`: Cairo/Giza pilot
- `country`: Egypt
- `review_window_start`: 2026-07-07
- `review_window_end`: 2026-07-14
- `analyst`: auto
- `reviewer`: pending
- `briefing_label`: Pipeline-validated with munchpipe (PBF + Overpass changeset enrichment + 6 quality gates)

## Executive Summary
- `assessment_label`: Tentative
- `bottom_line`: Pipeline validation confirms the Imbaba 2024 food POI spike (23 POIs) with full changeset enrichment. 6 quality gates fired: campaign dominance detected in 9 of 16 years, 0 Sudanese keyword matches in post-baseline POI names, control differential only 1.2x vs New Cairo (below 2.0x threshold). 2024 contributors are 6 new mappers with zero overlap to 2020 campaign contributors — organic growth not organized import. Score 68 (Tentative), down from Phase 8's 74 due to more conservative automated penalties.
- `confidence_reason`: Pipeline produces deterministic, auditable results from Geofabrik PBF with Overpass changeset fallback. All 103 tests pass. Mapper profiles fetched from OSM API with disk caching. However, single-source (OSM only), no Google Places cross-validation, and no district-level UNHCR population data.
- `main_driver`: Sudan conflict displacement (April 2023) as hypothesis; pipeline tests causal link via keyword matching and control differentials.
- `principal_limit`: Control differential gate fails — New Cairo (19 POIs in 2024) is closer to Imbaba (23) than expected. The wider config bboxes capture more POIs than Phase 8's tight bboxes, producing a more conservative but honest comparison. No Sudanese cuisine keywords found in any post-baseline POI names.
- `one_sentence_warning`: Pipeline confirms the temporal signal is real but the causal link to Sudanese migration is weak — 2024 spike is modern cafes mapped by 6 new contributors with no campaign overlap, and control differential is only 1.2x.

## Key Judgments
- `judgment_1`: Imbaba 2024 spike (23 POIs) is not a mapping campaign — top contributor tanzwiese at 43.5%, below the 50% campaign threshold. 6 distinct contributors with zero overlap to 2020's 7 contributors. This is organic mapping growth.
- `judgment_2`: The 2020 MustafaQasim campaign (60.5% of POIs, 23 POIs) is correctly detected by the campaign_dominance gate. MustafaQasim is classified as "campaign" (1% Egypt activity, Pakistan-based). This was a one-time organized import, not sustained local mapping.
- `judgment_3`: 0 Sudanese keyword matches in 40 post-baseline POI names — the keyword_mismatch gate fails, weakening the causal link to Sudanese displacement. 2024 POI names are modern cafes (Social Specialty Coffee, Granita Coffee, Coffee Berry, NOLA Cupcakes, Orangette, Pottery Cafe).
- `judgment_4`: Control differential gate fails — Imbaba's 23 POIs in 2024 is only 1.2x New Cairo's 19. This is below the 2.0x threshold. The wider config bboxes capture more context than Phase 8's tight bboxes, making this a more honest but less dramatic comparison.
- `judgment_support`: Pipeline-generated quality gates, mapper profiles, and contributor overlap analysis provide auditable evidence for each judgment.

## Zone Scope
- `districts_in_scope`: Imbaba, Nasr City, Ain Shams, Shubra El Kheima, Giza/Faisal, 6th of October (6 candidates)
- `control_districts`: Heliopolis, Dokki, New Cairo, Sheikh Zayed (4 controls)
- `population_or_market_context`: Cairo metropolitan area with significant Sudanese displaced population (500K+ per UNHCR estimates); diverse food-retail landscape.
- `operational_relevance`: Primary v0.1 pilot zone for migration-linked food proxy analysis.
- `exclusions`: Google Places API (seed-11) remains credential-blocked. Only OSM data used in pipeline.

## Source Health
- `current_sources`: seed-01 (UNHCR Egypt), seed-02 (IOM DTM Sudan), seed-12 (Overpass OSM), seed-26 (UNHCR Sudan Emergency), seed-21 (FAO FPMA), seed-25 (HDX Signals), seed-30 (SCA Navigation News)
- `due_now_sources`: seed-05 (OCHA OPT), seed-33 (Ashdod Port)
- `overdue_sources`: seed-29 (UNCTAD Maritime), seed-14 (Agthia — 404)
- `blocked_sources`: seed-11 (Google Places — needs credentials), seed-18 (Deliveroo — 404), seed-19 (Spinneys — 403)
- `source_quality_notes`: Pipeline uses Geofabrik Egypt PBF as primary data source with Overpass fallback for changeset IDs (Geofabrik strips changeset metadata). OSM API bulk changeset fetch (100/req) with disk caching. Mapper profiles fetched from OSM API user details + recent changesets.

## Baseline Events
- `event_id`: EGY-BL-001
- `event_date`: 2023-04-15
- `event_type`: armed_conflict_displacement
- `geography`: Sudan → Egypt
- `source_ref`: seed-01, seed-02, seed-26
- `brief_use`: Anchor event for all migration-linked anomaly hypotheses.

## Observed Signals
- `signal_id`: SIG-Pipeline-001
- `signal_type`: temporal_spike
- `district`: Imbaba
- `capture_date`: 2026-07-07
- `source_ref`: munchpipe (Geofabrik PBF + Overpass changeset fallback)
- `signal_summary`: 23 food POIs in 2024 (vs 38 in 2020, 3 in 2023, 9 in 2025). 6 distinct contributors, 0 overlap with 2020. Top contributor tanzwiese at 43.5% (below campaign threshold).
- `capture_method`: osmium PBF extraction + OPL parsing + Overpass changeset ID fallback + OSM API bulk changeset fetch

## Anomaly Cards
- `anomaly_id`: EGY-A-005
- `district`: Imbaba
- `nearest_baseline_event`: EGY-BL-002 (2023-04-15 Sudan conflict)
- `score`: 68
- `label`: Tentative
- `dominant_confound`: 0 Sudanese keyword matches in 40 post-baseline POI names. Control differential only 1.2x (New Cairo 19 vs Imbaba 23). Campaign dominance in 9 of 16 historical years (though not in 2024).
- `counterpoint`: 2024 spike is organic (6 new contributors, no campaign). BartemX is local (59% Egypt, survey source). Signal is real but causal link to Sudanese migration is weak — may reflect gentrification/cafe culture expansion.

## Claim Register
- `claim_id`: CLM-001
- `claim_text`: Sudanese displacement into Cairo/Giza has produced measurable food-retail density signals in reception districts.
- `evidence_links`: artifacts/cairo-giza-pilot/pipeline/pipeline-results.json; artifacts/cairo-giza-pilot/pipeline/anomaly-worksheet.csv; artifacts/cairo-giza-pilot/pipeline/brief-sections.md
- `support_level`: Tentative
- `review_state`: pending
- `publication_label`: Tentative

## Confounds And Limits
- `seasonality`: Ramadan timing may inflate bakery visibility; collection in July 2026 is outside Ramadan.
- `tourism_or_pilgrimage`: Not a significant factor for these districts.
- `inflation_or_fx`: Egyptian pound devaluation may drive demand shift toward lower-cost food retail.
- `platform_or_taxonomy_change`: Geofabrik PBF strips changeset IDs (c0); Overpass fallback used. OSM tagging quality varies by district. Pipeline uses wider bboxes than Phase 8 tight bboxes, capturing more context but reducing spike ratios.
- `other_limits`: Single-source (OSM only). No Google Places cross-validation. No district-level UNHCR population data. Campaign dominance detected in 9/16 years — Imbaba has a history of organized mapping events that complicates temporal analysis. Control differential gate uses all control districts' max 2024 count (New Cairo 19), not Phase 8's tight-bbox controls (Heliopolis 3, Dokki 1).

## Analyst Assessment
- `what_changed`: Pipeline validation (munchpipe) replaces manual phase-based analysis. Score adjusted from 74 (Phase 8) to 68 (pipeline) due to: (a) campaign dominance penalties in 9/16 years (-4), (b) keyword mismatch (-5), (c) control differential failure (-3), (d) single source (-5). Total penalty -17 vs Phase 8's -6. The pipeline is more conservative because it automates all gate checks without analyst discretion to discount historical campaigns.
- `why_it_matters`: The pipeline provides auditable, reproducible results. The lower score reflects honest automated assessment of all quality gates. The key finding remains: 2024 spike is organic (not campaign), contributors are new (not 2020 campaign mappers), but causal link to Sudanese migration is weak (0 keyword matches, low control differential).
- `what_would_change_my_mind`: (1) Run pipeline with tighter control bboxes to see if differential improves. (2) Check if 2024 cafe names appear city-wide — is this a Cairo-wide trend? (3) Search news for Imbaba gentrification/urban development 2023-2024. (4) Get Google Places API credentials for cross-source validation. (5) Monitor UNHCR for district-level population data.
- `recommended_next_collection_action`: (1) Run full pipeline on all 10 districts to get complete enrichment for Nasr City, Ain Shams, etc. (2) Create Israel zone config and run pipeline for cross-zone comparison. (3) Add Overpass freshness check gate. (4) Investigate tighter control bboxes for control_differential gate.

## Review Decision
- `decision_label`: conditional_approve
- `decision_notes`: Pipeline-validated. EGY-A-005 (Imbaba, score 68, Tentative). All 6 quality gates reviewed. 2024 spike is organic (not campaign) but causal link to Sudanese migration is weak (0 keyword matches, 1.2x control differential). Conditionally approving for analyst review. Score difference from Phase 8 (74→68) reflects more conservative automated penalties. Recommend: (1) run full pipeline on all districts, (2) test tighter control bboxes, (3) cross-validate with Israel zone.
- `approved_by`: pending
- `decision_utc`: 2026-07-07T00:00:00Z
- `next_review_date`: 2026-07-14

## Pipeline-Generated Sections
_Data-driven sections auto-generated by munchpipe. See `artifacts/cairo-giza-pilot/pipeline/brief-sections.md` for full details._

### Pipeline-Generated Scores

| ID | District | Score | Label | 2024 Spike | Total POIs | Key Gates |
|---|---|---|---|---|---|---|
| EGY-A-005 | Imbaba | 68 | tentative | 23 | 128 | 11 failed |

### Key Gate Results (Imbaba)
- **bbox_sanity**: PASS — 17 km² within limits
- **coverage_floor**: PASS — 118,682 nodes sufficient
- **campaign_dominance_2024**: PASS — tanzwiese 43.5%, below 50% threshold
- **campaign_dominance_2020**: FAIL — MustafaQasim 60.5%, organized import detected
- **keyword_mismatch**: FAIL — 0 Sudanese keywords in 40 post-baseline POI names
- **control_differential**: FAIL — 1.2x vs New Cairo (19), below 2.0x threshold
- **mapper_types**: PASS — Mix of remote, unknown, campaign, local mappers

### Contributor Overlap (Imbaba)
- 2020: 7 contributors (AhmadHB, MustafaQasim, g1750, map_q, mattclld, mosama2037, nona mostafa)
- 2024: 6 contributors (BartemX, Marsupium, Stratokumulus, andreasrohnerdotnet, mego_map, tanzwiese)
- Overlap: 0 shared, 6 new — organic growth, not campaign continuation

### Penalties
- campaign_dominance: -4 (9/16 years had campaign-level dominance)
- keyword_mismatch: -5 (0 Sudanese cuisine keywords)
- no_control_differential: -3 (1.2x vs 2.0x threshold)
- single_source: -5 (OSM only, no Google Places)
- **Total penalty: -17**

_Analyst prose sections (Executive Summary, Key Judgments, Analyst Assessment, Review Decision) are manual. Data sections are pipeline-generated._
