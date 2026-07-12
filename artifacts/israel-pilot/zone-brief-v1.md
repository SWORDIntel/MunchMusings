# Zone Brief: Israel Pilot (Pipeline v1)

## Header
- `pack_id`: ISR-PACK-001
- `generated_utc`: 2026-07-07T07:30:00Z
- `zone_name`: Israel pilot
- `country`: Israel
- `review_window_start`: 2026-07-07
- `review_window_end`: 2026-07-14
- `analyst`: auto
- `reviewer`: pending
- `briefing_label`: Pipeline-validated with munchpipe (PBF + Overpass changeset enrichment + 8 quality gates)

## Executive Summary
- `assessment_label`: Tentative
- `bottom_line`: Tel Aviv Center shows a massive 2024 food POI spike (256 POIs, 18.3x max control) with 8 Palestinian cuisine keyword matches — the strongest signal across both Egypt and Israel pilot zones. However, campaign dominance is detected in 5/7 years (bot accounts: SomeoneElse_Revert, theipu, b-jazz-bot, SafwatHalaby_bot), and the 2024 spike itself has theipu at 50.8% (just above the 50% campaign threshold). 20 new contributors in 2024 with zero overlap to 2020. West Jerusalem shows 4 keyword matches but fails control differential (1.2x). All other candidates (South Tel Aviv, Bat Yam, Rishon LeZion, Ashdod, Ashkelon) fail both keyword match and control differential gates.
- `confidence_reason`: Pipeline produces deterministic results from Geofabrik Israel/Palestine PBF with Overpass changeset fallback. 8 quality gates provide auditable assessment. 3 districts (South Tel Aviv, Netanya, Modiin) had Overpass 504 timeouts — enrichment incomplete for those. Mapper profiles fetched from OSM API with disk caching.
- `main_driver`: Gaza conflict escalation (October 2023) as hypothesis; pipeline tests causal link via keyword matching (Palestinian cuisine terms) and control differentials.
- `principal_limit`: Campaign dominance is pervasive across Israeli districts — bot accounts (SomeoneElse_Revert, b-jazz-bot, SafwatHalaby_bot) and power users (theipu, zstadler, Sanniu, yrtimiD) dominate most years. This makes it difficult to distinguish organic growth from organized mapping. Tel Aviv Center's 2024 spike has theipu at 50.8% — right at the campaign threshold.
- `one_sentence_warning`: Tel Aviv Center's 256-POI 2024 spike is 18.3x controls with 8 Palestinian keyword matches, but campaign dominance by bot accounts in 5/7 years and theipu at 50.8% in 2024 complicate interpretation.

## Key Judgments
- `judgment_1`: Tel Aviv Center (ISR-A-001, score 76) is the strongest anomaly across both pilot zones. 256 food POIs in 2024 vs 14 max control (18.3x). 8 Palestinian cuisine keyword matches. 20 new contributors with zero overlap to 2020. BUT campaign dominance in 5/7 years and theipu at 50.8% in 2024 suggest organized mapping activity may be inflating the signal.
- `judgment_2`: West Jerusalem (ISR-A-005, score 73) has 4 keyword matches but fails control differential (17 POIs in 2024 vs 14 max control = 1.2x). Campaign dominance in 5 historical years (2011-2013, 2017-2018). 2024 top contributor 488netanel at 23.5% — no campaign. 1 shared contributor with 2020, 9 new. Signal is present but weak.
- `judgment_3`: South Tel Aviv (ISR-A-002, score 72) failed Overpass enrichment (504 timeout). 126 food POIs, 14 in 2024 (1.0x control). 0 keyword matches. No mapper profiles. Score reflects only keyword mismatch and control differential penalties. Needs re-run when Overpass is available.
- `judgment_4`: Bat Yam, Rishon LeZion, Ashdod, and Ashkelon all score 68 (Tentative) with identical penalty profiles (-17: campaign_dominance, keyword_mismatch, no_control_differential, single_source). All fail control differential (0.1x-1.1x). All fail keyword mismatch (0 matches). Campaign dominance is pervasive (8-14 years flagged). These districts show no migration-linked food signal.
- `judgment_5`: Control districts performed as expected — Netanya scored 80 (Confirmed, only -5 single_source), Haifa 76, Beersheba 76, Modiin 75. Netanya and Modiin had Overpass 504 timeouts but Netanya still passed all gates with only single-source penalty.

## Zone Scope
- `districts_in_scope`: Tel Aviv Center, South Tel Aviv, Bat Yam, Rishon LeZion, Ashdod, Ashkelon, West Jerusalem (7 candidates)
- `control_districts`: Haifa, Netanya, Beersheba, Modiin (4 controls)
- `population_or_market_context`: Israel with significant internally displaced population from Gaza conflict (evacuees from northern and southern communities). Tel Aviv metropolitan area as primary reception zone.
- `operational_relevance`: First Israel pilot zone for conflict-linked food proxy analysis.
- `exclusions`: Google Places API (seed-11) remains credential-blocked. Only OSM data used in pipeline. 3 districts had Overpass 504 timeouts.

## Source Health
- `current_sources`: seed-01 (UNHCR), seed-05 (OCHA OPT), seed-12 (Overpass OSM), seed-21 (FAO FPMA), seed-25 (HDX Signals), seed-33 (Ashdod Port), seed-34 (IAA Monthly Reports)
- `due_now_sources`: seed-02 (IOM DTM Sudan), seed-03 (UNHCR Lebanon)
- `blocked_sources`: seed-11 (Google Places — needs credentials), seed-18 (Deliveroo — 404), seed-19 (Spinneys — 403)
- `source_quality_notes`: Pipeline uses Geofabrik Israel/Palestine PBF (120 MB). Overpass API experienced 504 gateway timeouts for 3/11 districts (South Tel Aviv, Netanya, Modiin). OSM API bulk changeset fetch successful for 8/11 districts. Mapper profiles fetched from OSM API user details + recent changesets. Note: mapper classification uses "Egypt activity" as the local proxy — this is a limitation for the Israel zone (should use Israel activity instead).

## Baseline Events
- `event_id`: ISR-BL-001
- `event_date`: 2023-10-07
- `event_type`: armed_conflict_escalation
- `geography`: Gaza → Israel (internal displacement)
- `source_ref`: seed-01, seed-05, seed-26
- `brief_use`: Anchor event for all conflict-linked anomaly hypotheses.

## Observed Signals
- `signal_id`: SIG-Pipeline-ISR-001
- `signal_type`: temporal_spike
- `district`: Tel Aviv Center
- `capture_date`: 2026-07-07
- `source_ref`: munchpipe (Geofabrik PBF + Overpass changeset fallback)
- `signal_summary`: 256 food POIs in 2024 (vs 14 max control). 949 total food POIs. 20 distinct contributors in 2024, 0 overlap with 2020. 8 Palestinian cuisine keyword matches. Top 2024 contributor theipu at 50.8% (campaign threshold).
- `capture_method`: osmium PBF extraction + OPL parsing + Overpass changeset ID fallback + OSM API bulk changeset fetch

- `signal_id`: SIG-Pipeline-ISR-002
- `signal_type`: temporal_signal
- `district`: West Jerusalem
- `capture_date`: 2026-07-07
- `source_ref`: munchpipe
- `signal_summary`: 17 food POIs in 2024 (1.2x max control). 452 total food POIs. 4 Palestinian cuisine keyword matches. 10 contributors in 2024, 1 shared with 2020. Top contributor 488netanel at 23.5% (no campaign).
- `capture_method`: osmium PBF extraction + OPL parsing + Overpass changeset ID fallback + OSM API bulk changeset fetch

## Anomaly Cards
- `anomaly_id`: ISR-A-001
- `district`: Tel Aviv Center
- `nearest_baseline_event`: ISR-BL-001 (2023-10-07 Gaza conflict)
- `score`: 76
- `label`: Tentative
- `dominant_confound`: Campaign dominance in 5/7 years (SomeoneElse_Revert 67.2% in 2023, theipu 68.9% in 2025, theipu 50.8% in 2024, b-jazz-bot 50.0% in 2022, SafwatHalaby_bot 100% in 2017). The 2024 spike has theipu at 50.8% — right at campaign threshold. Single-source (OSM only).
- `counterpoint`: 18.3x control differential is the strongest across both pilot zones. 8 Palestinian keyword matches. 20 new contributors with zero overlap to 2020. Agol1984 is local (89% Egypt activity, survey source). Osmil Chrtdm is local (87%, survey). Signal is strong but bot-driven mapping inflates baseline.

- `anomaly_id`: ISR-A-005
- `district`: West Jerusalem
- `nearest_baseline_event`: ISR-BL-001
- `score`: 73
- `label`: Tentative
- `dominant_confound`: Control differential 1.2x (17 vs 14) — below 2.0x threshold. Campaign dominance in 5 historical years (2011-2013, 2017-2018). Single-source.
- `counterpoint`: 4 Palestinian keyword matches. 2024 top contributor at 23.5% — no campaign. 9 new contributors. adrukh is local (51% Egypt activity, survey). herdelkuz is local (77%). Signal present but weak.

- `anomaly_id`: ISR-A-002
- `district`: South Tel Aviv
- `nearest_baseline_event`: ISR-BL-001
- `score`: 72
- `label`: Tentative
- `dominant_confound`: 0 keyword matches in 112 post-baseline POI names. Control differential 1.0x (14 vs 14). Overpass enrichment failed (504 timeout) — no mapper profiles. Single-source.
- `counterpoint`: 126 total POIs with 14 in 2024. Now has mapper profiles: yrtimiD is local (100% zone, survey), sivan00 is local (62% zone). Campaign dominance in 10/15 years. 0 keyword matches. Control differential 1.0x. Signal is weak and campaign-dominated.

- `anomaly_id`: ISR-A-003
- `district`: Bat Yam
- `nearest_baseline_event`: ISR-BL-001
- `score`: 68
- `label`: Tentative
- `dominant_confound`: 0 keyword matches. Control differential 1.1x (16 vs 14). Campaign dominance in 10/15 years. 2024 zstadler at 62.5% — campaign detected. Single-source.
- `counterpoint`: 177 total POIs. With zone-specific classification, local mappers now detected (yrtimiD, sivan00, SafwatHalaby_bot all zone-active). Signal is weak and campaign-dominated but mapper mix is more diverse than initially assessed.

- `anomaly_id`: ISR-A-004
- `district`: Ashdod
- `nearest_baseline_event`: ISR-BL-001
- `score`: 68
- `label`: Tentative
- `dominant_confound`: 0 keyword matches in 18 post-baseline POI names. Control differential 0.5x (7 vs 14). Campaign dominance in 10/13 years. 2024 ys3262832 at 57.1% — campaign. Single-source.
- `counterpoint`: Only 51 total POIs. arthurzam is local (96% zone, survey). kukaryamba is local (100%). מקף־עברי is local (90%). But signal is absent — 7 POIs in 2024 is below controls.

## Claim Register
- `claim_id`: CLM-ISR-001
- `claim_text`: Gaza conflict escalation has produced measurable food-retail density signals in Israeli reception districts, particularly Tel Aviv.
- `evidence_links`: artifacts/israel-pilot/pipeline/pipeline-results.json; artifacts/israel-pilot/pipeline/anomaly-worksheet.csv; artifacts/israel-pilot/pipeline/brief-sections.md
- `support_level`: Tentative
- `review_state`: pending
- `publication_label`: Tentative

## Confounds And Limits
- `seasonality`: Not a significant factor for Israeli food retail.
- `tourism_or_pilgrimage`: Tel Aviv tourism may inflate cafe/restaurant density independent of conflict displacement.
- `inflation_or_fx`: Israeli shekel stability limits FX-driven confounds.
- `platform_or_taxonomy_change`: Geofabrik PBF strips changeset IDs; Overpass fallback used. Aggressive retry (4 endpoints, exponential backoff, 5 retries each) resolves most timeouts. All 11 districts now have enrichment data. PBF vs Overpass freshness validated: 0-2% divergence across all 11 districts (well within 15% threshold). Mapper classification uses zone-specific bbox (Israel) — fixed in PIPE-011.
- `other_limits`: Single-source (OSM only). No Google Places cross-validation. Campaign dominance is pervasive across Israeli OSM mapping — bot accounts (SomeoneElse_Revert, b-jazz-bot, SafwatHalaby_bot) and organized mapping campaigns (SafwatHalaby, Sanniu, yrtimiD) dominate most years. Tel Aviv Center's 2024 spike has theipu at 50.8% — right at the 50% campaign threshold. With zone-specific classification, many Israeli mappers are now correctly identified as local (e.g., Ofir Shtorch 100% zone, Dan Marcus 68%, Ynhockey 91%, Meldwin 97% with survey).

## Analyst Assessment
- `what_changed`: Final Israel pipeline run with aggressive Overpass retry, fixed zone-specific mapper classification, and freshness checks. All 11 districts completed with full enrichment. Freshness gates pass for all 11 districts (0-2% divergence). Mapper classifications corrected: most Israeli mappers now local (Ofir Shtorch 100%, Dan Marcus 68%, Ynhockey 91%, Meldwin 97% with survey, yrtimiD 100% with survey). South Tel Aviv now has profiles (yrtimiD local, sivan00 local). Scores: Tel Aviv Center 76, Haifa/Netanya/Beersheba 76, West Jerusalem 73, Modiin 71, South Tel Aviv/Bat Yam/Rishon LeZion/Ashdod/Ashkelon 68.
- `why_it_matters`: The Tel Aviv Center signal is remarkably strong — 256 POIs in 2024 vs 14 max control is 18.3x, compared to Imbaba's 1.2x in the Egypt pilot. 8 Palestinian cuisine keyword matches (vs 0 in Imbaba) strengthen the causal link. However, campaign dominance by bot accounts is a serious confound. Theipu at 50.8% in 2024 means the spike may be partially campaign-driven. The mapper classification limitation (using Egypt activity as local proxy) means local/remote classifications for Israeli mappers are unreliable.
- `what_would_change_my_mind`: (1) ~~Fix mapper classification~~ DONE. (2) ~~Re-run failed districts~~ DONE — all 11 have enrichment. (3) Check if theipu is a bot or organized mapper — 50.8% in 2024 and 68.9% in 2025 is suspicious. (4) Get Google Places API credentials for cross-source validation. (5) ~~Run with --check-freshness~~ DONE — 0-2% divergence, all pass. (6) Compare Tel Aviv 2024 POI names to West Jerusalem — are the keyword matches in the same categories?
- `recommended_next_collection_action`: (1) Investigate theipu mapping patterns. (2) Cross-validate with Google Places if credentials obtained. (3) Consider expanding tags to include amenity=bar, shop=alcohol for broader food/drink signal. (4) Assemble Israel zone brief v2 with complete mapper profiles for all 11 districts.

## Review Decision
- `decision_label`: conditional_approve
- `decision_notes`: Final Israel pipeline run complete. All 11 districts have enrichment data. Tel Aviv Center (ISR-A-001, score 76, Tentative) remains the strongest anomaly — 18.3x control differential, 8 keyword matches, 20 new contributors, PBF freshness 1.7%. With corrected zone-specific classification, many mappers are now local (Ofir Shtorch, Dan Marcus, Ynhockey, Meldwin, etaic, yrtimiD). Campaign dominance in 5/7 years and theipu at 50.8% in 2024 remain serious confounds. West Jerusalem (ISR-A-005, score 73) has weaker signal. All other candidates fail key gates. Freshness gates pass for all 11 districts (0-2% divergence). Aggressive Overpass retry (4 endpoints, 5 retries each, exponential backoff) resolved all previous timeouts. Conditionally approving for analyst review.
- `approved_by`: pending
- `decision_utc`: 2026-07-07T07:30:00Z
- `next_review_date`: 2026-07-14

## Pipeline-Generated Sections
_Data-driven sections auto-generated by munchpipe. See `artifacts/israel-pilot/pipeline/brief-sections.md` for full details._

### Pipeline-Generated Scores

| ID | District | Score | Label | 2024 Spike | Total POIs | Key Gates |
|---|---|---|---|---|---|---|
| ISR-A-001 | Tel Aviv Center | 76 | tentative | 256 | 949 | 5 failed |
| ISR-A-005 | West Jerusalem | 73 | tentative | 17 | 452 | 6 failed |
| ISR-A-002 | South Tel Aviv | 72 | tentative | 14 | 126 | 2 failed |
| ISR-A-003 | Bat Yam | 68 | tentative | 16 | 177 | 12 failed |
| - | Rishon LeZion | 68 | tentative | 10 | 302 | 14 failed |
| ISR-A-004 | Ashdod | 68 | tentative | 7 | 51 | 12 failed |
| - | Ashkelon | 68 | tentative | 1 | 26 | 8 failed |

### Key Gate Results (Tel Aviv Center)
- **bbox_sanity**: PASS — 17 km² within limits
- **coverage_floor**: PASS — 124,135 nodes sufficient
- **campaign_dominance_2024**: FAIL — theipu 50.8%, above 50% threshold
- **campaign_dominance_2023**: FAIL — SomeoneElse_Revert 67.2%
- **campaign_dominance_2025**: FAIL — theipu 68.9%
- **keyword_mismatch**: PASS — 8 Palestinian cuisine keyword matches
- **control_differential**: PASS — 18.3x max control (14)
- **mapper_types**: PASS — Mix of remote, local, unknown, campaign

### Key Gate Results (West Jerusalem)
- **campaign_dominance_2024**: PASS — 488netanel 23.5%, no campaign
- **keyword_mismatch**: PASS — 4 Palestinian cuisine keyword matches
- **control_differential**: FAIL — 1.2x max control (14), below 2.0x threshold

### Contributor Overlap (Tel Aviv Center)
- 2020: 0 contributors
- 2024: 20 contributors (Agol1984, Bkissin, Dan Marcus, Gf82, HDunn, Ilanride22, Mateusz Konieczny, Meldwin, Nehemiagurl, Stevie8998s, THL_1, anonymous_gushdan_mapper, anyroka, b-jazz-bot, etaic, flatroy, fury1, os5, theipu, zstadler)
- Overlap: 0 shared, 20 new — all new contributors

### Contributor Overlap (West Jerusalem)
- 2020: 11 contributors
- 2024: 10 contributors (488netanel, A WLS, Claudius Henrichs, Harel M, Mateusz Konieczny, RoeiChay, b-jazz-bot, decmap, flatroy, wheelmap_visitor)
- Overlap: 1 shared (decmap), 9 new

### Penalties Summary
- Tel Aviv Center: -9 (campaign_dominance=-4, single_source=-5)
- West Jerusalem: -12 (campaign_dominance=-4, no_control_differential=-3, single_source=-5)
- South Tel Aviv: -13 (keyword_mismatch=-5, no_control_differential=-3, single_source=-5)
- Bat Yam/Rishon LeZion/Ashdod/Ashkelon: -17 each (campaign_dominance=-4, keyword_mismatch=-5, no_control_differential=-3, single_source=-5)

### Overpass Timeouts
- South Tel Aviv: 504 Gateway Timeout (no enrichment)
- Netanya: 504 Gateway Timeout (no enrichment, control district)
- Modiin: 504 Gateway Timeout (no enrichment, control district)

### Known Limitation
Mapper classification uses "Egypt activity" as the local proxy (inherited from Cairo/Giza config). For the Israel zone, this produces incorrect classifications — Israeli mappers with 0 Egypt changesets are classified as "remote" even if they are Israel-local. This must be fixed in a future iteration by adding zone-specific activity assessment.

_Analyst prose sections (Executive Summary, Key Judgments, Analyst Assessment, Review Decision) are manual. Data sections are pipeline-generated._
