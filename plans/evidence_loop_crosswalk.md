# Evidence Loop Crosswalk

## Purpose
Map normalized collection outputs and pipeline results into briefing-grade anomaly cards and claim records without inventing extra structure.

## Flow
1. `source_pull` captures the raw verified state of a source and its freshness metadata.
2. `source_observation` converts that source into a zone-specific observation.
3. `event_baseline` anchors timing and geography.
4. `anomaly_card` combines the observation, baseline, and confounds into a scored signal.
5. `claim_record` converts the anomaly into the final review object.

## Pipeline Integration
The munchpipe pipeline automates steps 1-4 for OSM-based zone analysis:

1. **PBF extraction** (munchpipe/lib/pbf.py) → raw district PBFs in `artifacts/<zone>/pipeline/pbf/`
2. **Food POI extraction** → `FoodPOI` objects with timestamps, changesets, tags, names
3. **Changeset enrichment** (munchpipe/lib/osm_api.py) → mapper profiles, campaign detection, contributor overlap
4. **Quality gates** (munchpipe/lib/quality.py) → 6 automated checks with pass/fail and penalty mapping
5. **Scoring** (munchpipe/lib/scoring.py) → deterministic `AnomalyScore` with label
6. **Report generation** (munchpipe/lib/reports.py) → `pipeline-results.json`, `anomaly-worksheet.csv`, `brief-sections.md`

### Pipeline Output → Anomaly Card Mapping
| Pipeline field | Anomaly card field |
|---|---|
| `anomaly_id` (from zone config) | `anomaly_id` |
| `district_name` | `district` |
| `final_score` | `score` |
| `label` | `publication_label` |
| `gate_summary` (failed gates) | `confound_notes` |
| `by_year` (2024 spike) | `signal_summary` (analyst-derived) |
| `enrichment.mapper_profiles` | `counterpoint` (remote mapper evidence) |

### Pipeline Output → Zone Brief Mapping
| Pipeline section | Zone brief section |
|---|---|
| Score table | Anomaly Cards |
| Per-District Quality Gate Details | Confounds And Limits |
| Mapper Profiles | Analyst Assessment (input) |
| Contributor Overlap Analysis | Observed Signals |

## Minimum Auto-Population Rules
- If a normalized `source_pull` row lacks `source_id`, `captured_utc`, `source_url`, or `capture_status`, do not promote it.
- If a `source_observation` row lacks `source_id`, `zone_name`, `capture_utc`, or `normalized_summary`, do not link it to an anomaly.
- If an `anomaly_card` row lacks `nearest_baseline_event`, `publication_label`, or `confound_notes`, keep it in draft.
- If a `claim_record` row lacks `evidence_links` or `decision_label`, keep it in review state.
- If a pipeline `AnomalyScore` has any critical-severity gate failure, do not promote to briefing without analyst review.

## Usage Rule
The first auto-populated briefing should prefer traceability over completeness. A small, consistent chain is better than a broad chain full of guessed fields. Pipeline-generated sections are data-driven; analyst prose sections remain manual.
