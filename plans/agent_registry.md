# Agent Registry

## `source_monitor`
- Mission: verify the latest publication or update date for seeded sources.
- Inputs: `docs/source-registry.csv`, `plans/recent_accounting.csv`
- Outputs: `last_checked_utc`, `last_published_date`, `latest_period_covered`, `evidence_link`
- Stop condition: source row is updated and evidence is citable.
- Failure condition: broken URL, ambiguous publication date, or source-method change.

## `baseline_accountant`
- Mission: normalize humanitarian events into dated baseline rows.
- Inputs: official humanitarian sources, `plans/baseline_event_template.csv`
- Outputs: event rows with event date, access timestamp, geography, and notes.
- Stop condition: baseline row is auditable and tied to a specific source.

## `district_tracker`
- Mission: maintain the district shortlist and control pairings.
- Inputs: `docs/district-selection-matrix.md`, `munchpipe/config/zones/<zone>.json`
- Outputs: updated zone configs with district bboxes, roles, and anomaly IDs.
- Stop condition: district decisions are frozen for the current review cycle.

## `zone_pipeline_operator`
- Mission: run the munchpipe zone analysis pipeline and review quality gate results.
- Inputs: `munchpipe/config/zones/<zone>.json`, Geofabrik PBF, OSM API
- Outputs: `artifacts/<zone>/pipeline/pipeline-results.json`, `anomaly-worksheet.csv`, `brief-sections.md`
- Stop condition: all districts analysed, quality gates reviewed, scores recorded.
- Failure condition: PBF unavailable, osmium not installed, OSM API rate-limited.

## `anomaly_scorer`
- Mission: review pipeline-generated scores and apply analyst judgment.
- Inputs: `pipeline-results.json`, `docs/confidence-rubric.md`, `plans/anomaly_card_template.csv`
- Outputs: final scored anomaly rows with analyst notes and confound assessments.
- Stop condition: each anomaly has a label, score, confound note, and analyst assessment.
- Note: pipeline produces deterministic base scores; analyst may adjust with documented reasoning.

## `review_gatekeeper`
- Mission: block publication-quality claims that lack corroboration or provenance.
- Inputs: anomaly worksheet, pipeline quality gate results, evidence packets, recent-accounting ledger
- Outputs: go/no-go decision and remediation notes.
- Stop condition: claim is either approved, downgraded, or returned for collection.

## Handoff Rules
- `source_monitor` must update the ledger before `baseline_accountant` treats a source as current.
- `baseline_accountant` must complete baseline rows before `anomaly_scorer` finalizes a migration-linked claim.
- `zone_pipeline_operator` must complete a pipeline run before `anomaly_scorer` reviews scores.
- `anomaly_scorer` must document any manual score adjustment that differs from the pipeline output.
- `review_gatekeeper` can override a confidence label if provenance is incomplete, stale, or quality gates fail.
