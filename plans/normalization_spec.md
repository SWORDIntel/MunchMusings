# Normalization Spec

## Purpose
Define the shared record shape for turning raw public-source captures and pipeline outputs into reusable evidence.

## Record Families

### `source_pull`
- `source_id`
- `source_name`
- `captured_utc`
- `published_date`
- `latest_period_covered`
- `source_url`
- `raw_path`
- `checksum_sha256`
- `capture_status`

### `source_observation`
- `observation_id`
- `source_id`
- `zone_name`
- `district_or_neighborhood`
- `observation_type`
- `capture_utc`
- `signal_direction`
- `normalized_summary`
- `confidence`
- `evidence_path`

### `event_baseline`
- `event_id`
- `event_date`
- `event_type`
- `zone_name`
- `country`
- `geography`
- `source_ref`
- `brief_use`

### `anomaly_card`
- `anomaly_id`
- `pack_id`
- `zone_name`
- `district`
- `signal_type`
- `nearest_baseline_event`
- `score`
- `publication_label`
- `confound_notes`

### `claim_record`
- `claim_id`
- `pack_id`
- `zone_name`
- `claim_text`
- `claim_type`
- `basis_type`
- `evidence_links`
- `decision_label`
- `publication_label`

## Pipeline Output Shapes (munchpipe)

### `DistrictPBFResult`
- `district_name`
- `total_nodes`, `total_ways`, `total_relations`
- `total_food_pois`
- `by_year` (dict: year → count)
- `by_changeset` (dict: changeset_id → poi_count)
- `by_tag` (dict: tag_value → count)
- `named_pois` (list of FoodPOI with names)
- `post_baseline` (count of POIs after baseline event date)
- `food_pois_per_1k_nodes`

### `FoodPOI`
- `osm_id`, `timestamp`, `year`, `changeset`, `uid`, `user`
- `lat`, `lon`
- `tags` (dict), `name`, `shop`, `amenity`, `cuisine`

### `AnomalyScore`
- `anomaly_id`, `district_name`
- `base_score`, `penalties` (dict), `total_penalty`, `final_score`
- `label` (confirmed/tentative/unconfirmed/rejected)
- `gate_summary`

### `DistrictQualityReport`
- `district_name`
- `gate_results` (list of GateResult: gate_name, passed, severity, message)
- `penalties` (dict: penalty_key → value)
- `total_penalty`

### `MapperProfile`
- `uid`, `username`, `account_created`
- `total_changesets_fetched`, `egypt_area_changesets`
- `classification` (local/remote/campaign/unknown)
- `classification_reason`
- `years_experience`

## Normalization Rules
- Keep raw and normalized artifacts separate.
- Preserve the source URL and access timestamp on every row.
- Use stable IDs so the same observation can be linked across reports.
- If a capture cannot be normalized cleanly, mark it `needs_review` instead of inventing structure.
- Pipeline outputs are already normalized; do not re-normalize them.

## Crosswalk
- `source_pull` feeds `source_observation`.
- `source_observation` feeds `anomaly_card`.
- `event_baseline` anchors timing.
- `claim_record` is the final review object.
- `DistrictPBFResult` + `AnomalyScore` + `DistrictQualityReport` feed `anomaly_card` (pipeline path).
- `MapperProfile` feeds `anomaly_card.confound_notes` (pipeline path).
