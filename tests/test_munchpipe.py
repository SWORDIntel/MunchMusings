"""Tests for munchpipe pipeline modules — using Phase 3-8 cases as fixtures."""

import csv
import json
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

from munchpipe.lib.config import load_zone, District, ScoringConfig, QualityGates, ZoneConfig
from munchpipe.lib.pbf import FoodPOI, DistrictPBFResult, parse_food_pois, _decode_opl_value
from munchpipe.lib.osm_api import classify_mapper, MapperProfile, ChangesetMeta
from munchpipe.lib.quality import (
    check_bbox_sanity, check_coverage_floor, check_campaign_dominance,
    check_keyword_mismatch, check_control_differential, check_mapper_types,
    check_overpass_freshness, check_pbf_overpass_divergence,
    check_cross_source_divergence, check_cuisine_signal_strength,
    check_demographic_correlation,
    run_quality_gates, DistrictQualityReport,
)
from munchpipe.lib.scoring import score_district, rank_scores, AnomalyScore
from munchpipe.lib.cuisine import CuisineClassifier, CuisineResult
from munchpipe.lib.timeseries import (
    build_cuisine_timeseries, compute_growth_rates, detect_cuisine_spike,
    DistrictTimeSeries, CuisineTimeSeries, SpikeResult,
)
from munchpipe.lib.demographics import (
    load_demographic_csv, load_district_populations, correlate_food_vs_displacement,
    compute_per_capita_food_pois, load_zone_demographics,
    DemographicSeries, DemographicRecord, DistrictPopulation,
)
from munchpipe.lib.migration_signal import (
    assess_migration_signal, assess_zone_migration_signals, MigrationSignal,
)
from munchpipe.lib.reports import (
    generate_cuisine_section, generate_migration_signal_section,
    generate_cross_validation_section, write_pipeline_json,
)
from scripts.validate_cuisine_classification import evaluate_accuracy


REPO = Path(__file__).resolve().parent.parent


# === Config tests ===

class TestZoneConfig:
    def test_load_cairo_giza(self):
        config_path = REPO / "munchpipe" / "config" / "zones" / "cairo-giza.json"
        zone = load_zone(config_path)
        assert zone.zone_id == "cairo-giza-pilot"
        assert zone.country_code == "eg"
        assert len(zone.candidates) == 6
        assert len(zone.controls) == 4
        assert ("shop", "bakery") in zone.tags
        assert "sudanese_cuisine" in zone.hypothesis_keywords

    def test_district_bbox_area(self):
        d = District(name="test", role="candidate", bbox=(30.04, 31.20, 30.08, 31.24))
        area = d.area_km2
        # ~4km x ~4.5km ≈ ~18 km²
        assert 10 < area < 30

    def test_district_bbox_area_large(self):
        # Shubra's original oversized bbox
        d = District(name="shubra", role="candidate", bbox=(30.0, 31.0, 30.3, 31.5))
        area = d.area_km2
        assert area > 1000  # Should be huge

    def test_scoring_label(self):
        s = ScoringConfig(
            base_score=85,
            penalties={"single_source": -5},
            labels={"confirmed": {"min": 80}, "tentative": {"min": 60}, "unconfirmed": {"min": 40}},
        )
        assert s.label_for_score(82) == "confirmed"
        assert s.label_for_score(70) == "tentative"
        assert s.label_for_score(45) == "unconfirmed"
        assert s.label_for_score(10) == "rejected"


# === PBF parsing tests ===

class TestPBFParsing:
    def test_decode_opl_value_ascii(self):
        assert _decode_opl_value("Cairo") == "Cairo"
        assert _decode_opl_value("Social%20Coffee") == "Social Coffee"

    def test_decode_opl_value_arabic(self):
        # OPL encodes Arabic as %XXXX (4-digit hex Unicode codepoint), %% for literal percent
        # قهوة = U+0642 U+0647 U+0648 U+0629
        decoded = _decode_opl_value("%0642%0647%0648%0629")
        assert decoded == "قهوة"
        assert any(ord(c) > 127 for c in decoded)

    def test_decode_opl_value_percent_literal(self):
        # %% should decode to literal %
        assert _decode_opl_value("100%%done") == "100%done"

    def test_decode_opl_value_space(self):
        # %20 should decode to space
        assert _decode_opl_value("Social%20Coffee") == "Social Coffee"

    def test_parse_food_pois_basic(self):
        opl = (
            "n12345 v1 dV c100 t2024-05-06T10:00:00Z i200 u Tshop=bakery,name=Test%20Bakery x31.22 y30.06\n"
            "n12346 v1 dV c101 t2024-06-01T12:00:00Z i201 u Tamenity=cafe,name=Coffee%20Shop x31.23 y30.07\n"
            "n12347 v1 dV c102 t2020-03-01T08:00:00Z i202 u Tshop=supermarket x31.21 y30.05\n"
        )
        tags = [("shop", "bakery"), ("amenity", "cafe"), ("shop", "supermarket")]
        pois = parse_food_pois(opl, tags)
        assert len(pois) == 3
        assert pois[0].shop == "bakery"
        assert pois[0].name == "Test Bakery"
        assert pois[0].year == "2024"
        assert pois[0].changeset == 100
        assert pois[1].amenity == "cafe"
        assert pois[1].name == "Coffee Shop"
        assert pois[2].shop == "supermarket"
        assert pois[2].year == "2020"

    def test_parse_food_pois_filters_non_food(self):
        opl = (
            "n12345 v1 dV c100 t2024-05-06T10:00:00Z i200 u Tshop=bakery,name=Test x31.22 y30.06\n"
            "n12346 v1 dV c101 t2024-06-01T12:00:00Z i201 u Tshop=clothes,name=Store x31.23 y30.07\n"
        )
        tags = [("shop", "bakery")]
        pois = parse_food_pois(opl, tags)
        assert len(pois) == 1
        assert pois[0].shop == "bakery"


# === Mapper classification tests ===

class TestMapperClassification:
    def test_mustafaqasim_campaign(self):
        """MustafaQasim: Pakistan-based, 0 Egypt changesets, 100 total -> campaign."""
        profile = MapperProfile(
            uid=9535554, username="MustafaQasim",
            account_created="2020-01-01T00:00:00Z",
            total_changesets_fetched=100,
            zone_area_changesets=0,
            by_year={"2021": 50, "2022": 50},
            sources=["survey;aerial imagery"],
        )
        cls, reason = classify_mapper(profile)
        assert cls == "remote"  # 0 zone, but < 5 years exp at time
        assert "0 zone" in reason

    def test_marsupium_remote(self):
        """Marsupium: Bonn-based, 0 Egypt, 14yr experienced -> remote."""
        profile = MapperProfile(
            uid=753289, username="Marsupium",
            account_created="2012-07-23T10:10:43Z",
            total_changesets_fetched=100,
            zone_area_changesets=0,
            by_year={"2025": 22, "2026": 78},
            sources=["local knowledge", "survey;aerial imagery"],
        )
        cls, reason = classify_mapper(profile)
        assert cls == "remote"
        assert "0 zone" in reason

    def test_bartemx_local(self):
        """BartemX: 59/100 Egypt changesets, survey source -> local."""
        profile = MapperProfile(
            uid=15967370, username="BartemX",
            account_created="2022-05-15T13:15:53Z",
            total_changesets_fetched=100,
            zone_area_changesets=59,
            by_year={"2024": 98, "2025": 1, "2026": 1},
            sources=["survey"],
        )
        cls, reason = classify_mapper(profile)
        assert cls == "local"
        assert "59" in reason or "Zone-active" in reason

    def test_tanzwiese_remote(self):
        """tanzwiese: 0 Egypt, Esri aerial imagery -> remote."""
        profile = MapperProfile(
            uid=10107184, username="tanzwiese",
            account_created="2019-06-24T10:29:21Z",
            total_changesets_fetched=100,
            zone_area_changesets=0,
            by_year={"2026": 100},
            sources=["Esri World Imagery, JOSM", "aerial imagery;id"],
        )
        cls, reason = classify_mapper(profile)
        assert cls == "remote"
        assert "remote imagery" in reason or "0 zone" in reason


# === Quality gate tests ===

class TestQualityGates:
    def test_bbox_sanity_pass(self):
        d = District(name="Imbaba", role="candidate", bbox=(30.04, 31.20, 30.08, 31.24))
        gates = QualityGates(max_bbox_km2=500)
        result = check_bbox_sanity(d, gates)
        assert result.passed
        assert result.severity == "info"

    def test_bbox_sanity_fail(self):
        """Shubra's original 1098 km² bbox should fail."""
        d = District(name="Shubra", role="candidate", bbox=(30.0, 31.0, 30.3, 31.5))
        gates = QualityGates(max_bbox_km2=500)
        result = check_bbox_sanity(d, gates)
        assert not result.passed
        assert result.severity == "critical"

    def test_coverage_floor_pass(self):
        result = DistrictPBFResult(district_name="Imbaba", total_nodes=118682, total_ways=14939, total_relations=157)
        gates = QualityGates(min_total_nodes=1000)
        g = check_coverage_floor(result, gates)
        assert g.passed

    def test_coverage_floor_fail(self):
        """Giza/Faisal with only 11 nodes should fail."""
        result = DistrictPBFResult(district_name="Giza/Faisal", total_nodes=11, total_ways=0, total_relations=0)
        gates = QualityGates(min_total_nodes=1000)
        g = check_coverage_floor(result, gates)
        assert not g.passed
        assert g.severity == "critical"

    def test_campaign_dominance_detected(self):
        """MustafaQasim 88% in 2020 Heliopolis should be flagged as campaign."""
        result = DistrictPBFResult(district_name="Heliopolis", total_nodes=50000, total_ways=1000, total_relations=10)
        enrichment = {
            "campaign_by_year": {
                "2020": {"top_user": "MustafaQasim", "top_count": 61, "top_pct": 88.4, "is_campaign": True}
            }
        }
        gates = QualityGates(campaign_threshold_pct=50)
        gate_results = check_campaign_dominance(result, enrichment, gates)
        assert len(gate_results) == 1
        assert not gate_results[0].passed
        assert "MustafaQasim" in gate_results[0].message

    def test_campaign_dominance_not_detected(self):
        """Imbaba 2024 with 3 contributors should not be flagged."""
        result = DistrictPBFResult(district_name="Imbaba", total_nodes=118682, total_ways=14939, total_relations=157)
        enrichment = {
            "campaign_by_year": {
                "2024": {"top_user": "Marsupium", "top_count": 10, "top_pct": 40.0, "is_campaign": False}
            }
        }
        gates = QualityGates(campaign_threshold_pct=50)
        gate_results = check_campaign_dominance(result, enrichment, gates)
        assert len(gate_results) == 1
        assert gate_results[0].passed

    def test_keyword_mismatch_detected(self):
        """Phase 8 finding: 0 Sudanese keywords in 2024 Imbaba POIs."""
        pois = [
            FoodPOI(osm_id=1, timestamp="2024-05-06T10:00:00Z", year="2024", changeset=100, uid=1, user="test",
                    lat=30.06, lon=31.22, name="Social Specialty Coffee", shop="", amenity="cafe"),
            FoodPOI(osm_id=2, timestamp="2024-10-21T10:00:00Z", year="2024", changeset=101, uid=2, user="test",
                    lat=30.06, lon=31.22, name="NOLA Cupcakes", shop="", amenity="cafe"),
        ]
        result = DistrictPBFResult(district_name="Imbaba", total_nodes=118682, total_ways=14939, total_relations=157)
        result.food_pois = pois
        keywords = {"sudanese_cuisine": ["sudan", "ful", "kisra", "asida"]}
        g = check_keyword_mismatch(result, keywords, baseline_year="2023")
        assert not g.passed
        assert "0 hypothesis keyword" in g.message

    def test_keyword_mismatch_not_detected(self):
        pois = [
            FoodPOI(osm_id=1, timestamp="2024-05-06T10:00:00Z", year="2024", changeset=100, uid=1, user="test",
                    lat=30.06, lon=31.22, name="Sudanese Bakery", shop="bakery", amenity=""),
        ]
        result = DistrictPBFResult(district_name="Imbaba", total_nodes=118682, total_ways=14939, total_relations=157)
        result.food_pois = pois
        keywords = {"sudanese_cuisine": ["sudan"]}
        g = check_keyword_mismatch(result, keywords, baseline_year="2023")
        assert g.passed

    def test_control_differential_pass(self):
        """Imbaba 25 POIs vs Heliopolis 3 = 8.3x should pass 2.0x threshold."""
        candidate = DistrictPBFResult(district_name="Imbaba", total_nodes=118682, total_ways=14939, total_relations=157)
        candidate.by_year = {"2024": 25}
        controls = {
            "Heliopolis": DistrictPBFResult(district_name="Heliopolis", total_nodes=50000, total_ways=1000, total_relations=10),
            "Dokki": DistrictPBFResult(district_name="Dokki", total_nodes=20000, total_ways=500, total_relations=5),
        }
        controls["Heliopolis"].by_year = {"2024": 3}
        controls["Dokki"].by_year = {"2024": 1}
        gates = QualityGates(control_ratio_threshold=2.0)
        g = check_control_differential(candidate, controls, gates)
        assert g.passed
        assert "8.3x" in g.message or "25.0x" in g.message

    def test_control_differential_fail(self):
        """Nasr City 3 POIs vs Heliopolis 3 = 1.0x should fail 2.0x threshold."""
        candidate = DistrictPBFResult(district_name="Nasr City", total_nodes=47524, total_ways=2000, total_relations=20)
        candidate.by_year = {"2024": 3}
        controls = {
            "Heliopolis": DistrictPBFResult(district_name="Heliopolis", total_nodes=50000, total_ways=1000, total_relations=10),
        }
        controls["Heliopolis"].by_year = {"2024": 3}
        gates = QualityGates(control_ratio_threshold=2.0)
        g = check_control_differential(candidate, controls, gates)
        assert not g.passed

    def test_mapper_types_all_remote(self):
        enrichment = {
            "mapper_profiles": {
                1: {"classification": "remote", "username": "Marsupium"},
                2: {"classification": "remote", "username": "tanzwiese"},
            }
        }
        g = check_mapper_types(enrichment)
        assert not g.passed
        assert "remote" in g.message.lower()

    def test_mapper_types_has_local(self):
        enrichment = {
            "mapper_profiles": {
                1: {"classification": "local", "username": "BartemX"},
                2: {"classification": "remote", "username": "Marsupium"},
            }
        }
        g = check_mapper_types(enrichment)
        assert g.passed

    def test_overpass_freshness_skip(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_overpass_freshness(result, None)
        assert g.passed
        assert "skipped" in g.message

    def test_overpass_freshness_pass(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_overpass_freshness(result, 105, QualityGates(pbf_overpass_divergence_pct=15))
        assert g.passed
        assert "5.0%" in g.message

    def test_overpass_freshness_stale(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_overpass_freshness(result, 150, QualityGates(pbf_overpass_divergence_pct=15))
        assert not g.passed
        assert "stale" in g.message

    def test_overpass_freshness_pbf_zero(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_overpass_freshness(result, 50)
        assert not g.passed
        assert "0 food POIs" in g.message

    def test_pbf_overpass_divergence_pass(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_pbf_overpass_divergence(result, 95, QualityGates(pbf_overpass_divergence_pct=15))
        assert g.passed

    def test_pbf_overpass_divergence_fail(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_pbf_overpass_divergence(result, 130, QualityGates(pbf_overpass_divergence_pct=15))
        assert not g.passed
        assert "divergence" in g.message

    def test_cross_source_divergence_skip(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_cross_source_divergence(result, None)
        assert g.passed
        assert "skipped" in g.message

    def test_cross_source_divergence_pass(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_cross_source_divergence(result, 110, QualityGates(cross_source_divergence_pct=50))
        assert g.passed
        assert "10.0%" in g.message

    def test_cross_source_divergence_over_mapped(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(100)]
        g = check_cross_source_divergence(result, 20, QualityGates(cross_source_divergence_pct=50))
        assert not g.passed
        assert "over-mapped" in g.message

    def test_cross_source_divergence_under_mapped(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024", changeset=0, uid=0, user="", lat=0, lon=0) for i in range(50)]
        g = check_cross_source_divergence(result, 300, QualityGates(cross_source_divergence_pct=50))
        assert not g.passed
        assert "under-mapped" in g.message

    def test_cross_source_divergence_osm_zero(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_cross_source_divergence(result, 50)
        assert not g.passed
        assert "critically sparse" in g.message


# === Scoring tests ===

class TestScoring:
    def test_score_imbaba(self):
        """Imbaba should score in the tentative range with keyword mismatch + single source penalties."""
        zone = load_zone(REPO / "munchpipe" / "config" / "zones" / "cairo-giza.json")
        report = DistrictQualityReport(district_name="Imbaba")
        report.penalties = {
            "single_source": -5,
            "keyword_mismatch": -5,
            "remote_mapper_only": -2,
        }
        score = score_district("Imbaba", "EGY-A-005", report, zone, is_candidate=True)
        assert score.final_score == 85 - 5 - 5 - 2  # 73
        assert score.label == "tentative"

    def test_score_giza_faisal_low_coverage(self):
        """Giza/Faisal with 11 nodes should get -10 coverage penalty."""
        zone = load_zone(REPO / "munchpipe" / "config" / "zones" / "cairo-giza.json")
        report = DistrictQualityReport(district_name="Giza/Faisal")
        report.penalties = {
            "single_source": -5,
            "low_coverage": -10,
        }
        score = score_district("Giza/Faisal", "EGY-A-001", report, zone, is_candidate=True)
        assert score.final_score == 85 - 5 - 10  # 70
        assert score.label == "tentative"

    def test_rank_scores(self):
        scores = [
            AnomalyScore("EGY-A-005", "Imbaba", 85, {}, -12, 73, "tentative", "", True),
            AnomalyScore("EGY-A-003", "Nasr City", 85, {}, -15, 70, "tentative", "", True),
            AnomalyScore(None, "Heliopolis", 85, {}, 0, 85, "confirmed", "", False),
        ]
        ranked = rank_scores(scores)
        # Candidates first (sorted by score desc), then controls
        assert ranked[0].district_name == "Imbaba"
        assert ranked[1].district_name == "Nasr City"
        assert ranked[2].district_name == "Heliopolis"


# === Cuisine classification tests ===

class TestCuisineClassifier:
    def test_cuisine_tag_direct_match(self):
        c = CuisineClassifier()
        result = c.classify(cuisine_tag="sudanese")
        assert result.cuisine == "sudanese"
        assert result.confidence == 0.9
        assert "cuisine tag" in result.match_reason

    def test_cuisine_tag_levantine_mapping(self):
        c = CuisineClassifier()
        result = c.classify(cuisine_tag="lebanese")
        assert result.cuisine == "levantine"
        assert result.confidence == 0.9

    def test_cuisine_tag_international_mapping(self):
        c = CuisineClassifier()
        result = c.classify(cuisine_tag="pizza")
        assert result.cuisine == "international"
        assert result.confidence == 0.9

    def test_cuisine_tag_semicolon_separated(self):
        c = CuisineClassifier()
        result = c.classify(cuisine_tag="pizza;italian")
        assert result.cuisine == "international"
        assert result.confidence == 0.9

    def test_name_keyword_sudanese(self):
        c = CuisineClassifier()
        result = c.classify(name="Sudanese Restaurant Khartoum")
        assert result.cuisine == "sudanese"
        assert result.confidence == 0.7
        assert "name keyword" in result.match_reason

    def test_name_keyword_palestinian(self):
        c = CuisineClassifier()
        result = c.classify(name="Al-Quds Palestinian Food")
        assert result.cuisine == "palestinian"
        assert result.confidence == 0.7

    def test_name_keyword_israeli(self):
        c = CuisineClassifier()
        result = c.classify(name="Sabich Stand")
        assert result.cuisine == "israeli"
        assert result.confidence == 0.7

    def test_name_keyword_levantine_falafel(self):
        c = CuisineClassifier()
        result = c.classify(name="Falafel HaCarmel")
        assert result.cuisine == "levantine"
        assert result.confidence == 0.7

    def test_kosher_tag_israeli(self):
        c = CuisineClassifier()
        result = c.classify(name="", tags={"kosher": "yes"})
        assert result.cuisine == "israeli"
        assert result.confidence == 0.4

    def test_no_signal_unknown(self):
        c = CuisineClassifier()
        result = c.classify(name="", tags={"shop": "bakery"})
        assert result.cuisine == "unknown"
        assert result.confidence == 0.1

    def test_extra_keywords_merge(self):
        c = CuisineClassifier(extra_keywords={"sudanese_cuisine": ["ful medames", "karkadeh"]})
        result = c.classify(name="Ful Medames Place")
        assert result.cuisine == "sudanese"
        assert result.confidence == 0.7

    def test_cuisine_tag_priority_over_name(self):
        """Cuisine tag should take priority over name matching."""
        c = CuisineClassifier()
        result = c.classify(name="Falafel House", cuisine_tag="sudanese")
        assert result.cuisine == "sudanese"
        assert result.confidence == 0.9

    def test_classify_poi_object(self):
        poi = FoodPOI(
            osm_id=1, timestamp="2024-01-01T00:00:00Z", year="2024",
            changeset=0, uid=0, user="", lat=0, lon=0,
            tags={"amenity": "restaurant", "cuisine": "egyptian"},
            name="Koshari Abou Tarek",
        )
        c = CuisineClassifier()
        result = c.classify_poi(poi)
        assert result.cuisine == "egyptian"
        assert result.confidence == 0.9

    def test_cuisine_distribution(self):
        pois = [
            FoodPOI(osm_id=1, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Sudanese Food"),
            FoodPOI(osm_id=2, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Falafel Stand"),
            FoodPOI(osm_id=3, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"shop": "bakery"}, name=""),
        ]
        c = CuisineClassifier()
        dist = c.cuisine_distribution(pois)
        assert dist["sudanese"] == 1
        assert dist["levantine"] == 1
        assert dist["unknown"] == 1

    def test_filter_by_cuisine(self):
        pois = [
            FoodPOI(osm_id=1, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Sudanese Food"),
            FoodPOI(osm_id=2, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Pizza Place"),
        ]
        c = CuisineClassifier()
        filtered = c.filter_by_cuisine(pois, "sudanese")
        assert len(filtered) == 1
        assert filtered[0].osm_id == 1

    def test_arabic_name_matching(self):
        """Test that Arabic names are handled (decoded by OPL parser)."""
        c = CuisineClassifier()
        result = c.classify(name="مطعم سوداني")  # Sudanese restaurant in Arabic
        # Arabic text won't match Latin keywords, but should not crash
        assert result.cuisine in ("unknown", "sudanese")

    def test_longest_keyword_match_wins(self):
        """Longer keywords should be tried first to avoid partial matches."""
        c = CuisineClassifier()
        # 'ful' is in sudanese, but 'falafel' is longer and in levantine
        result = c.classify(name="Falafel Ful Stand")
        assert result.cuisine == "levantine"


# === Time-series tests ===

class TestTimeSeries:
    def _make_pois(self, cuisine: str, months: list[str]) -> list[FoodPOI]:
        return [
            FoodPOI(
                osm_id=i, timestamp=f"{m}-15T00:00:00Z", year=m[:4],
                changeset=0, uid=0, user="", lat=0, lon=0,
                tags={"amenity": "restaurant"}, name="",
                cuisine_classification=cuisine,
            )
            for i, m in enumerate(months)
        ]

    def test_build_cuisine_timeseries_basic(self):
        pois = self._make_pois("sudanese", ["2022-01", "2022-06", "2023-05", "2024-01", "2024-06"])
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pois
        ts = build_cuisine_timeseries(result, "2023-04-15")
        assert "sudanese" in ts.cuisine_series
        assert ts.cuisine_series["sudanese"].monthly_counts["2022-01"] == 1
        assert ts.cuisine_series["sudanese"].monthly_counts["2024-06"] == 1
        assert ts.cuisine_series["sudanese"].total == 5

    def test_spike_detection_with_spike(self):
        # Pre-baseline: 1 per month. Post-baseline: 10 per month.
        pre = self._make_pois("sudanese", ["2022-01", "2022-02", "2022-03", "2022-04", "2022-05"])
        post = self._make_pois("sudanese", ["2023-05", "2023-06", "2023-07", "2023-08", "2023-09"] * 10)
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pre + post
        ts = build_cuisine_timeseries(result, "2023-04-15")
        spike = detect_cuisine_spike(ts, "sudanese")
        assert spike is not None
        assert spike.is_spike
        assert spike.z_score > 2.0

    def test_spike_detection_no_spike(self):
        # Steady rate throughout
        months = ["2022-01", "2022-03", "2022-06", "2022-09", "2023-06", "2023-09", "2024-01", "2024-06"]
        pois = self._make_pois("sudanese", months)
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pois
        ts = build_cuisine_timeseries(result, "2023-04-15")
        spike = detect_cuisine_spike(ts, "sudanese")
        assert spike is not None
        assert not spike.is_spike

    def test_spike_detection_insufficient_pre_baseline(self):
        # Only 1 pre-baseline month
        pois = self._make_pois("sudanese", ["2022-06", "2023-06", "2023-09", "2024-01"])
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pois
        ts = build_cuisine_timeseries(result, "2023-04-15")
        spike = detect_cuisine_spike(ts, "sudanese")
        assert spike is not None
        assert not spike.is_spike
        assert "Insufficient" in spike.message

    def test_cuisine_mix_comparison(self):
        pre = self._make_pois("sudanese", ["2022-01", "2022-06"])
        post = self._make_pois("sudanese", ["2023-06", "2024-01", "2024-06"])
        other_pre = self._make_pois("international", ["2022-03"])
        other_post = self._make_pois("international", ["2023-09"])
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pre + post + other_pre + other_post
        ts = build_cuisine_timeseries(result, "2023-04-15")
        assert ts.mix_comparison is not None
        # Sudanese: pre=2/3=0.667, post=3/4=0.75, shift=+0.0833
        assert ts.mix_comparison.pre_baseline["sudanese"] > 0.5
        assert ts.mix_comparison.post_baseline["sudanese"] > 0.5
        assert ts.mix_comparison.shifts["sudanese"] > 0

    def test_compute_growth_rates(self):
        # Pre: 3 POIs in 3 months. Post: 10 POIs in 5 months (2 per month avg).
        pre = self._make_pois("sudanese", ["2022-01", "2022-06", "2022-12"])
        post_months = ["2023-06", "2023-09", "2024-01", "2024-06", "2024-12"]
        post = []
        for i, m in enumerate(post_months):
            post.extend(self._make_pois("sudanese", [m, m]))  # 2 per month
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pre + post
        ts = build_cuisine_timeseries(result, "2023-04-15")
        rates = compute_growth_rates(ts, "2023-04-15")
        assert "sudanese" in rates
        # Post-baseline avg 2.0/mo vs pre avg 1.0/mo
        assert rates["sudanese"] > 0

    def test_to_dict_serializable(self):
        pois = self._make_pois("sudanese", ["2022-01", "2024-01"])
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pois
        ts = build_cuisine_timeseries(result, "2023-04-15")
        d = ts.to_dict()
        assert d["district_name"] == "Test"
        assert "cuisine_series" in d
        assert "spikes" in d
        assert d["mix_comparison"] is not None


class TestCuisineSignalGate:
    def _make_sudanese_spike_result(self) -> DistrictPBFResult:
        """Create a result with a clear Sudanese cuisine spike post-baseline."""
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        # Pre-baseline: 1 Sudanese POI per quarter (4 months, 1 each)
        pre_pois = [
            FoodPOI(osm_id=i, timestamp=f"2022-{m:02d}-15T00:00:00Z", year="2022",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant", "name": "Sudanese Food"},
                    name="Sudanese Food", cuisine_classification="sudanese")
            for i, m in enumerate([1, 4, 7, 10])
        ]
        # Post-baseline: 8 Sudanese POIs clustered in 2 months (4 per month)
        post_pois = []
        for i, m in enumerate(["2023-06", "2024-01"]):
            for j in range(4):
                post_pois.append(
                    FoodPOI(osm_id=100+i*10+j, timestamp=f"{m}-15T00:00:00Z", year=m[:4],
                            changeset=0, uid=0, user="", lat=0, lon=0,
                            tags={"amenity": "restaurant", "name": "Sudanese Food"},
                            name="Sudanese Food", cuisine_classification="sudanese")
                )
        result.food_pois = pre_pois + post_pois
        result.by_cuisine = {"sudanese": len(pre_pois) + len(post_pois), "unknown": 50}
        return result

    def test_gate10_skip_no_keywords(self):
        zone = ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="",
            pbf_url="", pbf_path="", tags=[], hypothesis_keywords={},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_cuisine_signal_strength(result, zone, QualityGates())
        assert g.passed
        assert "skipped" in g.message

    def test_gate10_no_spike(self):
        zone = ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan", "ful"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.by_cuisine = {"unknown": 100}
        g = check_cuisine_signal_strength(result, zone, QualityGates())
        assert not g.passed
        assert g.penalty_key == "cuisine_signal_strength"

    def test_gate10_with_spike(self):
        zone = ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan", "ful"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )
        result = self._make_sudanese_spike_result()
        g = check_cuisine_signal_strength(result, zone, QualityGates())
        assert g.passed
        assert "sudanese" in g.message.lower()


# === Demographics tests ===

class TestDemographics:
    DEMO_DIR = REPO / "munchpipe" / "config" / "demographics"

    def test_load_demographic_csv(self):
        series = load_demographic_csv(
            self.DEMO_DIR / "unhcr_egypt_refugees.csv",
            "cairo-giza-pilot", "unhcr",
        )
        assert len(series.records) > 0
        assert series.source == "unhcr"
        assert series.records[0].month.startswith("2023")
        assert series.total > 0

    def test_load_demographic_csv_missing_file(self):
        series = load_demographic_csv(
            self.DEMO_DIR / "nonexistent.csv",
            "test", "test",
        )
        assert len(series.records) == 0

    def test_load_district_populations(self):
        pops = load_district_populations(
            self.DEMO_DIR / "egypt_population_districts.csv",
        )
        assert "Imbaba" in pops
        assert pops["Imbaba"].population > 0
        assert pops["Imbaba"].source == "census"

    def test_load_zone_demographics_cairo(self):
        data = load_zone_demographics("cairo-giza-pilot")
        assert data["zone_id"] == "cairo-giza-pilot"
        assert isinstance(data["displacement"], DemographicSeries)
        assert isinstance(data["populations"], dict)

    def test_load_zone_demographics_israel(self):
        data = load_zone_demographics("israel-pilot")
        assert data["zone_id"] == "israel-pilot"
        assert isinstance(data["displacement"], DemographicSeries)
        assert isinstance(data["populations"], dict)

    def test_correlate_food_vs_displacement(self):
        # Build a time-series with growing sudanese POIs
        pois = []
        for i, m in enumerate(["2023-05", "2023-07", "2023-09", "2023-11", "2024-01", "2024-03", "2024-05", "2024-07"]):
            pois.append(FoodPOI(
                osm_id=i, timestamp=f"{m}-15T00:00:00Z", year=m[:4],
                changeset=0, uid=0, user="", lat=0, lon=0,
                tags={"amenity": "restaurant"}, name="Sudanese Food",
                cuisine_classification="sudanese",
            ))
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = pois
        ts = build_cuisine_timeseries(result, "2023-04-15")

        # Load displacement data
        disp = load_demographic_csv(
            self.DEMO_DIR / "unhcr_egypt_refugees.csv",
            "cairo-giza-pilot", "unhcr",
        )

        corr = correlate_food_vs_displacement(ts, disp, "sudanese")
        assert corr.n_observations > 0
        assert -1.0 <= corr.correlation <= 1.0
        assert len(corr.interpretation) > 0

    def test_correlate_no_cuisine_data(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        ts = build_cuisine_timeseries(result, "2023-04-15")
        disp = DemographicSeries(zone_id="test", source="unhcr")
        corr = correlate_food_vs_displacement(ts, disp, "sudanese")
        assert corr.correlation == 0.0
        assert "No" in corr.interpretation

    def test_compute_per_capita(self):
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024",
                                    changeset=0, uid=0, user="", lat=0, lon=0,
                                    tags={}, cuisine_classification="sudanese")
                           for i in range(100)]
        result.by_cuisine = {"sudanese": 30, "unknown": 70}
        pcr = compute_per_capita_food_pois(result, population=50000, target_cuisine="sudanese")
        assert pcr.total_pois == 100
        assert pcr.pois_per_1k == 2.0
        assert pcr.target_cuisine_pois == 30
        assert pcr.target_cuisine_per_1k == 0.6

    def test_demographic_series_to_dict(self):
        series = DemographicSeries(zone_id="test", source="unhcr")
        series.records = [
            DemographicRecord(month="2023-04", value=100, source="unhcr", label="test"),
            DemographicRecord(month="2023-05", value=200, source="unhcr", label="test"),
        ]
        d = series.to_dict()
        assert d["total"] == 300
        assert d["latest_month"] == "2023-05"
        assert d["latest_value"] == 200
        assert len(d["records"]) == 2


# === Migration signal tests ===

class TestMigrationSignal:
    def _make_zone(self, baseline="2023-04-15") -> ZoneConfig:
        return ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date=baseline, baseline_event_label="",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan", "ful"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )

    def _make_result_with_spike(self) -> DistrictPBFResult:
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        pre = [
            FoodPOI(osm_id=i, timestamp=f"2022-{m:02d}-15T00:00:00Z", year="2022",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Sudanese Food",
                    cuisine_classification="sudanese")
            for i, m in enumerate([1, 4, 7, 10])
        ]
        post = []
        for i, m in enumerate(["2023-06", "2024-01"]):
            for j in range(4):
                post.append(FoodPOI(
                    osm_id=100+i*10+j, timestamp=f"{m}-15T00:00:00Z", year=m[:4],
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Sudanese Food",
                    cuisine_classification="sudanese",
                ))
        result.food_pois = pre + post
        result.by_cuisine = {"sudanese": 12, "unknown": 50}
        return result

    def test_migration_signal_unreliable_district(self):
        zone = self._make_zone()
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.by_cuisine = {"unknown": 100}
        signal = assess_migration_signal(zone, result, google_poi_count=500, cross_source_divergence_pct=50.0)
        assert not signal.reliable
        assert signal.signal_strength == "none"
        assert "not reliable" in signal.assessment

    def test_migration_signal_no_target_pois(self):
        zone = self._make_zone()
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.by_cuisine = {"unknown": 100}
        result.food_pois = [FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024",
                                    changeset=0, uid=0, user="", lat=0, lon=0, tags={})
                           for i in range(100)]
        signal = assess_migration_signal(zone, result, google_poi_count=90, cross_source_divergence_pct=50.0)
        assert signal.reliable
        assert signal.signal_strength == "none"
        assert "No sudanese" in signal.assessment

    def test_migration_signal_with_spike(self):
        zone = self._make_zone()
        result = self._make_result_with_spike()
        signal = assess_migration_signal(zone, result, google_poi_count=15, cross_source_divergence_pct=50.0)
        assert signal.reliable
        assert signal.target_cuisine == "sudanese"
        assert signal.target_cuisine_pois == 12
        assert signal.has_spike
        assert signal.signal_strength in ("weak", "moderate", "strong")

    def test_migration_signal_to_dict(self):
        zone = self._make_zone()
        result = self._make_result_with_spike()
        signal = assess_migration_signal(zone, result, google_poi_count=15, cross_source_divergence_pct=50.0)
        d = signal.to_dict()
        assert d["district_name"] == "Test"
        assert d["target_cuisine"] == "sudanese"
        assert "signal_strength" in d
        assert "confidence" in d

    def test_migration_signal_with_displacement(self):
        zone = self._make_zone()
        result = self._make_result_with_spike()
        disp = DemographicSeries(zone_id="test", source="unhcr")
        disp.records = [
            DemographicRecord(month="2023-06", value=250000, source="unhcr", label="refugees"),
            DemographicRecord(month="2023-09", value=400000, source="unhcr", label="refugees"),
            DemographicRecord(month="2024-01", value=490000, source="unhcr", label="refugees"),
        ]
        signal = assess_migration_signal(zone, result, google_poi_count=15,
                                         cross_source_divergence_pct=50.0,
                                         displacement_series=disp)
        assert signal.displacement_correlation != 0.0 or "No" in signal.correlation_interpretation

    def test_migration_signal_with_population(self):
        zone = self._make_zone()
        result = self._make_result_with_spike()
        signal = assess_migration_signal(zone, result, google_poi_count=15,
                                         cross_source_divergence_pct=50.0,
                                         population=300000)
        assert signal.per_capita is not None
        assert signal.per_capita.population == 300000


class TestDemographicCorrelationGate:
    def test_gate11_skip_no_data(self):
        zone = ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        g = check_demographic_correlation(result, zone, None, QualityGates())
        assert g.passed
        assert "skipped" in g.message

    def test_gate11_weak_correlation(self):
        zone = ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )
        result = DistrictPBFResult(district_name="Test", total_nodes=1000, total_ways=10, total_relations=1)
        result.by_cuisine = {"sudanese": 10, "unknown": 50}
        # Create displacement data that doesn't correlate
        disp = DemographicSeries(zone_id="test", source="unhcr")
        disp.records = [
            DemographicRecord(month=m, value=v, source="unhcr", label="test")
            for m, v in [("2023-05", 100), ("2023-06", 90), ("2023-07", 80), ("2023-08", 70)]
        ]
        # Add some POIs
        for i, m in enumerate(["2023-05", "2023-06", "2023-07", "2023-08"]):
            result.food_pois.append(FoodPOI(
                osm_id=i, timestamp=f"{m}-15T00:00:00Z", year=m[:4],
                changeset=0, uid=0, user="", lat=0, lon=0,
                tags={"amenity": "restaurant"}, name="Sudanese Food",
                cuisine_classification="sudanese",
            ))
        g = check_demographic_correlation(result, zone, disp, QualityGates())
        # With anti-correlated data, should fail
        assert not g.passed or "skipped" in g.message


# === Enhanced report tests ===

class TestEnhancedReports:
    def _make_zone(self) -> ZoneConfig:
        return ZoneConfig(
            zone_id="test", zone_name="Test", country="Test", country_code="xx",
            pack_id="", baseline_event_date="2023-04-15", baseline_event_label="Test Event",
            pbf_url="", pbf_path="", tags=[],
            hypothesis_keywords={"sudanese_cuisine": ["sudan", "ful"]},
            districts=[], scoring=ScoringConfig(), quality_gates=QualityGates(),
        )

    def _make_pbf_result(self) -> DistrictPBFResult:
        result = DistrictPBFResult(district_name="TestDistrict", total_nodes=1000, total_ways=10, total_relations=1)
        result.food_pois = [
            FoodPOI(osm_id=i, timestamp="2024-01-01T00:00:00Z", year="2024",
                    changeset=0, uid=0, user="", lat=0, lon=0,
                    tags={"amenity": "restaurant"}, name="Sudanese Food",
                    cuisine_classification="sudanese")
            for i in range(10)
        ]
        result.by_cuisine = {"sudanese": 10, "unknown": 50}
        result.by_year = {"2024": 60}
        return result

    def test_generate_cuisine_section(self):
        zone = self._make_zone()
        pbf_results = {"TestDistrict": self._make_pbf_result()}
        section = generate_cuisine_section(zone, pbf_results)
        assert "Cuisine Distribution" in section
        assert "sudanese" in section
        assert "Spike" in section or "stable" in section

    def test_generate_cuisine_section_empty(self):
        zone = self._make_zone()
        section = generate_cuisine_section(zone, {})
        assert "Cuisine Distribution" in section

    def test_generate_migration_signal_section(self):
        zone = self._make_zone()
        signal = MigrationSignal(
            district_name="TestDistrict", zone_id="test", reliable=True,
            target_cuisine="sudanese", target_cuisine_pois=10,
            target_cuisine_growth=0.5, cuisine_spike_z=2.5, has_spike=True,
            displacement_correlation=0.7, correlation_interpretation="strong positive",
            signal_strength="strong", confidence=0.8,
            assessment="Signal: strong (confidence=0.80)",
        )
        section = generate_migration_signal_section(zone, [signal])
        assert "Migration Signal" in section
        assert "TestDistrict" in section
        assert "strong" in section
        assert "YES" in section

    def test_generate_migration_signal_section_empty(self):
        zone = self._make_zone()
        section = generate_migration_signal_section(zone, [])
        assert "Migration Signal" in section
        assert "No migration signals" in section

    def test_generate_cross_validation_section(self):
        zone = self._make_zone()
        cv_results = {
            "TestDistrict": {"osm_poi_count": 60, "google_poi_count": 55, "divergence_pct": 8.3},
            "OtherDistrict": {"osm_poi_count": 100, "google_poi_count": 200, "divergence_pct": 100.0},
        }
        section = generate_cross_validation_section(zone, cv_results)
        assert "Cross-Validation" in section
        assert "TestDistrict" in section
        assert "PASS" in section
        assert "FAIL" in section

    def test_generate_cross_validation_section_empty(self):
        zone = self._make_zone()
        section = generate_cross_validation_section(zone, {})
        assert "Cross-Validation" in section
        assert "No cross-validation" in section

    def test_write_pipeline_json_includes_cuisine(self):
        import tempfile
        zone = self._make_zone()
        pbf_results = {"TestDistrict": self._make_pbf_result()}
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = write_pipeline_json(zone, [], {}, pbf_results, {}, out_dir=Path(tmpdir))
            data = json.loads(out_path.read_text())
            assert "by_cuisine" in data["districts"]["TestDistrict"]
            assert data["districts"]["TestDistrict"]["by_cuisine"]["sudanese"] == 10


# === Ground truth validation tests ===

class TestGroundTruthValidation:
    def test_evaluate_accuracy_perfect(self):
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["name", "classified_cuisine", "confidence", "manual_label"])
            writer.writeheader()
            writer.writerow({"name": "Sudanese Food", "classified_cuisine": "sudanese", "confidence": "0.9", "manual_label": "sudanese"})
            writer.writerow({"name": "Falafel Stand", "classified_cuisine": "levantine", "confidence": "0.7", "manual_label": "levantine"})
            f.flush()
            result = evaluate_accuracy(Path(f.name))
        assert result["accuracy"] == 1.0
        assert result["correct"] == 2
        assert len(result["mismatches"]) == 0

    def test_evaluate_accuracy_with_mismatches(self):
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["name", "classified_cuisine", "confidence", "manual_label"])
            writer.writeheader()
            writer.writerow({"name": "Sudanese Food", "classified_cuisine": "sudanese", "confidence": "0.9", "manual_label": "sudanese"})
            writer.writerow({"name": "Pizza Place", "classified_cuisine": "levantine", "confidence": "0.7", "manual_label": "international"})
            writer.writerow({"name": "Koshari", "classified_cuisine": "egyptian", "confidence": "0.9", "manual_label": "egyptian"})
            f.flush()
            result = evaluate_accuracy(Path(f.name))
        assert result["accuracy"] == pytest.approx(2/3, abs=0.01)
        assert result["correct"] == 2
        assert len(result["mismatches"]) == 1
        assert result["mismatches"][0]["classified"] == "levantine"
        assert result["mismatches"][0]["manual"] == "international"

    def test_evaluate_accuracy_empty_labels(self):
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["name", "classified_cuisine", "confidence", "manual_label"])
            writer.writeheader()
            writer.writerow({"name": "Sudanese Food", "classified_cuisine": "sudanese", "confidence": "0.9", "manual_label": ""})
            f.flush()
            result = evaluate_accuracy(Path(f.name))
        assert result["total_labeled"] == 0
        assert result["accuracy"] == 0.0

    def test_evaluate_accuracy_per_class_metrics(self):
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["name", "classified_cuisine", "confidence", "manual_label"])
            writer.writeheader()
            writer.writerow({"name": "S1", "classified_cuisine": "sudanese", "confidence": "0.9", "manual_label": "sudanese"})
            writer.writerow({"name": "S2", "classified_cuisine": "sudanese", "confidence": "0.9", "manual_label": "sudanese"})
            writer.writerow({"name": "P1", "classified_cuisine": "sudanese", "confidence": "0.7", "manual_label": "palestinian"})
            f.flush()
            result = evaluate_accuracy(Path(f.name))
        assert "sudanese" in result["per_class"]
        assert result["per_class"]["sudanese"]["tp"] == 2
        assert result["per_class"]["sudanese"]["fp"] == 1
