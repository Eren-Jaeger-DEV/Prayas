import pytest
from unittest.mock import MagicMock
from prayas.verification.schema_checker import check_schema
from prayas.verification.dedup_checker import check_duplicates
from prayas.verification.value_checker import check_values
from prayas.verification.cross_source_checker import check_cross_source_consistency
from prayas.verification.anomaly_scanner import scan_anomalies

def test_schema_checker():
    # 1. Valid row
    valid_batch = [{
        "source_id": "data_gov_in",
        "source_ref": "2026_MOCK_101",
        "raw_data": {"any": "thing"},
        "normalized_data": {
            "portal_type": "data_gov_in",
            "year": 2026,
            "title": "Road works",
            "detail_url": "https://url.com"
        }
    }]
    res = check_schema(valid_batch)
    assert res.passed
    assert res.error_count == 0

    # 2. Row with missing normalized title
    invalid_batch = [{
        "source_id": "data_gov_in",
        "source_ref": "2026_MOCK_101",
        "raw_data": {"any": "thing"},
        "normalized_data": {
            "portal_type": "data_gov_in",
            "year": 2026,
            "title": "",  # missing!
            "detail_url": "https://url.com"
        }
    }]
    res = check_schema(invalid_batch)
    assert not res.passed
    assert res.error_count == 1

def test_dedup_checker():
    batch = [
        {"source_id": "data_gov_in", "source_ref": "ref_1"},
        {"source_id": "data_gov_in", "source_ref": "ref_1"}, # Duplicate inside batch!
        {"source_id": "data_gov_in", "source_ref": "ref_2"}
    ]
    
    mock_db = MagicMock()
    mock_db.check_refs_exist.return_value = ["ref_2"] # Staging duplicate
    mock_db.check_production_fingerprints.return_value = []
    
    res = check_duplicates(batch, mock_db)
    assert len(res.within_batch_dupes) == 1
    assert "ref_2" in res.staging_dupes
    assert res.dupe_rate == pytest.approx(1/3)

def test_value_checker():
    # 1. Negative contract value
    batch_neg = [{
        "normalized_data": {
            "details": {
                "Contract Value": "-1000"
            }
        }
    }]
    res = check_values(batch_neg, "data_gov_in")
    assert not res.passed
    assert res.critical_count == 1

    # 2. In-bounds value, out-of-bounds year
    batch_bad_yr = [{
        "normalized_data": {
            "aoc_date": "01-Jun-1999 12:00 AM", # out of 2000-2028 range
            "details": {
                "Contract Value": "500000"
            }
        }
    }]
    res = check_values(batch_bad_yr, "data_gov_in")
    assert res.passed # only a warning, not critical fail
    assert res.warning_count == 1

def test_anomaly_scanner():
    # Test uniform values anomaly (fake data detection)
    uniform_batch = []
    for i in range(20):
        uniform_batch.append({
            "normalized_data": {
                "details": {
                    "Contract Value": "500"  # all records have same value
                }
            }
        })
    res = scan_anomalies(uniform_batch, "data_gov_in")
    assert res.needs_review
    assert res.auto_reject
