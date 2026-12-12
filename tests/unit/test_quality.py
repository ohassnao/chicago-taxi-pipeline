import pytest

from helpers import raw_row
from taxi_pipeline.config import CleaningRules, QualityThresholds
from taxi_pipeline.quality.checks import ReconciliationError, evaluate_quality, reconcile_gold
from taxi_pipeline.transformations.gold import daily_revenue
from taxi_pipeline.transformations.silver import clean_trips


def _split(make_raw, rows):
    return clean_trips(make_raw(rows), CleaningRules())


def test_quality_passes_on_clean_data(make_raw):
    valid, rejected = _split(make_raw, [raw_row(trip_id=f"t{i}") for i in range(4)])
    report = evaluate_quality(valid, rejected, QualityThresholds(min_rows=1, max_reject_ratio=0.25))
    assert report.passed
    assert report.metrics["valid_rows"] == 4
    assert report.metrics["reject_ratio"] == 0.0


def test_quality_fails_when_too_many_rejects(make_raw):
    rows = [raw_row(trip_id="ok")] + [raw_row(trip_id=f"bad{i}", fare="-1") for i in range(3)]
    valid, rejected = _split(make_raw, rows)
    report = evaluate_quality(valid, rejected, QualityThresholds(min_rows=1, max_reject_ratio=0.25))
    assert not report.passed
    assert [c.name for c in report.failures] == ["reject_ratio"]
    assert report.metrics["reject_reasons"] == {"invalid_fare": 3}


def test_quality_fails_on_empty_silver(make_raw):
    valid, rejected = _split(make_raw, [raw_row(trip_seconds="0")])
    report = evaluate_quality(valid, rejected, QualityThresholds(min_rows=1, max_reject_ratio=1.0))
    assert "min_rows" in [c.name for c in report.failures]


def test_duplicate_trip_id_in_silver_fails_uniqueness(make_raw):
    valid, quarantine = _split(make_raw, [raw_row(trip_id="a"), raw_row(trip_id="b")])
    duplicated = valid.unionByName(valid.where("trip_id = 'a'"))
    report = evaluate_quality(duplicated, quarantine, QualityThresholds())
    assert [c.name for c in report.failures] == ["unique_trip_id"]


def test_report_is_serializable(make_raw):
    valid, quarantine = _split(make_raw, [raw_row()])
    payload = evaluate_quality(valid, quarantine, QualityThresholds()).to_dict()
    assert payload["passed"] is True
    assert {c["name"] for c in payload["checks"]} == {
        "min_rows", "unique_trip_id", "not_null_keys", "non_negative_amounts", "reject_ratio"
    }


def test_reconciliation_passes_when_gold_matches_silver(make_raw):
    valid, _ = _split(make_raw, [raw_row(trip_id=f"t{i}") for i in range(3)])
    result = reconcile_gold(valid, daily_revenue(valid))
    assert result["silver_trips"] == result["gold_trips"] == 3


def test_reconciliation_detects_lost_trips(make_raw):
    valid, _ = _split(make_raw, [raw_row(trip_id=f"t{i}") for i in range(3)])
    gold_from_partial_silver = daily_revenue(valid.where("trip_id != 't0'"))
    with pytest.raises(ReconciliationError):
        reconcile_gold(valid, gold_from_partial_silver)
