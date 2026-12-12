from datetime import date
from decimal import Decimal

import pytest

from helpers import raw_row
from taxi_pipeline.config import CleaningRules
from taxi_pipeline.contracts import SchemaContractError
from taxi_pipeline.transformations.silver import SILVER_COLUMNS, clean_trips

RULES = CleaningRules(max_trip_seconds=21600, max_trip_miles=300, max_trip_total=1000)


def test_valid_trip_is_typed_and_enriched(make_raw):
    valid, quarantine = clean_trips(make_raw([raw_row()]), RULES)

    assert quarantine.count() == 0
    assert valid.columns == SILVER_COLUMNS
    # Comparaison côté Spark (UTC) : collect() convertirait dans le fuseau local de la machine de test
    start = valid.selectExpr("date_format(trip_start_timestamp, 'yyyy-MM-dd HH:mm:ss') AS s").first().s
    assert start == "2023-01-02 08:00:00"
    row = valid.first()
    assert row.trip_date == date(2023, 1, 2)
    assert row.trip_hour == 8
    assert row.day_of_week == "Monday"
    assert row.trip_seconds == 900
    assert row.trip_minutes == 15.0
    assert row.avg_speed_mph == 14.0
    assert row.fare == Decimal("12.25")
    assert row.pickup_community_area == 8
    assert row.pickup_census_tract is None  # chaîne vide -> NULL
    assert row.is_airport_pickup is False


def test_timestamp_without_milliseconds_is_parsed(make_raw):
    rows = [raw_row(trip_start_timestamp="2023-01-02T08:00:00", trip_end_timestamp="2023-01-02T08:15:00")]
    valid, quarantine = clean_trips(make_raw(rows), RULES)
    assert (valid.count(), quarantine.count()) == (1, 0)


def test_airport_pickup_flag(make_raw):
    valid, _ = clean_trips(make_raw([raw_row(pickup_community_area="76")]), RULES)
    assert valid.first().is_airport_pickup is True


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"trip_id": ""}, "missing_trip_id"),
        ({"trip_id": "   "}, "missing_trip_id"),
        ({"trip_start_timestamp": "not-a-date"}, "invalid_start_timestamp"),
        ({"trip_end_timestamp": ""}, "invalid_end_timestamp"),
        ({"trip_end_timestamp": "2023-01-02T07:00:00.000"}, "end_before_start"),
        ({"trip_seconds": "0"}, "non_positive_duration"),
        ({"trip_seconds": "abc"}, "non_positive_duration"),
        ({"trip_seconds": "90000"}, "duration_too_long"),
        ({"trip_miles": "-1"}, "invalid_distance"),
        ({"trip_miles": "5000"}, "invalid_distance"),
        ({"fare": ""}, "invalid_fare"),
        ({"fare": "-0.01"}, "invalid_fare"),
        ({"trip_total": "-3"}, "invalid_trip_total"),
        ({"trip_total": "99999"}, "invalid_trip_total"),
    ],
)
def test_invalid_rows_go_to_quarantine_with_reason(make_raw, overrides, reason):
    valid, quarantine = clean_trips(make_raw([raw_row(**overrides)]), RULES)
    assert valid.count() == 0
    assert [r.reject_reason for r in quarantine.collect()] == [reason]


def test_quarantine_keeps_lineage(make_raw):
    _, quarantine = clean_trips(make_raw([raw_row(fare="-1")]), RULES)
    row = quarantine.first()
    assert row.source_date == date(2023, 1, 2)  # jour Bronze d'origine, extrait du chemin
    assert row._source_file.endswith("part-00000.csv")
    assert row.quarantined_at is not None
    assert row.trip_id == "t1"


def test_first_violated_rule_wins(make_raw):
    _, quarantine = clean_trips(make_raw([raw_row(trip_seconds="0", fare="-1")]), RULES)
    assert quarantine.first().reject_reason == "non_positive_duration"


def test_duplicates_keep_most_recent_file(make_raw):
    older = raw_row(_source_file="s3a://bronze/taxi_trips/trip_date=2023-01-02/part-00000.csv", fare="10.00")
    newer = raw_row(_source_file="s3a://bronze/taxi_trips/trip_date=2023-01-02/part-00001.csv", fare="11.00")
    valid, quarantine = clean_trips(make_raw([older, newer, raw_row(trip_id="t2")]), RULES)

    assert valid.count() == 2
    assert valid.where("trip_id = 't1'").first().fare == Decimal("11.00")
    assert [r.reject_reason for r in quarantine.collect()] == ["duplicate_trip_id"]


def test_no_row_is_lost(make_raw):
    rows = [raw_row(trip_id=f"t{i}") for i in range(5)] + [raw_row(trip_id="bad", trip_seconds="-5")]
    valid, quarantine = clean_trips(make_raw(rows), RULES)
    assert valid.count() + quarantine.count() == len(rows)


def test_missing_source_column_breaks_contract(spark):
    df = spark.createDataFrame([("t1",)], "trip_id string")
    with pytest.raises(SchemaContractError, match="fare"):
        clean_trips(df, RULES)
