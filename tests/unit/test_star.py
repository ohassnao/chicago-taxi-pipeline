from datetime import date

import pytest

from helpers import raw_row
from taxi_pipeline.config import CleaningRules
from taxi_pipeline.transformations import star
from taxi_pipeline.transformations.silver import clean_trips


@pytest.fixture
def silver(make_raw):
    rows = [
        raw_row(trip_id="a", pickup_community_area="8", dropoff_community_area="76", payment_type="Cash"),
        raw_row(trip_id="b", pickup_community_area="", dropoff_community_area="99", payment_type="",
                company=""),  # zone absente / hors référentiel, libellés vides
        raw_row(trip_id="c", trip_start_timestamp="2023-01-05T10:00:00.000",
                trip_end_timestamp="2023-01-05T10:20:00.000", trip_seconds="1200"),
    ]
    valid, _ = clean_trips(make_raw(rows), CleaningRules())
    return valid


@pytest.fixture
def areas(spark):
    return spark.createDataFrame(
        [("8", "Near North Side"), ("76", "O'Hare")], "community_area string, community_area_name string"
    )


def _dims(silver, areas):
    return {
        "dim_date": star.dim_date(silver),
        "dim_community_area": star.dim_community_area(areas),
        "dim_payment_type": star.dim_payment_type(silver),
        "dim_company": star.dim_company(silver),
    }


def test_fact_has_one_row_per_trip_and_unknown_members(silver):
    fact = {r.trip_id: r for r in star.fact_trips(silver, known_areas=[8, 76]).collect()}
    assert len(fact) == 3
    assert fact["a"].date_key == 20230102
    assert (fact["a"].pickup_area_key, fact["a"].dropoff_area_key) == (8, 76)
    # zone absente ou inconnue du référentiel -> membre Unknown, jamais une clé orpheline
    assert (fact["b"].pickup_area_key, fact["b"].dropoff_area_key) == (star.UNKNOWN_KEY, star.UNKNOWN_KEY)


def test_surrogate_keys_are_deterministic(silver):
    first = {r.payment_type: r.payment_type_key for r in star.dim_payment_type(silver).collect()}
    again = {r.payment_type: r.payment_type_key for r in star.dim_payment_type(silver).collect()}
    assert first == again  # même libellé -> même clé à chaque run (compatible incrémental)
    assert "Unknown" in first


def test_dim_date_is_a_continuous_calendar(silver):
    days = star.dim_date(silver).orderBy("date_key").collect()
    assert [d.date for d in days] == [date(2023, 1, d) for d in (2, 3, 4, 5)]  # le 3 et le 4 sans trajet
    monday = days[0]
    assert (monday.year, monday.quarter, monday.month, monday.day_of_week, monday.is_weekend) == (
        2023, 1, 1, "Monday", False
    )


def test_dim_community_area_flags_airports_and_has_unknown(areas):
    rows = {r.area_key: r for r in star.dim_community_area(areas).collect()}
    assert rows[76].is_airport and not rows[8].is_airport
    assert rows[star.UNKNOWN_KEY].area_name == "Unknown"


def test_no_orphan_foreign_keys(silver, areas):
    fact = star.fact_trips(silver, known_areas=[8, 76])
    assert star.orphan_counts(fact, _dims(silver, areas)) == {fk: 0 for fk in star.FOREIGN_KEYS}


def test_orphan_check_detects_missing_dimension_rows(silver, areas):
    dims = _dims(silver, areas)
    dims["dim_company"] = dims["dim_company"].limit(0)  # dimension vidée : toutes les clés deviennent orphelines
    fact = star.fact_trips(silver, known_areas=[8, 76])
    assert star.orphan_counts(fact, dims)["company_key"] == 3
