from datetime import date
from decimal import Decimal

import pytest

from helpers import raw_row
from taxi_pipeline.config import CleaningRules
from taxi_pipeline.transformations import gold
from taxi_pipeline.transformations.silver import clean_trips


@pytest.fixture
def silver(make_raw):
    rows = [
        raw_row(trip_id="a", trip_total="10.00", fare="8.00", tips="2.00", pickup_community_area="8"),
        raw_row(trip_id="b", trip_total="20.00", fare="20.00", tips="0", pickup_community_area="8"),
        raw_row(
            trip_id="c",
            trip_start_timestamp="2023-01-03T22:00:00.000",
            trip_end_timestamp="2023-01-03T22:30:00.000",
            trip_seconds="1800",
            trip_total="30.00",
            fare="25.00",
            tips="",
            pickup_community_area="76",
        ),
    ]
    valid, _ = clean_trips(make_raw(rows), CleaningRules())
    return valid


@pytest.fixture
def areas(spark):
    return spark.createDataFrame(
        [("8", "Near North Side"), ("76", "O'Hare")], "community_area string, community_area_name string"
    )


def test_daily_revenue(silver):
    rows = {r.trip_date: r for r in gold.daily_revenue(silver).collect()}
    day1 = rows[date(2023, 1, 2)]
    assert day1.nb_trips == 2
    assert day1.total_revenue == Decimal("30.00")
    assert day1.total_tips == Decimal("2.00")
    assert float(day1.tip_rate) == pytest.approx(2 / 28, abs=1e-4)
    assert rows[date(2023, 1, 3)].total_tips == Decimal("0.00")  # tips vide -> 0


def test_top_pickup_areas_ranking_and_names(silver, areas):
    result = gold.top_pickup_areas(silver, areas, top_n=1).collect()
    assert len(result) == 1
    top = result[0]
    assert (top["rank"], top.pickup_community_area, top.pickup_area_name, top.nb_trips) == (1, 8, "Near North Side", 2)
    assert top.share_of_trips == pytest.approx(2 / 3, abs=1e-4)


def test_trip_duration_by_hour(silver):
    rows = {(r.day_of_week, r.trip_hour): r for r in gold.trip_duration_by_hour(silver).collect()}
    assert rows[("Monday", 8)].nb_trips == 2
    assert rows[("Tuesday", 22)].avg_trip_minutes == 30.0


def test_payment_type_breakdown(silver):
    rows = gold.payment_type_breakdown(silver).collect()
    assert [(r.payment_type, r.nb_trips) for r in rows] == [("Credit Card", 3)]
