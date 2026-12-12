"""Intégration bout en bout : API simulée -> Bronze -> Silver/quarantaine -> qualité -> Gold, en vrai Spark + Delta
sur un datalake local. Vérifie les résultats, l'idempotence, la reprise d'une fenêtre et les garde-fous."""

from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pytest

from helpers import FakeSodaSession, trip
from taxi_pipeline.ingestion.bronze import ingest_reference, ingest_trips
from taxi_pipeline.ingestion.soda_client import SodaClient
from taxi_pipeline.jobs import bronze_to_silver, quality, silver_to_gold
from taxi_pipeline.jobs.bronze_to_silver import QUARANTINE_TRIPS, SILVER_TRIPS, BronzeIncompleteError
from taxi_pipeline.quality.checks import DataQualityError
from taxi_pipeline.transformations.star import STAR_TABLES

pytestmark = pytest.mark.integration

START, END = date(2023, 1, 2), date(2023, 1, 4)


def source_trips():
    day1 = [trip(trip_id=f"a{i}", trip_start_timestamp="2023-01-02T08:00:00.000",
                 trip_end_timestamp="2023-01-02T08:15:00.000") for i in range(6)]
    day1 += [
        trip(trip_id="bad_fare", fare="-5", trip_start_timestamp="2023-01-02T09:00:00.000",
             trip_end_timestamp="2023-01-02T09:10:00.000"),
        trip(trip_id="bad_duration", trip_seconds="0", trip_start_timestamp="2023-01-02T10:00:00.000",
             trip_end_timestamp="2023-01-02T10:10:00.000"),
    ]
    day2 = [trip(trip_id=f"b{i}", pickup_community_area="76", trip_total="50.00", fare="45.00",
                 trip_start_timestamp="2023-01-03T22:00:00.000", trip_end_timestamp="2023-01-03T22:40:00.000",
                 trip_seconds="2400") for i in range(4)]
    return day1 + day2


def run_pipeline(cfg, spark, trips, start=START, end=END):
    client = SodaClient(replace(cfg.source, page_size=3), session=FakeSodaSession(trips))
    ingest_trips(cfg, start, end, client=client)
    ingest_reference(cfg)
    bronze_to_silver.run(cfg, start, end, spark=spark)
    report = quality.run(cfg, start, end, spark=spark)
    silver_to_gold.run(cfg, spark=spark)
    return report


def read(spark, cfg, layer, name):
    return spark.read.format("delta").load(cfg.storage.uri(layer, name))


@pytest.mark.parametrize("batch_days", [7, 1], ids=["un-lot", "un-lot-par-jour"])
def test_end_to_end(delta_spark, local_config, batch_days):
    cfg = replace(local_config, silver_batch_days=batch_days)  # le découpage ne change pas le résultat
    report = run_pipeline(cfg, delta_spark, source_trips())

    assert report.passed
    assert report.metrics["valid_rows"] == 10 and report.metrics["quarantined_rows"] == 2

    silver = read(delta_spark, cfg, "silver", SILVER_TRIPS)
    assert silver.count() == 10
    assert sorted(r.trip_date.isoformat() for r in silver.select("trip_date").distinct().collect()) == [
        "2023-01-02", "2023-01-03"
    ]

    quarantine = read(delta_spark, cfg, "silver", QUARANTINE_TRIPS)
    assert sorted(r.reject_reason for r in quarantine.collect()) == ["invalid_fare", "non_positive_duration"]

    daily = {r.trip_date.isoformat(): r for r in read(delta_spark, cfg, "gold", "daily_revenue").collect()}
    assert daily["2023-01-02"].nb_trips == 6
    assert float(daily["2023-01-03"].total_revenue) == 200.0

    top = read(delta_spark, cfg, "gold", "top_pickup_areas").orderBy("rank").collect()
    assert [(r.pickup_area_name, r.nb_trips) for r in top] == [("Near North Side", 6), ("O'Hare", 4)]

    for table in silver_to_gold.GOLD_TABLES:
        assert read(delta_spark, cfg, "gold", table).count() > 0

    fact = read(delta_spark, cfg, "gold", "star/fact_trips")
    assert fact.count() == 10  # une ligne de faits par trajet Silver
    assert read(delta_spark, cfg, "gold", "star/dim_date").count() == 2
    for table in STAR_TABLES:
        assert read(delta_spark, cfg, "gold", f"star/{table}").count() > 0

    report_file = Path(cfg.storage.local_root) / "silver" / quality.report_key(START, END)
    assert report_file.exists()


def test_rerun_is_idempotent(delta_spark, local_config):
    cfg = local_config
    run_pipeline(cfg, delta_spark, source_trips())
    first = {t: read(delta_spark, cfg, "gold", t).collect() for t in silver_to_gold.GOLD_TABLES}

    run_pipeline(cfg, delta_spark, source_trips())

    assert read(delta_spark, cfg, "silver", SILVER_TRIPS).count() == 10
    assert read(delta_spark, cfg, "silver", QUARANTINE_TRIPS).count() == 2
    for table, rows in first.items():
        assert sorted(read(delta_spark, cfg, "gold", table).collect()) == sorted(rows)


def test_replaying_one_day_only_touches_that_day(delta_spark, local_config):
    cfg = local_config
    run_pipeline(cfg, delta_spark, source_trips())

    corrected = [t for t in source_trips() if t["trip_id"] != "b0"]  # la source corrige le jour 2
    run_pipeline(cfg, delta_spark, corrected, start=date(2023, 1, 3), end=END)

    silver = read(delta_spark, cfg, "silver", SILVER_TRIPS)
    assert silver.where("trip_date = '2023-01-02'").count() == 6  # jour 1 intact
    assert silver.where("trip_date = '2023-01-03'").count() == 3  # jour 2 remplacé
    assert read(delta_spark, cfg, "silver", QUARANTINE_TRIPS).count() == 2  # quarantaine du jour 1 conservée


def test_quality_gate_blocks_gold_publication(delta_spark, local_config):
    cfg = replace(local_config, quality=replace(local_config.quality, max_reject_ratio=0.0))
    with pytest.raises(DataQualityError, match="reject_ratio"):
        run_pipeline(cfg, delta_spark, source_trips())
    assert not (Path(cfg.storage.local_root) / "gold" / "daily_revenue").exists()


def test_silver_refuses_incomplete_bronze(delta_spark, local_config):
    cfg = local_config
    client = SodaClient(cfg.source, session=FakeSodaSession(source_trips()))
    ingest_trips(cfg, START, date(2023, 1, 3), client=client)  # seulement le jour 1
    with pytest.raises(BronzeIncompleteError, match="2023-01-03"):
        bronze_to_silver.run(cfg, START, END, spark=delta_spark)


# --------------------------------------------------------------------------- mode incrémental (DAG quotidien)


def run_daily(cfg, spark, trips, day):
    """Ce que fait un run du DAG quotidien : un jour, Silver par MERGE, Gold incrémental."""
    nxt = day + timedelta(days=1)
    client = SodaClient(replace(cfg.source, page_size=3), session=FakeSodaSession(trips))
    ingest_trips(cfg, day, nxt, client=client)
    ingest_reference(cfg)
    bronze_to_silver.run(cfg, day, nxt, spark=spark, merge=True)
    quality.run(cfg, day, nxt, spark=spark)
    silver_to_gold.run(cfg, spark=spark, start=day, end=nxt)


def test_daily_runs_match_a_full_window_run(delta_spark, local_config, tmp_path):
    daily_cfg = local_config
    full_cfg = replace(local_config, storage=replace(local_config.storage, local_root=str(tmp_path / "lake_full")))

    for day in (START, START + timedelta(days=1)):  # deux runs quotidiens successifs
        run_daily(daily_cfg, delta_spark, source_trips(), day)
    run_pipeline(full_cfg, delta_spark, source_trips())  # un seul run sur la fenêtre

    assert read(delta_spark, daily_cfg, "silver", SILVER_TRIPS).count() == 10
    for table in (*silver_to_gold.GOLD_TABLES, *(f"star/{t}" for t in STAR_TABLES)):
        incremental = sorted(read(delta_spark, daily_cfg, "gold", table).collect())
        assert incremental == sorted(read(delta_spark, full_cfg, "gold", table).collect()), table


def test_merge_upserts_late_corrections_without_duplicates(delta_spark, local_config):
    cfg = local_config
    run_daily(cfg, delta_spark, source_trips(), START)

    corrected = [{**t, "trip_total": "99.00"} if t["trip_id"] == "a0" else t for t in source_trips()]
    run_daily(cfg, delta_spark, corrected, START)  # la source corrige un trajet du jour déjà traité

    silver = read(delta_spark, cfg, "silver", SILVER_TRIPS)
    assert silver.count() == 6  # mise à jour, pas d'insertion en double
    assert float(silver.where("trip_id = 'a0'").first().trip_total) == 99.0

    day = read(delta_spark, cfg, "gold", "daily_revenue").where("trip_date = '2023-01-02'").collect()
    assert len(day) == 1  # une seule ligne par jour après MERGE
    assert float(day[0].total_revenue) == float(silver.agg({"trip_total": "sum"}).first()[0])
