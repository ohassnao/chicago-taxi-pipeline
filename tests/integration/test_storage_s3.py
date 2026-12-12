"""Intégration stockage : vrai client boto3 contre un S3 simulé (moto), sans réseau ni Docker."""

from datetime import date

import pytest

from helpers import FakeSodaSession, trip
from taxi_pipeline.ingestion.bronze import ingest_day, ingest_trips, manifest_key
from taxi_pipeline.ingestion.soda_client import SodaClient
from taxi_pipeline.jobs.bronze_to_silver import BronzeIncompleteError, committed_days_with_data
from taxi_pipeline.storage import LocalObjectStore, S3ObjectStore

pytestmark = pytest.mark.integration
moto = pytest.importorskip("moto")


@pytest.fixture
def s3_store():
    import boto3

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="bronze")
        yield S3ObjectStore(client, "bronze")


@pytest.fixture(params=["s3", "local"])
def store(request, tmp_path):
    """Les deux implémentations doivent se comporter à l'identique."""
    if request.param == "local":
        yield LocalObjectStore(tmp_path, "bronze")
    else:
        yield request.getfixturevalue("s3_store")


def _client(cfg, n, page_size=2):
    trips = [trip(trip_id=f"t{i:03d}", trip_start_timestamp="2023-01-02T09:00:00.000") for i in range(n)]
    from dataclasses import replace

    return SodaClient(replace(cfg.source, page_size=page_size), session=FakeSodaSession(trips))


def _keys(store):
    if isinstance(store, LocalObjectStore):
        return sorted(p.relative_to(store.base).as_posix() for p in store.base.rglob("*") if p.is_file())
    return sorted(o["Key"] for o in store.s3.list_objects_v2(Bucket="bronze").get("Contents", []))


def test_object_store_contract(store):
    store.put_json("a/b.json", {"x": 1})
    assert store.exists("a/b.json") and not store.exists("a/missing.json")
    assert store.get_json("a/b.json") == {"x": 1}
    assert store.clear_prefix("a/") == 1
    assert not store.exists("a/b.json")


def test_reingestion_removes_stale_pages(store, base_config):
    day = date(2023, 1, 2)
    assert ingest_day(day, _client(base_config, 5), store) == 5  # 3 pages
    assert ingest_day(day, _client(base_config, 2), store) == 2  # la source a changé : 1 page

    assert _keys(store) == [
        "taxi_trips/trip_date=2023-01-02/_manifest.json",
        "taxi_trips/trip_date=2023-01-02/part-00000.csv",
    ]
    assert store.get_json(manifest_key(day))["rows"] == 2


def test_committed_days_detects_interrupted_ingestion(store, base_config):
    ingest_trips(base_config, date(2023, 1, 2), date(2023, 1, 3), client=_client(base_config, 3), store=store)
    # Jour suivant : des pages écrites mais pas de manifest (crash en cours d'ingestion)
    store.put_text("taxi_trips/trip_date=2023-01-03/part-00000.csv", "partial")

    assert committed_days_with_data(store, date(2023, 1, 2), date(2023, 1, 3)) == [date(2023, 1, 2)]
    with pytest.raises(BronzeIncompleteError, match="2023-01-03"):
        committed_days_with_data(store, date(2023, 1, 2), date(2023, 1, 4))
