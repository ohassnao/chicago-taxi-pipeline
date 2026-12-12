from datetime import date, datetime

import pytest
import requests

from helpers import FakeSodaSession, soda_csv, trip
from taxi_pipeline.config import SourceConfig
from taxi_pipeline.contracts import SchemaContractError
from taxi_pipeline.ingestion import soda_client
from taxi_pipeline.ingestion.bronze import EmptyIngestionError, daterange, ingest_day, ingest_trips
from taxi_pipeline.ingestion.soda_client import PaginationError, SodaClient, count_csv_rows
from taxi_pipeline.storage import LocalObjectStore


class RecordingStore:
    """Doublure minimale : enregistre l'ordre des opérations pour vérifier le protocole de commit."""

    bucket = "bronze"

    def __init__(self):
        self.objects, self.ops = {}, []

    def clear_prefix(self, prefix):
        self.ops.append(("clear", prefix))

    def put_text(self, key, body, content_type="text/csv"):
        self.ops.append(("put", key))
        self.objects[key] = body

    def put_json(self, key, payload):
        self.ops.append(("put", key))
        self.objects[key] = payload


def _source(page_size=2):
    return SourceConfig(
        dataset_url="https://example.org/resource/x.csv",
        timestamp_column="trip_start_timestamp",
        order_column="trip_id",
        page_size=page_size,
        start_date=date(2023, 1, 2),
        end_date=date(2023, 1, 3),
    )


def _trips(n, day="2023-01-02"):
    return [trip(trip_id=f"t{i:03d}", trip_start_timestamp=f"{day}T08:00:00.000") for i in range(n)]


def test_count_csv_rows_handles_quoted_commas_and_empty_bodies():
    assert count_csv_rows(soda_csv(_trips(3))) == 3
    assert count_csv_rows(soda_csv([])) == 0
    assert count_csv_rows("") == 0


def test_where_clause_and_params():
    client = SodaClient(_source(), session=FakeSodaSession([]))
    params = client.build_params(datetime(2023, 1, 2), datetime(2023, 1, 3), offset=4)
    assert params["$where"] == (
        "trip_start_timestamp >= '2023-01-02T00:00:00' AND trip_start_timestamp < '2023-01-03T00:00:00'"
    )
    assert params["$order"] == "trip_id"  # tri stable = pagination fiable
    assert (params["$limit"], params["$offset"]) == (2, 4)


@pytest.mark.parametrize(("total", "expected_pages", "expected_calls"), [(5, [2, 2, 1], 3), (4, [2, 2], 3), (0, [], 1)])
def test_pagination(total, expected_pages, expected_calls):
    session = FakeSodaSession(_trips(total))
    client = SodaClient(_source(page_size=2), session=session)
    pages = list(client.iter_pages(datetime(2023, 1, 2), datetime(2023, 1, 3)))
    assert [p.rows for p in pages] == expected_pages
    assert len(session.calls) == expected_calls
    assert [c["$offset"] for c in session.calls] == [2 * i for i in range(expected_calls)]


def test_pagination_guard_against_infinite_loop(monkeypatch):
    class OffsetIgnoringSession(FakeSodaSession):
        def get(self, url, params, timeout):
            return super().get(url, {**params, "$offset": 0}, timeout)

    monkeypatch.setattr(soda_client, "MAX_PAGES_PER_WINDOW", 5)
    client = SodaClient(_source(page_size=2), session=OffsetIgnoringSession(_trips(3)))
    with pytest.raises(PaginationError):
        list(client.iter_pages(datetime(2023, 1, 2), datetime(2023, 1, 3)))


def test_schema_change_in_api_is_rejected_before_writing():
    columns_without_fare = [c for c in soda_csv([]).strip().replace('"', "").split(",") if c != "fare"]
    store = RecordingStore()
    client = SodaClient(_source(), session=FakeSodaSession(_trips(1), columns=columns_without_fare))
    with pytest.raises(SchemaContractError, match="fare"):
        ingest_day(date(2023, 1, 2), client, store)
    assert not any(key.endswith(".csv") for key in store.objects)  # rien n'atteint le datalake
    assert not any(key.endswith("_manifest.json") for key in store.objects)


def test_ingest_day_commit_protocol():
    store = RecordingStore()
    client = SodaClient(_source(page_size=2), session=FakeSodaSession(_trips(3)))
    assert ingest_day(date(2023, 1, 2), client, store) == 3

    prefix = "taxi_trips/trip_date=2023-01-02/"
    assert store.ops == [
        ("clear", prefix),  # 1. idempotence : on repart d'un préfixe vide
        ("put", f"{prefix}part-00000.csv"),
        ("put", f"{prefix}part-00001.csv"),
        ("put", f"{prefix}_manifest.json"),  # 3. le manifest (marqueur de commit) en dernier
    ]
    assert store.objects[f"{prefix}_manifest.json"]["rows"] == 3


def test_empty_window_fails_loudly(base_config):
    with pytest.raises(EmptyIngestionError):
        ingest_trips(
            base_config,
            date(2023, 1, 2),
            date(2023, 1, 4),
            client=SodaClient(_source(), session=FakeSodaSession([])),
            store=RecordingStore(),
        )


def test_daterange_end_is_exclusive():
    days = list(daterange(date(2023, 1, 30), date(2023, 2, 2)))
    assert days == [date(2023, 1, 30), date(2023, 1, 31), date(2023, 2, 1)]


class FlakySession(FakeSodaSession):
    """Coupe la connexion en cours de lecture sur les `failures` premiers appels."""

    def __init__(self, trips, failures):
        super().__init__(trips)
        self.failures = failures

    def get(self, url, params, timeout):
        if self.failures:
            self.failures -= 1
            raise requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead")
        return super().get(url, params, timeout)


def test_page_is_retried_when_connection_breaks_mid_read(monkeypatch):
    monkeypatch.setattr(soda_client, "PAGE_BACKOFF_SECONDS", 0)
    client = SodaClient(_source(), session=FlakySession(_trips(1), failures=2))
    pages = list(client.iter_pages(datetime(2023, 1, 2), datetime(2023, 1, 3)))
    assert [p.rows for p in pages] == [1]


def test_page_retry_gives_up_after_max_attempts(monkeypatch):
    monkeypatch.setattr(soda_client, "PAGE_BACKOFF_SECONDS", 0)
    session = FlakySession(_trips(1), failures=soda_client.PAGE_ATTEMPTS)
    with pytest.raises(requests.exceptions.ChunkedEncodingError):
        list(SodaClient(_source(), session=session).iter_pages(datetime(2023, 1, 2), datetime(2023, 1, 3)))


def test_resume_skips_committed_days(tmp_path, base_config):
    store = LocalObjectStore(tmp_path, "bronze")
    trips = _trips(3, day="2023-01-02") + _trips(2, day="2023-01-03")
    first_client = SodaClient(_source(), session=FakeSodaSession(trips))
    ingest_trips(base_config, date(2023, 1, 2), date(2023, 1, 3), client=first_client, store=store)

    session = FakeSodaSession(trips)
    counts = ingest_trips(
        base_config, date(2023, 1, 2), date(2023, 1, 4),
        client=SodaClient(_source(), session=session), store=store, resume=True,
    )
    assert counts == {"2023-01-02": 3, "2023-01-03": 2}  # le jour repris garde son compte du manifest
    assert {c["$where"].split("'")[1][:10] for c in session.calls} == {"2023-01-03"}  # seul le jour manquant est appelé
