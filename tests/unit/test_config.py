from dataclasses import replace
from datetime import date

import pytest

from taxi_pipeline.config import ConfigError, QualityThresholds, load_config, validate_config
from taxi_pipeline.contracts import missing_columns


def test_repo_config_is_valid():
    cfg = load_config()
    assert cfg.source.start_date < cfg.source.end_date
    assert cfg.storage.uri("silver", "taxi_trips") == "s3a://silver/taxi_trips"


def test_secrets_come_from_environment(monkeypatch):
    monkeypatch.setenv("MINIO_ROOT_USER", "user-from-env")
    monkeypatch.setenv("SODA_APP_TOKEN", "token-from-env")
    cfg = load_config()
    assert cfg.storage.access_key == "user-from-env"
    assert cfg.source.app_token == "token-from-env"


def test_local_root_switches_uris_to_filesystem(monkeypatch, tmp_path):
    monkeypatch.setenv("DATALAKE_LOCAL_ROOT", str(tmp_path))
    uri = load_config().storage.uri("gold", "daily_revenue")
    assert uri.startswith("file://") and uri.endswith("/gold/daily_revenue")


@pytest.mark.parametrize(
    "mutate",
    [
        lambda c: replace(c, source=replace(c.source, start_date=date(2023, 2, 1), end_date=date(2023, 1, 1))),
        lambda c: replace(c, source=replace(c.source, page_size=0)),
        lambda c: replace(c, quality=QualityThresholds(min_rows=1, max_reject_ratio=1.5)),
        lambda c: replace(c, storage=replace(c.storage, gold_bucket=c.storage.silver_bucket)),
        lambda c: replace(c, top_n_pickup_areas=0),
        lambda c: replace(c, silver_batch_days=0),
    ],
)
def test_invalid_config_is_refused(mutate):
    with pytest.raises(ConfigError):
        validate_config(mutate(load_config()))


def test_missing_or_malformed_config_file(tmp_path):
    with pytest.raises(ConfigError, match="introuvable"):
        load_config(tmp_path / "absent.yaml")
    bad = tmp_path / "bad.yaml"
    bad.write_text("source: {}\n")
    with pytest.raises(ConfigError, match="mal formée"):
        load_config(bad)


def test_unknown_layer_is_refused():
    with pytest.raises(ConfigError):
        load_config().storage.uri("platinum", "x")


def test_contract_is_case_and_whitespace_insensitive():
    assert missing_columns([" TRIP_ID ", "fare"], required=["trip_id", "fare", "tips"]) == ["tips"]


@pytest.mark.parametrize(
    ("start", "end", "size", "expected"),
    [
        (date(2023, 1, 1), date(2023, 1, 8), 7, [(date(2023, 1, 1), date(2023, 1, 8))]),
        (
            date(2023, 1, 1), date(2023, 1, 10), 7,
            [(date(2023, 1, 1), date(2023, 1, 8)), (date(2023, 1, 8), date(2023, 1, 10))],
        ),
        (
            date(2023, 1, 1), date(2023, 1, 3), 1,
            [(date(2023, 1, 1), date(2023, 1, 2)), (date(2023, 1, 2), date(2023, 1, 3))],
        ),
    ],
)
def test_window_batches_cover_window_without_gap_or_overlap(start, end, size, expected):
    from taxi_pipeline.jobs.bronze_to_silver import window_batches

    assert window_batches(start, end, size) == expected


def test_quarter_is_split_into_weekly_batches():
    from taxi_pipeline.jobs.bronze_to_silver import window_batches

    batches = window_batches(date(2023, 1, 1), date(2023, 4, 1), 7)
    assert len(batches) == 13 and batches[0][0] == date(2023, 1, 1) and batches[-1][1] == date(2023, 4, 1)
