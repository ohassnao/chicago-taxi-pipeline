"""Intégrité du DAG Airflow : import sans erreur, graphe et politique de retries attendus."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
pytest.importorskip("airflow")

DAGS_FOLDER = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def bag():
    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
    assert dag_bag.import_errors == {}
    return dag_bag


@pytest.fixture(scope="module")
def dag(bag):
    return bag.get_dag("chicago_taxi_pipeline")


@pytest.fixture(scope="module")
def daily_dag(bag):
    return bag.get_dag("chicago_taxi_daily")


def test_dag_structure(dag):
    assert {t.task_id for t in dag.tasks} == {
        "ingest_reference", "ingest_trips_to_bronze", "bronze_to_silver", "silver_quality_checks", "silver_to_gold"
    }
    upstream = {t.task_id: t.upstream_task_ids for t in dag.tasks}
    assert upstream["bronze_to_silver"] == {"ingest_trips_to_bronze"}
    assert upstream["silver_quality_checks"] == {"bronze_to_silver"}
    assert upstream["silver_to_gold"] == {"silver_quality_checks", "ingest_reference"}


def test_dag_policies(dag):
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.get_task("silver_quality_checks").retries == 0  # un échec qualité n'est pas transitoire
    assert dag.get_task("ingest_trips_to_bronze").retries >= 1  # API externe : erreurs transitoires
    assert {"start_date", "end_date"} <= set(dag.params.keys())


def test_daily_dag_is_incremental(daily_dag):
    assert daily_dag.timetable.summary in {"@daily", "0 0 * * *"}  # Airflow normalise @daily en cron
    assert daily_dag.catchup is True  # backfill jour par jour sur 2023
    assert daily_dag.is_paused_upon_creation is True  # jamais lancé par surprise à côté du DAG manuel
    assert daily_dag.max_active_runs == 1
    assert "--merge" in daily_dag.get_task("bronze_to_silver").bash_command
    assert "data_interval_start" in daily_dag.get_task("silver_to_gold").bash_command  # Gold incrémental
    upstream = {t.task_id: t.upstream_task_ids for t in daily_dag.tasks}
    assert upstream["silver_to_gold"] == {"silver_quality_checks", "ingest_reference"}
