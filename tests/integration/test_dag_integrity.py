"""Intégrité du DAG Airflow : import sans erreur, graphe et politique de retries attendus."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
pytest.importorskip("airflow")

DAGS_FOLDER = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
    assert bag.import_errors == {}
    return bag.get_dag("chicago_taxi_pipeline")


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
