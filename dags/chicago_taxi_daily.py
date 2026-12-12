"""
### Chicago Taxi Trips : pipeline incrémental quotidien

Chaque run traite **son propre jour** (`data_interval_start` → `data_interval_end`) :

`ingest_trips_to_bronze` -> `bronze_to_silver` (MERGE sur `trip_id`) -> `silver_quality_checks`
-> `silver_to_gold` (MERGE de `daily_revenue` sur `trip_date`, tables globales recalculées).

Le dataset est historique (2013-2023) : `catchup=True` sur 2023 rejoue les jours un par un
(backfill), exactement comme le ferait un pipeline de production qui aurait pris du retard.
Le DAG est **en pause à la création** : on l'active explicitement, et jamais en même temps
que le DAG manuel `chicago_taxi_pipeline` (les deux écrivent dans les mêmes tables Delta).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)


def notify_failure(context) -> None:
    """Point d'accroche pour l'alerting (Slack, e-mail...) : ici un log structuré exploitable."""
    ti = context["task_instance"]
    log.error(
        "PIPELINE_FAILURE dag=%s task=%s run=%s try=%s day=%s error=%r",
        ti.dag_id, ti.task_id, context["run_id"], ti.try_number, context["ds"], context.get("exception"),
    )


CLI = "python -m taxi_pipeline.cli"
DAY = "--start {{ data_interval_start | ds }} --end {{ data_interval_end | ds }}"

with DAG(
    dag_id="chicago_taxi_daily",
    description="Incrémental quotidien : Silver et Gold mis à jour par MERGE Delta",
    doc_md=__doc__,
    schedule="@daily",
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 12, 31),  # fin du dataset : pas de runs vides au-delà
    catchup=True,
    is_paused_upon_creation=True,
    max_active_runs=1,  # les jours sont traités dans l'ordre, un à la fois
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "on_failure_callback": notify_failure,
    },
    tags=["chicago-taxi", "medallion", "spark", "incremental"],
) as dag:
    ingest_reference = BashOperator(
        task_id="ingest_reference",
        bash_command=f"{CLI} ingest-reference",
    )
    ingest_trips = BashOperator(
        task_id="ingest_trips_to_bronze",
        bash_command=f"{CLI} ingest {DAY}",
        retries=3,  # API externe : erreurs réseau transitoires
        execution_timeout=timedelta(minutes=30),
    )
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{CLI} silver {DAY} --merge",
        execution_timeout=timedelta(minutes=30),
    )
    quality_checks = BashOperator(
        task_id="silver_quality_checks",
        bash_command=f"{CLI} quality {DAY}",
        retries=0,  # un échec qualité n'est pas transitoire : on ne réessaie pas
    )
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{CLI} gold {DAY}",
        execution_timeout=timedelta(minutes=30),
    )

    ingest_trips >> bronze_to_silver >> quality_checks >> silver_to_gold
    ingest_reference >> silver_to_gold
