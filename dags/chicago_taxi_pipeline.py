"""
### Chicago Taxi Trips : pipeline médaillon

`ingest_trips_to_bronze` -> `bronze_to_silver` -> `silver_quality_checks` -> `silver_to_gold`
(`ingest_reference` alimente le référentiel des community areas utilisé par Gold).

Fenêtre de données = paramètres `start_date` (inclus) et `end_date` (exclu), modifiables
dans « Trigger DAG w/ config ». Chaque étape est idempotente : relancer une fenêtre écrase
proprement Bronze (préfixes du jour) et Silver (`replaceWhere`), et Gold est recalculé.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from taxi_pipeline.config import load_config

_cfg = load_config()
log = logging.getLogger(__name__)


def notify_failure(context) -> None:
    """Point d'accroche pour l'alerting (Slack, e-mail...) : ici un log structuré exploitable."""
    ti = context["task_instance"]
    log.error(
        "PIPELINE_FAILURE dag=%s task=%s run=%s try=%s window=%s->%s error=%r",
        ti.dag_id, ti.task_id, context["run_id"], ti.try_number,
        context["params"].get("start_date"), context["params"].get("end_date"), context.get("exception"),
    )


CLI = "python -m taxi_pipeline.cli"
WINDOW = "--start {{ params.start_date }} --end {{ params.end_date }}"

with DAG(
    dag_id="chicago_taxi_pipeline",
    description="Bronze -> Silver -> Gold sur les trajets de taxi de Chicago",
    doc_md=__doc__,
    start_date=datetime(2024, 1, 1),
    schedule=None,  # données historiques : déclenchement manuel (voir README pour un mode planifié)
    catchup=False,
    max_active_runs=1,  # deux runs concurrents écriraient les mêmes tables Delta
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "on_failure_callback": notify_failure,
    },
    params={
        "start_date": Param(_cfg.source.start_date.isoformat(), type="string", format="date"),
        "end_date": Param(_cfg.source.end_date.isoformat(), type="string", format="date"),
    },
    tags=["chicago-taxi", "medallion", "spark"],
) as dag:
    ingest_reference = BashOperator(
        task_id="ingest_reference",
        bash_command=f"{CLI} ingest-reference",
    )
    ingest_trips = BashOperator(
        task_id="ingest_trips_to_bronze",
        # Sur un retry, on reprend au premier jour non commité au lieu de re-télécharger toute la fenêtre
        bash_command=f"{CLI} ingest {WINDOW}" + "{{ ' --resume' if ti.try_number > 1 else '' }}",
        retries=3,  # API externe : erreurs réseau transitoires
        execution_timeout=timedelta(hours=2),
    )
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{CLI} silver {WINDOW}",
        execution_timeout=timedelta(hours=1),
    )
    quality_checks = BashOperator(
        task_id="silver_quality_checks",
        bash_command=f"{CLI} quality {WINDOW}",
        retries=0,  # un échec qualité n'est pas transitoire : on ne réessaie pas
    )
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{CLI} gold",
        execution_timeout=timedelta(hours=1),
    )

    ingest_trips >> bronze_to_silver >> quality_checks >> silver_to_gold
    ingest_reference >> silver_to_gold
