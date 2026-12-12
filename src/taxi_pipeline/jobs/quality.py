"""Job de contrôle qualité Silver : rapport JSON dans le datalake + échec de la tâche si un contrôle casse."""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.config import PipelineConfig
from taxi_pipeline.jobs.bronze_to_silver import QUARANTINE_TRIPS, SILVER_TRIPS, window_predicate
from taxi_pipeline.lake import read_delta, spark_session
from taxi_pipeline.quality.checks import DataQualityError, QualityReport, evaluate_quality
from taxi_pipeline.storage import ObjectStore, get_object_store

log = logging.getLogger(__name__)

REPORTS_PREFIX = "_quality_reports"


def report_key(start: date, end: date) -> str:
    return f"{REPORTS_PREFIX}/{start.isoformat()}_{end.isoformat()}.json"


def run(
    cfg: PipelineConfig,
    start: date,
    end: date,
    spark: SparkSession | None = None,
    store: ObjectStore | None = None,
) -> QualityReport:
    with spark_session("silver_quality_checks", cfg, spark) as session:
        valid = read_delta(session, cfg.storage.uri("silver", SILVER_TRIPS)).where(
            F.expr(window_predicate("trip_date", start, end))
        )
        quarantine = read_delta(session, cfg.storage.uri("silver", QUARANTINE_TRIPS)).where(
            F.expr(window_predicate("source_date", start, end))
        )
        report = evaluate_quality(valid, quarantine, cfg.quality)

    payload = {"window": {"start": start, "end": end}, "checked_at": datetime.now(timezone.utc), **report.to_dict()}
    store = store or get_object_store(cfg.storage, "silver")
    store.put_json(report_key(start, end), payload)

    for check in report.checks:
        log.info("[%s] %s : %s", "OK" if check.passed else "KO", check.name, check.detail)
    log.info("Métriques : %s", report.metrics)
    if not report.passed:
        failed = [c.name for c in report.failures]
        raise DataQualityError(f"Contrôles en échec : {failed} (rapport {store.bucket}/{report_key(start, end)})")
    return report
