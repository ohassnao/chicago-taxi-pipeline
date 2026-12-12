"""Job Spark Bronze -> Silver (+ quarantaine).

- ne lit que les jours Bronze « commités » (manifest présent) : jamais de données partielles ;
- traite la fenêtre par lots de N jours (mémoire bornée, même sur un trimestre) ;
- écrit Silver et la quarantaine en Delta avec `replaceWhere` : rejouer une fenêtre = même résultat ;
- mode `merge` (DAG quotidien) : Silver est mis à jour par MERGE sur `trip_id` (upsert) au lieu
  d'être remplacé, ce qui absorbe les corrections tardives de la source sans doublon.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.config import PipelineConfig
from taxi_pipeline.ingestion.bronze import TRIPS_PREFIX, daterange, day_prefix, manifest_key
from taxi_pipeline.lake import compact, merge_delta, spark_session, write_delta
from taxi_pipeline.storage import ObjectStore, get_object_store
from taxi_pipeline.transformations.silver import label_trips, split_valid_rejected

log = logging.getLogger(__name__)

SILVER_TRIPS = "taxi_trips"
QUARANTINE_TRIPS = "quarantine/taxi_trips"


class BronzeIncompleteError(RuntimeError):
    pass


def window_predicate(column: str, start: date, end: date) -> str:
    return f"{column} >= '{start.isoformat()}' AND {column} < '{end.isoformat()}'"


def committed_days_with_data(store: ObjectStore, start: date, end: date) -> list[date]:
    """Vérifie que chaque jour de la fenêtre a été entièrement ingéré et renvoie ceux qui ont des lignes."""
    days = list(daterange(start, end))
    missing = [d.isoformat() for d in days if not store.exists(manifest_key(d))]
    if missing:
        raise BronzeIncompleteError(
            f"Jours Bronze non ingérés ou ingestion interrompue (manifest absent) : {missing}. "
            "Relancer la tâche d'ingestion sur cette fenêtre."
        )
    with_data = [d for d in days if int(store.get_json(manifest_key(d)).get("rows", 0)) > 0]
    if not with_data:
        raise BronzeIncompleteError(f"Aucune ligne en Bronze entre {start} et {end}.")
    return with_data


def window_batches(start: date, end: date, size_days: int) -> list[tuple[date, date]]:
    """Découpe [start, end[ en sous-fenêtres contiguës de `size_days` jours (la dernière peut être plus courte)."""
    batches, cursor = [], start
    while cursor < end:
        batch_end = min(cursor + timedelta(days=size_days), end)
        batches.append((cursor, batch_end))
        cursor = batch_end
    return batches


def _process_batch(
    session: SparkSession, cfg: PipelineConfig, start: date, end: date, days: list[date], merge: bool = False
) -> None:
    bronze_root = cfg.storage.uri("bronze", TRIPS_PREFIX)
    day_paths = [cfg.storage.uri("bronze", day_prefix(d)) for d in days]

    # Tout en string : pas d'inferSchema (coûteux, instable). Typage explicite dans cast_columns.
    raw = (
        session.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .option("basePath", bronze_root)
        .csv(day_paths)
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # Réutilisé deux fois (valides + quarantaine) : mis en cache le temps des deux écritures
    labeled = label_trips(raw, cfg.rules).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        valid, quarantine = split_valid_rejected(labeled)
        valid = valid.where(F.expr(window_predicate("trip_date", start, end)))
        silver_path = cfg.storage.uri("silver", SILVER_TRIPS)
        if merge:
            merge_delta(session, valid, silver_path, keys=["trip_id"], partition_by="trip_date",
                        scope=window_predicate("t.trip_date", start, end))
        else:
            write_delta(valid, silver_path, partition_by="trip_date",
                        replace_where=window_predicate("trip_date", start, end))
        write_delta(
            quarantine,
            cfg.storage.uri("silver", QUARANTINE_TRIPS),
            partition_by="source_date",
            replace_where=window_predicate("source_date", start, end),
        )
    finally:
        labeled.unpersist()
    log.info("Lot [%s, %s[ écrit (%s jour(s) avec données)", start, end, len(days))


def run(
    cfg: PipelineConfig,
    start: date,
    end: date,
    spark: SparkSession | None = None,
    store: ObjectStore | None = None,
    merge: bool = False,
) -> None:
    store = store or get_object_store(cfg.storage, "bronze")
    # Validation de TOUTE la fenêtre avant d'écrire quoi que ce soit (fail fast)
    days = committed_days_with_data(store, start, end)
    batches = window_batches(start, end, cfg.silver_batch_days)

    with spark_session("bronze_to_silver", cfg, spark) as session:
        # Traitement par lots : mémoire bornée, et chaque lot est une transaction Delta indépendante.
        # Si un lot échoue, la relance réécrit les lots déjà faits à l'identique (replaceWhere).
        for batch_start, batch_end in batches:
            batch_days = [d for d in days if batch_start <= d < batch_end]
            if batch_days:
                _process_batch(session, cfg, batch_start, batch_end, batch_days, merge=merge)

        compact(session, cfg.storage.uri("silver", SILVER_TRIPS), where=window_predicate("trip_date", start, end))
    log.info("Silver et quarantaine écrits : %s jour(s), %s lot(s) [%s, %s[", len(days), len(batches), start, end)
