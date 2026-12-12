"""Ingestion Bronze : fichiers CSV bruts, non modifiés, partitionnés par jour de début de trajet.

Protocole de commit par jour :
  1. le préfixe du jour est vidé (ré-ingestion idempotente) ;
  2. les pages CSV sont écrites ;
  3. le `_manifest.json` est écrit EN DERNIER : il marque le jour comme complet.
Silver ne lit que les jours qui ont un manifest : une ingestion interrompue n'est jamais consommée.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from taxi_pipeline.config import PipelineConfig
from taxi_pipeline.ingestion.soda_client import SodaClient
from taxi_pipeline.storage import ObjectStore, get_object_store

log = logging.getLogger(__name__)

TRIPS_PREFIX = "taxi_trips"
MANIFEST_NAME = "_manifest.json"
REFERENCE_KEY = "reference/community_areas/community_areas.csv"
REFERENCE_LOCAL = Path(__file__).resolve().parents[3] / "data" / "reference" / "community_areas.csv"


class EmptyIngestionError(RuntimeError):
    pass


def daterange(start: date, end: date):
    day = start
    while day < end:
        yield day
        day += timedelta(days=1)


def day_prefix(day: date) -> str:
    return f"{TRIPS_PREFIX}/trip_date={day.isoformat()}/"


def manifest_key(day: date) -> str:
    return f"{day_prefix(day)}{MANIFEST_NAME}"


def ingest_day(day: date, client: SodaClient, store: ObjectStore) -> int:
    prefix = day_prefix(day)
    store.clear_prefix(prefix)

    start = datetime.combine(day, time.min)
    end = start + timedelta(days=1)
    total, pages = 0, 0
    for page in client.iter_pages(start, end):
        store.put_text(f"{prefix}part-{page.number:05d}.csv", page.body)
        total += page.rows
        pages += 1

    # Fichier préfixé "_" : ignoré par Spark à la lecture ; c'est le marqueur de commit du jour
    store.put_json(
        manifest_key(day),
        {
            "source": client.cfg.dataset_url,
            "where": client.where_clause(start, end),
            "trip_date": day.isoformat(),
            "rows": total,
            "pages": pages,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    log.info("Bronze %s : %s lignes en %s page(s)", day, total, pages)
    return total


def ingest_trips(
    cfg: PipelineConfig,
    start: date,
    end: date,
    client: SodaClient | None = None,
    store: ObjectStore | None = None,
    resume: bool = False,
) -> dict[str, int]:
    """Ingère chaque jour de [start, end).

    resume=True : les jours déjà commités (manifest présent) ne sont pas re-téléchargés. Utilisé par
    les retries Airflow pour repartir du jour en échec au lieu de toute la fenêtre. Par défaut, une
    exécution normale ré-ingère tout (rafraîchissement idempotent).
    """
    client = client or SodaClient(cfg.source)
    store = store or get_object_store(cfg.storage, "bronze")
    counts = {}
    for day in daterange(start, end):
        if resume and store.exists(manifest_key(day)):
            counts[day.isoformat()] = store.get_json(manifest_key(day))["rows"]
            log.info("Bronze %s : déjà commité, ignoré (reprise)", day)
            continue
        counts[day.isoformat()] = ingest_day(day, client, store)
    total = sum(counts.values())
    log.info("Ingestion terminée : %s lignes sur %s jour(s)", total, len(counts))
    if total == 0:
        raise EmptyIngestionError(f"Aucune donnée récupérée entre {start} et {end} : vérifier la fenêtre ou l'API.")
    return counts


def ingest_reference(cfg: PipelineConfig, local_path: Path = REFERENCE_LOCAL, store: ObjectStore | None = None) -> None:
    """Dépose le référentiel des 77 community areas de Chicago dans Bronze."""
    store = store or get_object_store(cfg.storage, "bronze")
    store.put_text(REFERENCE_KEY, local_path.read_text(encoding="utf-8"))
    log.info("Référentiel déposé dans %s/%s", store.bucket, REFERENCE_KEY)
