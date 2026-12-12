"""Job Spark Silver -> Gold : KPIs réconciliés avec Silver avant publication.

- mode complet (défaut, DAG manuel) : les 4 tables sont recalculées sur tout Silver ;
- mode incrémental (fenêtre [start, end[, DAG quotidien) : seuls les jours de la fenêtre sont
  recalculés dans `daily_revenue` puis fusionnés (MERGE sur `trip_date`). Les tables globales
  (classement des zones, profil horaire, mix de paiement) dépendent de tout l'historique : elles
  restent recalculées, ce qui est peu coûteux à ce volume.

Le même job publie le schéma en étoile (`gold/star/`) : `fact_trips` + 4 dimensions. Avant écriture,
la table de faits est réconciliée avec Silver et l'intégrité référentielle est vérifiée (aucune clé
orpheline). En incrémental, seuls les jours de la fenêtre sont remplacés dans `fact_trips`.
"""

from __future__ import annotations

import logging
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.config import PipelineConfig
from taxi_pipeline.ingestion.bronze import REFERENCE_KEY
from taxi_pipeline.jobs.bronze_to_silver import SILVER_TRIPS, window_predicate
from taxi_pipeline.lake import merge_delta, read_delta, spark_session, write_delta
from taxi_pipeline.quality.checks import ReconciliationError, reconcile_gold
from taxi_pipeline.transformations import gold, star

log = logging.getLogger(__name__)

GOLD_TABLES = ("daily_revenue", "trip_duration_by_hour", "top_pickup_areas", "payment_type_breakdown")
STAR_PREFIX = "star"


def star_uri(cfg: PipelineConfig, table: str) -> str:
    return cfg.storage.uri("gold", f"{STAR_PREFIX}/{table}")


def publish_star_schema(session: SparkSession, cfg: PipelineConfig, silver, scope, areas,
                        start: date | None, end: date | None) -> None:
    """Schéma en étoile : contrôles (réconciliation + intégrité référentielle) puis écriture."""
    known_areas = [int(r.community_area) for r in areas.select("community_area").collect()]
    dims = {
        "dim_date": star.dim_date(silver),
        "dim_community_area": star.dim_community_area(areas),
        "dim_payment_type": star.dim_payment_type(silver),
        "dim_company": star.dim_company(silver),
    }
    fact = star.fact_trips(scope, known_areas)

    expected = scope.agg(F.count("*").alias("n"), F.sum("trip_total").alias("rev")).first()
    actual = fact.agg(F.count("*").alias("n"), F.sum("trip_total").alias("rev")).first()
    orphans = star.orphan_counts(fact, dims)
    if (expected["n"], expected["rev"]) != (actual["n"], actual["rev"]) or any(orphans.values()):
        raise ReconciliationError(
            f"Schéma en étoile invalide : Silver={tuple(expected)} faits={tuple(actual)} orphelins={orphans}"
        )
    log.info("Schéma en étoile OK : %s faits, aucune clé orpheline", actual["n"])

    for name, df in dims.items():
        write_delta(df.coalesce(1), star_uri(cfg, name))
    if start is not None and end is not None:
        lo, hi = start.strftime("%Y%m%d"), end.strftime("%Y%m%d")
        write_delta(fact, star_uri(cfg, "fact_trips"), partition_by="date_key",
                    replace_where=f"date_key >= {lo} AND date_key < {hi}")
    else:
        write_delta(fact, star_uri(cfg, "fact_trips"), partition_by="date_key")


def run(
    cfg: PipelineConfig,
    spark: SparkSession | None = None,
    start: date | None = None,
    end: date | None = None,
) -> None:
    incremental = start is not None and end is not None
    with spark_session("silver_to_gold", cfg, spark) as session:
        silver = read_delta(session, cfg.storage.uri("silver", SILVER_TRIPS)).cache()  # lu 5 fois
        try:
            areas = session.read.option("header", True).csv(cfg.storage.uri("bronze", REFERENCE_KEY))
            scope = silver.where(F.expr(window_predicate("trip_date", start, end))) if incremental else silver
            daily = gold.daily_revenue(scope)
            # Garde-fou avant publication : aucun trajet ni dollar perdu/dupliqué par l'agrégation
            log.info("Réconciliation Silver/Gold OK : %s", reconcile_gold(scope, daily))

            if incremental:
                merge_delta(session, daily.coalesce(1), cfg.storage.uri("gold", "daily_revenue"),
                            keys=["trip_date"], scope=window_predicate("t.trip_date", start, end))
            else:
                write_delta(daily.coalesce(1), cfg.storage.uri("gold", "daily_revenue"))

            global_tables = {
                "trip_duration_by_hour": gold.trip_duration_by_hour(silver),
                "top_pickup_areas": gold.top_pickup_areas(silver, areas, cfg.top_n_pickup_areas),
                "payment_type_breakdown": gold.payment_type_breakdown(silver),
            }
            for name, df in global_tables.items():
                write_delta(df.coalesce(1), cfg.storage.uri("gold", name))

            publish_star_schema(session, cfg, silver, scope, areas, start, end)
        finally:
            silver.unpersist()
    log.info("Gold publié (%s)", f"incrémental [{start}, {end}[" if incremental else "recalcul complet")
