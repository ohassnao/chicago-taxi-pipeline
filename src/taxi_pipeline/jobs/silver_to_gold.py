"""Job Spark Silver -> Gold : KPIs réconciliés avec Silver avant publication.

- mode complet (défaut, DAG manuel) : les 4 tables sont recalculées sur tout Silver ;
- mode incrémental (fenêtre [start, end[, DAG quotidien) : seuls les jours de la fenêtre sont
  recalculés dans `daily_revenue` puis fusionnés (MERGE sur `trip_date`). Les tables globales
  (classement des zones, profil horaire, mix de paiement) dépendent de tout l'historique : elles
  restent recalculées, ce qui est peu coûteux à ce volume.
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
from taxi_pipeline.quality.checks import reconcile_gold
from taxi_pipeline.transformations import gold

log = logging.getLogger(__name__)

GOLD_TABLES = ("daily_revenue", "trip_duration_by_hour", "top_pickup_areas", "payment_type_breakdown")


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
        finally:
            silver.unpersist()
    log.info("Gold publié (%s)", f"incrémental [{start}, {end}[" if incremental else "recalcul complet")
