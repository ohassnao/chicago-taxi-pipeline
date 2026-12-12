"""Job Spark Silver -> Gold : recalcul complet des KPIs, réconciliés avec Silver avant publication."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from taxi_pipeline.config import PipelineConfig
from taxi_pipeline.ingestion.bronze import REFERENCE_KEY
from taxi_pipeline.jobs.bronze_to_silver import SILVER_TRIPS
from taxi_pipeline.lake import read_delta, spark_session, write_delta
from taxi_pipeline.quality.checks import reconcile_gold
from taxi_pipeline.transformations import gold

log = logging.getLogger(__name__)

GOLD_TABLES = ("daily_revenue", "trip_duration_by_hour", "top_pickup_areas", "payment_type_breakdown")


def run(cfg: PipelineConfig, spark: SparkSession | None = None) -> None:
    with spark_session("silver_to_gold", cfg, spark) as session:
        silver = read_delta(session, cfg.storage.uri("silver", SILVER_TRIPS)).cache()  # lu 5 fois
        try:
            areas = session.read.option("header", True).csv(cfg.storage.uri("bronze", REFERENCE_KEY))
            tables = {
                "daily_revenue": gold.daily_revenue(silver),
                "trip_duration_by_hour": gold.trip_duration_by_hour(silver),
                "top_pickup_areas": gold.top_pickup_areas(silver, areas, cfg.top_n_pickup_areas),
                "payment_type_breakdown": gold.payment_type_breakdown(silver),
            }
            # Garde-fou avant publication : aucun trajet ni dollar perdu/dupliqué par l'agrégation
            log.info("Réconciliation Silver/Gold OK : %s", reconcile_gold(silver, tables["daily_revenue"]))
            for name, df in tables.items():
                write_delta(df.coalesce(1), cfg.storage.uri("gold", name))
        finally:
            silver.unpersist()
