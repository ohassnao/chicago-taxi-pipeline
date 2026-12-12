"""Transformations Silver -> Gold : KPIs prêts pour la BI."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def daily_revenue(silver: DataFrame) -> DataFrame:
    """Revenus et volume par jour."""
    return (
        silver.groupBy("trip_date")
        .agg(
            F.count("*").alias("nb_trips"),
            F.sum("trip_total").alias("total_revenue"),
            F.sum("fare").alias("total_fare"),
            F.sum(F.coalesce("tips", F.lit(0))).alias("total_tips"),
            F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
            F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
            F.round(F.avg("trip_miles"), 2).alias("avg_trip_miles"),
        )
        .withColumn("tip_rate", F.round(F.col("total_tips") / F.col("total_fare"), 4))
        .orderBy("trip_date")
    )


def trip_duration_by_hour(silver: DataFrame) -> DataFrame:
    """Durée des trajets par jour de semaine et heure de prise en charge (heatmap BI)."""
    return (
        silver.groupBy("day_of_week_num", "day_of_week", "trip_hour")
        .agg(
            F.count("*").alias("nb_trips"),
            F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
            F.round(F.percentile_approx("trip_minutes", 0.5), 2).alias("median_trip_minutes"),
            F.round(F.avg("trip_miles"), 2).alias("avg_trip_miles"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
        )
        .orderBy("day_of_week_num", "trip_hour")
    )


def top_pickup_areas(silver: DataFrame, community_areas: DataFrame, top_n: int = 20) -> DataFrame:
    """Top des zones de prise en charge, enrichies avec le nom de la community area."""
    by_area = (
        silver.where(F.col("pickup_community_area").isNotNull())
        .groupBy("pickup_community_area")
        .agg(
            F.count("*").alias("nb_trips"),
            F.sum("trip_total").alias("total_revenue"),
            F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
            F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
        )
    )
    total = by_area.agg(F.sum("nb_trips").alias("_all_trips"))
    rank_window = Window.orderBy(F.col("nb_trips").desc(), F.col("pickup_community_area"))
    areas = community_areas.select(
        F.col("community_area").cast("int").alias("pickup_community_area"),
        F.col("community_area_name").alias("pickup_area_name"),
    )
    return (
        by_area.join(F.broadcast(areas), "pickup_community_area", "left")  # 77 lignes : broadcast
        .crossJoin(total)
        .withColumn("share_of_trips", F.round(F.col("nb_trips") / F.col("_all_trips"), 4))
        .withColumn("rank", F.row_number().over(rank_window))
        .where(F.col("rank") <= top_n)
        .select(
            "rank", "pickup_community_area",
            F.coalesce("pickup_area_name", F.lit("Unknown")).alias("pickup_area_name"),
            "nb_trips", "share_of_trips", "total_revenue", "avg_trip_total", "avg_trip_minutes",
        )
        .orderBy("rank")
    )


def payment_type_breakdown(silver: DataFrame) -> DataFrame:
    """Répartition par moyen de paiement."""
    return (
        silver.groupBy(F.coalesce("payment_type", F.lit("Unknown")).alias("payment_type"))
        .agg(
            F.count("*").alias("nb_trips"),
            F.sum("trip_total").alias("total_revenue"),
            F.round(F.avg(F.coalesce("tips", F.lit(0))), 2).alias("avg_tip"),
        )
        .orderBy(F.col("nb_trips").desc())
    )
