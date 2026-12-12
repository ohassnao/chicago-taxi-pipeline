"""Modèle dimensionnel (schéma en étoile, Kimball) construit à partir de Silver.

    fact_trips ──► dim_date            (date_key = yyyymmdd)
               ──► dim_community_area  (pickup_area_key, dropoff_area_key = numéro officiel de la zone)
               ──► dim_payment_type    (payment_type_key)
               ──► dim_company         (company_key)

Clés de substitution déterministes : clé naturelle quand elle existe (date, numéro de zone), sinon
un hash stable du libellé (`xxhash64`). Une même valeur donne toujours la même clé d'un run à l'autre,
ce qui rend le modèle compatible avec le mode incrémental sans table de correspondance.
Les valeurs absentes pointent vers le membre « Unknown » (clé -1), comme le veut Kimball.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from taxi_pipeline.transformations.silver import AIRPORT_COMMUNITY_AREAS

UNKNOWN_KEY = -1
UNKNOWN_LABEL = "Unknown"
STAR_TABLES = ("fact_trips", "dim_date", "dim_community_area", "dim_payment_type", "dim_company")


def date_key(col: str | Column) -> Column:
    """2023-01-02 -> 20230102 (entier, lisible et triable)."""
    return F.date_format(col, "yyyyMMdd").cast("int")


def label_key(col: str) -> Column:
    """Clé de substitution stable pour un libellé (null -> libellé Unknown -> même clé partout)."""
    return F.xxhash64(F.coalesce(F.col(col), F.lit(UNKNOWN_LABEL)))


def area_key(col: str, known_areas: list[int]) -> Column:
    """Numéro de zone officiel ; absent ou hors référentiel -> membre Unknown (jamais de clé orpheline)."""
    return F.when(F.col(col).isin(*known_areas), F.col(col)).otherwise(F.lit(UNKNOWN_KEY))


def fact_trips(silver: DataFrame, known_areas: list[int]) -> DataFrame:
    """Une ligne par trajet : clés étrangères + mesures additives. `taxi_id` reste en dimension dégénérée."""
    return silver.select(
        "trip_id",
        date_key("trip_date").alias("date_key"),
        "trip_hour",
        area_key("pickup_community_area", known_areas).alias("pickup_area_key"),
        area_key("dropoff_community_area", known_areas).alias("dropoff_area_key"),
        label_key("payment_type").alias("payment_type_key"),
        label_key("company").alias("company_key"),
        "taxi_id",
        "trip_start_timestamp",
        "trip_seconds",
        "trip_minutes",
        "trip_miles",
        "fare",
        "tips",
        "tolls",
        "extras",
        "trip_total",
        "is_airport_pickup",
    )


def dim_date(silver: DataFrame) -> DataFrame:
    """Calendrier continu (sans trou) du premier au dernier jour présent dans Silver."""
    bounds = silver.agg(F.min("trip_date").alias("lo"), F.max("trip_date").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
    return days.select(
        date_key("date").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        F.date_format("date", "EEEE").alias("day_of_week"),
        F.dayofweek("date").alias("day_of_week_num"),  # 1 = dimanche (convention Spark)
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    ).orderBy("date_key")


def dim_community_area(areas: DataFrame) -> DataFrame:
    """Les 77 community areas officielles + le membre Unknown."""
    known = areas.select(
        F.col("community_area").cast("int").alias("area_key"),
        F.col("community_area_name").alias("area_name"),
    ).withColumn("is_airport", F.col("area_key").isin(*AIRPORT_COMMUNITY_AREAS))
    unknown = known.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, UNKNOWN_LABEL, False)], "area_key int, area_name string, is_airport boolean"
    )
    return known.unionByName(unknown).orderBy("area_key")


def _label_dimension(silver: DataFrame, col: str, key_name: str, label_name: str) -> DataFrame:
    return (
        silver.select(F.coalesce(F.col(col), F.lit(UNKNOWN_LABEL)).alias(label_name))
        .union(silver.sparkSession.createDataFrame([(UNKNOWN_LABEL,)], f"{label_name} string"))
        .distinct()
        .select(F.xxhash64(label_name).alias(key_name), label_name)
        .orderBy(label_name)
    )


def dim_payment_type(silver: DataFrame) -> DataFrame:
    return _label_dimension(silver, "payment_type", "payment_type_key", "payment_type")


def dim_company(silver: DataFrame) -> DataFrame:
    return _label_dimension(silver, "company", "company_key", "company_name")


FOREIGN_KEYS = {
    "date_key": ("dim_date", "date_key"),
    "pickup_area_key": ("dim_community_area", "area_key"),
    "dropoff_area_key": ("dim_community_area", "area_key"),
    "payment_type_key": ("dim_payment_type", "payment_type_key"),
    "company_key": ("dim_company", "company_key"),
}


def orphan_counts(fact: DataFrame, dims: dict[str, DataFrame]) -> dict[str, int]:
    """Intégrité référentielle : nombre de lignes de faits dont la clé n'existe pas dans la dimension."""
    return {
        fk: fact.join(dims[dim].select(F.col(pk).alias(fk)), fk, "left_anti").count()
        for fk, (dim, pk) in FOREIGN_KEYS.items()
    }
