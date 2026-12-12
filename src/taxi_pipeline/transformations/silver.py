"""Transformations Bronze -> Silver : typage, déduplication, validation, colonnes dérivées.

Fonctions pures (DataFrame -> DataFrame) : testables sans stockage ni Delta.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from taxi_pipeline.config import CleaningRules
from taxi_pipeline.contracts import check_source_columns

MONEY = DecimalType(10, 2)
AIRPORT_COMMUNITY_AREAS = (76, 56)  # O'Hare, Garfield Ridge (Midway)
SOURCE_DATE_PATTERN = r"trip_date=(\d{4}-\d{2}-\d{2})"

SILVER_COLUMNS = [
    "trip_id", "taxi_id", "company", "payment_type",
    "trip_start_timestamp", "trip_end_timestamp", "trip_date", "trip_hour", "day_of_week", "day_of_week_num",
    "trip_seconds", "trip_minutes", "trip_miles", "avg_speed_mph",
    "pickup_community_area", "dropoff_community_area", "pickup_census_tract", "dropoff_census_tract",
    "pickup_latitude", "pickup_longitude", "dropoff_latitude", "dropoff_longitude", "is_airport_pickup",
    "fare", "tips", "tolls", "extras", "trip_total",
    "_source_file", "_ingested_at",
]


def _parse_ts(col: str) -> Column:
    # SODA renvoie "2023-01-01T00:15:00.000" ; on accepte aussi la variante sans millisecondes
    return F.coalesce(
        F.to_timestamp(F.col(col), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(F.col(col), "yyyy-MM-dd'T'HH:mm:ss"),
    )


def _clean_str(col: str) -> Column:
    return F.when(F.trim(F.col(col)) == "", None).otherwise(F.trim(F.col(col)))


def cast_columns(raw: DataFrame) -> DataFrame:
    """Bronze est lu en string (aucune inférence) : le typage est explicite et maîtrisé ici."""
    return raw.select(
        _clean_str("trip_id").alias("trip_id"),
        _clean_str("taxi_id").alias("taxi_id"),
        _clean_str("company").alias("company"),
        _clean_str("payment_type").alias("payment_type"),
        _parse_ts("trip_start_timestamp").alias("trip_start_timestamp"),
        _parse_ts("trip_end_timestamp").alias("trip_end_timestamp"),
        F.col("trip_seconds").cast("double").cast("int").alias("trip_seconds"),
        F.col("trip_miles").cast("double").alias("trip_miles"),
        F.col("pickup_community_area").cast("double").cast("int").alias("pickup_community_area"),
        F.col("dropoff_community_area").cast("double").cast("int").alias("dropoff_community_area"),
        _clean_str("pickup_census_tract").alias("pickup_census_tract"),
        _clean_str("dropoff_census_tract").alias("dropoff_census_tract"),
        F.col("pickup_centroid_latitude").cast("double").alias("pickup_latitude"),
        F.col("pickup_centroid_longitude").cast("double").alias("pickup_longitude"),
        F.col("dropoff_centroid_latitude").cast("double").alias("dropoff_latitude"),
        F.col("dropoff_centroid_longitude").cast("double").alias("dropoff_longitude"),
        *[F.col(c).cast(MONEY).alias(c) for c in ("fare", "tips", "tolls", "extras", "trip_total")],
        F.col("_source_file"),
        F.col("_ingested_at"),
    )


def reject_reason(rules: CleaningRules) -> Column:
    """Première règle violée (None = ligne valide). L'ordre définit la priorité des motifs."""
    return (
        F.when(F.col("trip_id").isNull(), "missing_trip_id")
        .when(F.col("_dup_rank") > 1, "duplicate_trip_id")
        .when(F.col("trip_start_timestamp").isNull(), "invalid_start_timestamp")
        .when(F.col("trip_end_timestamp").isNull(), "invalid_end_timestamp")
        .when(F.col("trip_end_timestamp") < F.col("trip_start_timestamp"), "end_before_start")
        .when(F.col("trip_seconds").isNull() | (F.col("trip_seconds") <= 0), "non_positive_duration")
        .when(F.col("trip_seconds") > rules.max_trip_seconds, "duration_too_long")
        .when(
            F.col("trip_miles").isNull() | (F.col("trip_miles") < 0) | (F.col("trip_miles") > rules.max_trip_miles),
            "invalid_distance",
        )
        .when(F.col("fare").isNull() | (F.col("fare") < 0), "invalid_fare")
        .when(
            F.col("trip_total").isNull()
            | (F.col("trip_total") < 0)
            | (F.col("trip_total") > rules.max_trip_total),
            "invalid_trip_total",
        )
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("trip_date", F.to_date("trip_start_timestamp"))
        .withColumn("trip_hour", F.hour("trip_start_timestamp"))
        .withColumn("day_of_week", F.date_format("trip_start_timestamp", "EEEE"))
        .withColumn("day_of_week_num", F.dayofweek("trip_start_timestamp"))  # 1 = dimanche
        .withColumn("trip_minutes", F.round(F.col("trip_seconds") / 60.0, 2))
        .withColumn(
            "avg_speed_mph",
            F.when(F.col("trip_seconds") > 0, F.round(F.col("trip_miles") / (F.col("trip_seconds") / 3600.0), 2)),
        )
        .withColumn("is_airport_pickup", F.col("pickup_community_area").isin(*AIRPORT_COMMUNITY_AREAS))
        .withColumn("is_airport_pickup", F.coalesce(F.col("is_airport_pickup"), F.lit(False)))
    )


def label_trips(raw: DataFrame, rules: CleaningRules) -> DataFrame:
    """Typage + rang de doublon + motif de rejet. Les doublons gardent la version du fichier le plus récent."""
    check_source_columns(raw.columns, context="Lecture Bronze")  # échec immédiat si la source a changé
    typed = cast_columns(raw)
    dup_window = Window.partitionBy("trip_id").orderBy(F.col("_source_file").desc())
    return (
        typed.withColumn("_dup_rank", F.row_number().over(dup_window))
        .withColumn("reject_reason", reject_reason(rules))
    )


def split_valid_rejected(labeled: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Sépare les lignes valides (Silver) des lignes en quarantaine.

    La quarantaine garde la ligne typée, son motif, son fichier source et le jour Bronze d'origine
    (`source_date`) : on peut auditer, corriger une règle et rejouer la fenêtre sans réingérer.
    """
    valid = add_derived_columns(labeled.where(F.col("reject_reason").isNull())).select(*SILVER_COLUMNS)
    quarantine = (
        labeled.where(F.col("reject_reason").isNotNull())
        .drop("_dup_rank")
        .withColumn("source_date", F.to_date(F.regexp_extract("_source_file", SOURCE_DATE_PATTERN, 1)))
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return valid, quarantine


def clean_trips(raw: DataFrame, rules: CleaningRules) -> tuple[DataFrame, DataFrame]:
    """Point d'entrée : renvoie (trajets valides, trajets en quarantaine avec leur motif)."""
    return split_valid_rejected(label_trips(raw, rules))
