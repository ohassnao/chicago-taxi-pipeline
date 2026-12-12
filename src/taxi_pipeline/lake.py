"""Lecture / écriture des tables Delta : un seul endroit pour les options d'écriture."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager

from pyspark.sql import DataFrame, SparkSession

from taxi_pipeline.config import PipelineConfig

log = logging.getLogger(__name__)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def write_delta(
    df: DataFrame,
    path: str,
    *,
    partition_by: str | None = None,
    replace_where: str | None = None,
) -> None:
    """Écriture atomique (transaction Delta).

    - replace_where : ne remplace que les partitions de la fenêtre (rejouable sans doublon) ;
    - sinon : overwrite complet de la table (tables Gold, petites).
    """
    writer = df.write.format("delta").mode("overwrite")
    # replaceWhere : remplacement ciblé ; sinon overwrite complet avec évolution de schéma autorisée
    option = ("replaceWhere", replace_where) if replace_where else ("overwriteSchema", "true")
    writer = writer.option(*option)
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)
    log.info("Delta écrit : %s%s", path, f" (replaceWhere: {replace_where})" if replace_where else "")


def merge_delta(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    *,
    keys: list[str],
    scope: str | None = None,
    partition_by: str | None = None,
) -> None:
    """Upsert (MERGE) sur `keys` : met à jour les lignes existantes, insère les nouvelles.

    - scope : prédicat sur la table cible (alias `t`), ex. la fenêtre traitée : Delta n'examine
      que ces partitions au lieu de toute la table ;
    - si la table n'existe pas encore, elle est créée par une écriture simple.
    La source ne doit pas contenir de doublons sur `keys` (garanti par la déduplication Silver).
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        write_delta(df, path, partition_by=partition_by)
        return
    condition = " AND ".join([f"t.{k} = s.{k}" for k in keys] + ([scope] if scope else []))
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    log.info("Delta MERGE : %s (clé %s%s)", path, keys, f", portée {scope}" if scope else "")


def compact(spark: SparkSession, path: str, where: str | None = None) -> None:
    """OPTIMIZE : regroupe les petits fichiers produits par les écritures partitionnées."""
    from delta.tables import DeltaTable

    optimizer = DeltaTable.forPath(spark, path).optimize()
    if where:
        optimizer = optimizer.where(where)
    optimizer.executeCompaction()


@contextmanager
def spark_session(app_name: str, cfg: PipelineConfig, spark: SparkSession | None = None) -> Iterator[SparkSession]:
    """Fournit une session ; ne l'arrête que si elle a été créée ici (les tests injectent la leur)."""
    if spark is not None:
        yield spark
        return
    from taxi_pipeline.spark_session import build_spark

    session = build_spark(app_name, cfg)
    try:
        yield session
    finally:
        session.stop()
