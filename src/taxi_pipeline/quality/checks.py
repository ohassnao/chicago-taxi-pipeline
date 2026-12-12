"""Contrôles qualité.

- Silver : contrôles bloquants avant publication de Gold (unicité, nullité, montants, taux de quarantaine).
- Gold : réconciliation avec Silver (aucun trajet ni dollar perdu ou dupliqué par les agrégations).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from taxi_pipeline.config import QualityThresholds


class DataQualityError(RuntimeError):
    pass


class ReconciliationError(DataQualityError):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


@dataclass
class QualityReport:
    checks: list[CheckResult] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    @property
    def failures(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.passed]

    def to_dict(self) -> dict[str, Any]:
        return {"passed": self.passed, "checks": [asdict(c) for c in self.checks], "metrics": self.metrics}


def evaluate_quality(valid: DataFrame, quarantine: DataFrame, thresholds: QualityThresholds) -> QualityReport:
    # Une seule passe d'agrégation sur Silver pour tous les indicateurs
    stats = valid.agg(
        F.count("*").alias("rows"),
        F.countDistinct("trip_id").alias("distinct_ids"),
        F.sum(F.when(F.col("trip_id").isNull() | F.col("trip_start_timestamp").isNull(), 1).otherwise(0)).alias(
            "null_keys"
        ),
        F.sum(F.when((F.col("trip_total") < 0) | (F.col("fare") < 0), 1).otherwise(0)).alias("negative_amounts"),
        F.min("trip_date").alias("min_date"),
        F.max("trip_date").alias("max_date"),
    ).first()

    reasons = {r["reject_reason"]: r["count"] for r in quarantine.groupBy("reject_reason").count().collect()}
    valid_rows = stats["rows"]
    rejected_rows = sum(reasons.values())
    total = valid_rows + rejected_rows
    reject_ratio = round(rejected_rows / total, 4) if total else 0.0
    null_keys = stats["null_keys"] or 0
    negatives = stats["negative_amounts"] or 0

    report = QualityReport(
        metrics={
            "input_rows": total,
            "valid_rows": valid_rows,
            "quarantined_rows": rejected_rows,
            "reject_ratio": reject_ratio,
            "reject_reasons": reasons,
            "min_trip_date": stats["min_date"],
            "max_trip_date": stats["max_date"],
        }
    )
    report.checks = [
        CheckResult("min_rows", valid_rows >= thresholds.min_rows, f"{valid_rows} lignes (min {thresholds.min_rows})"),
        CheckResult(
            "unique_trip_id",
            stats["distinct_ids"] == valid_rows,
            f"{stats['distinct_ids']} trip_id distincts pour {valid_rows} lignes",
        ),
        CheckResult("not_null_keys", null_keys == 0, f"{null_keys} ligne(s) avec clé nulle"),
        CheckResult("non_negative_amounts", negatives == 0, f"{negatives} montant(s) négatif(s)"),
        CheckResult(
            "reject_ratio",
            reject_ratio <= thresholds.max_reject_ratio,
            f"{reject_ratio:.2%} rejetées (max {thresholds.max_reject_ratio:.0%})",
        ),
    ]
    return report


def reconcile_gold(silver: DataFrame, daily_revenue: DataFrame) -> dict[str, Any]:
    """Le total des trajets et du revenu doit être identique entre Silver et la table Gold journalière."""
    s = silver.agg(F.count("*").alias("trips"), F.sum("trip_total").alias("revenue")).first()
    g = daily_revenue.agg(F.sum("nb_trips").alias("trips"), F.sum("total_revenue").alias("revenue")).first()
    result = {
        "silver_trips": s["trips"],
        "gold_trips": g["trips"] or 0,
        "silver_revenue": s["revenue"],
        "gold_revenue": g["revenue"],
    }
    if result["silver_trips"] != result["gold_trips"] or result["silver_revenue"] != result["gold_revenue"]:
        raise ReconciliationError(f"Gold ne réconcilie pas avec Silver : {result}")
    return result
