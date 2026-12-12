"""Contrat de données avec la source : si l'API change de schéma, le pipeline s'arrête net et le dit."""

from __future__ import annotations

from collections.abc import Iterable

# Colonnes de l'API SODA dont le pipeline dépend (les autres sont ignorées)
REQUIRED_SOURCE_COLUMNS: tuple[str, ...] = (
    "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp", "trip_seconds", "trip_miles",
    "pickup_census_tract", "dropoff_census_tract", "pickup_community_area", "dropoff_community_area",
    "fare", "tips", "tolls", "extras", "trip_total", "payment_type", "company",
    "pickup_centroid_latitude", "pickup_centroid_longitude",
    "dropoff_centroid_latitude", "dropoff_centroid_longitude",
)


class SchemaContractError(RuntimeError):
    pass


def missing_columns(columns: Iterable[str], required: Iterable[str] = REQUIRED_SOURCE_COLUMNS) -> list[str]:
    present = {c.strip().lower() for c in columns}
    return [c for c in required if c not in present]


def check_source_columns(columns: Iterable[str], context: str) -> None:
    missing = missing_columns(columns)
    if missing:
        raise SchemaContractError(f"{context} : colonnes attendues absentes de la source : {missing}")
