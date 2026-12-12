"""Chargement et validation de la configuration : fichier YAML + variables d'environnement (secrets)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import yaml

_REPO_CONFIG = Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml"


class ConfigError(ValueError):
    """Configuration invalide : le pipeline refuse de démarrer plutôt que de produire des données fausses."""


def _default_config_path() -> Path:
    env_path = os.getenv("PIPELINE_CONFIG")
    return Path(env_path) if env_path else _REPO_CONFIG


def _to_date(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value))


@dataclass(frozen=True)
class SourceConfig:
    dataset_url: str
    timestamp_column: str
    order_column: str
    page_size: int
    start_date: date
    end_date: date
    timeout_seconds: int = 180
    app_token: str | None = None


@dataclass(frozen=True)
class StorageConfig:
    endpoint_url: str
    access_key: str
    secret_key: str
    bronze_bucket: str
    silver_bucket: str
    gold_bucket: str
    # Si défini : datalake sur disque local (tests d'intégration, dev sans MinIO)
    local_root: str | None = None

    def bucket(self, layer: str) -> str:
        buckets = {"bronze": self.bronze_bucket, "silver": self.silver_bucket, "gold": self.gold_bucket}
        if layer not in buckets:
            raise ConfigError(f"Couche inconnue : {layer!r}")
        return buckets[layer]

    def uri(self, layer: str, *parts: str) -> str:
        """Ex. uri("silver", "taxi_trips") -> s3a://silver/taxi_trips (ou file:///<root>/silver/taxi_trips)."""
        suffix = "/".join(p.strip("/") for p in parts)
        if self.local_root:
            return f"file://{Path(self.local_root).resolve().as_posix()}/{self.bucket(layer)}/{suffix}"
        return f"s3a://{self.bucket(layer)}/{suffix}"


@dataclass(frozen=True)
class CleaningRules:
    max_trip_seconds: int = 21600
    max_trip_miles: float = 300.0
    max_trip_total: float = 1000.0


@dataclass(frozen=True)
class QualityThresholds:
    min_rows: int = 1
    max_reject_ratio: float = 0.25


@dataclass(frozen=True)
class PipelineConfig:
    source: SourceConfig
    storage: StorageConfig
    rules: CleaningRules
    quality: QualityThresholds
    top_n_pickup_areas: int = 20
    silver_batch_days: int = 7
    spark: dict[str, Any] = field(default_factory=dict)


def validate_config(cfg: PipelineConfig) -> PipelineConfig:
    errors = []
    if cfg.source.start_date >= cfg.source.end_date:
        errors.append("source.start_date doit être strictement avant source.end_date")
    if cfg.source.page_size <= 0:
        errors.append("source.page_size doit être > 0")
    if not 0 <= cfg.quality.max_reject_ratio <= 1:
        errors.append("quality.max_reject_ratio doit être compris entre 0 et 1")
    if cfg.quality.min_rows < 0:
        errors.append("quality.min_rows doit être >= 0")
    if min(cfg.rules.max_trip_seconds, cfg.rules.max_trip_miles, cfg.rules.max_trip_total) <= 0:
        errors.append("les seuils de cleaning_rules doivent être > 0")
    if cfg.silver_batch_days <= 0:
        errors.append("silver.batch_days doit être > 0")
    if cfg.top_n_pickup_areas <= 0:
        errors.append("gold.top_n_pickup_areas doit être > 0")
    if len({cfg.storage.bronze_bucket, cfg.storage.silver_bucket, cfg.storage.gold_bucket}) != 3:
        errors.append("les buckets bronze/silver/gold doivent être distincts")
    if errors:
        raise ConfigError("Configuration invalide :\n- " + "\n- ".join(errors))
    return cfg


def load_config(path: str | Path | None = None) -> PipelineConfig:
    config_path = Path(path or _default_config_path())
    if not config_path.exists():
        raise ConfigError(f"Fichier de configuration introuvable : {config_path}")
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    try:
        src = raw["source"]
        source = SourceConfig(
            dataset_url=src["dataset_url"],
            timestamp_column=src["timestamp_column"],
            order_column=src["order_column"],
            page_size=int(src["page_size"]),
            start_date=_to_date(src["start_date"]),
            end_date=_to_date(src["end_date"]),
            timeout_seconds=int(src.get("timeout_seconds", 180)),
            app_token=os.getenv("SODA_APP_TOKEN") or None,
        )
        sto = raw["storage"]
        storage = StorageConfig(
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            bronze_bucket=sto["bronze_bucket"],
            silver_bucket=sto["silver_bucket"],
            gold_bucket=sto["gold_bucket"],
            local_root=os.getenv("DATALAKE_LOCAL_ROOT") or None,
        )
        cfg = PipelineConfig(
            source=source,
            storage=storage,
            rules=CleaningRules(**raw.get("cleaning_rules", {})),
            quality=QualityThresholds(**raw.get("quality", {})),
            top_n_pickup_areas=int(raw.get("gold", {}).get("top_n_pickup_areas", 20)),
            silver_batch_days=int(raw.get("silver", {}).get("batch_days", 7)),
            spark=raw.get("spark", {}),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ConfigError(f"Configuration mal formée ({config_path}) : {exc!r}") from exc
    return validate_config(cfg)
