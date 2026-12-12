"""Accès au stockage objet. Deux implémentations, même interface :

- S3ObjectStore : MinIO / S3 (exécution normale) ;
- LocalObjectStore : disque local (tests d'intégration, développement sans MinIO).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Protocol

from taxi_pipeline.config import StorageConfig


class ObjectStore(Protocol):
    bucket: str

    def put_text(self, key: str, body: str, content_type: str = "text/csv") -> None: ...
    def get_text(self, key: str) -> str: ...
    def exists(self, key: str) -> bool: ...
    def clear_prefix(self, prefix: str) -> int: ...

    def put_json(self, key: str, payload: dict[str, Any]) -> None: ...
    def get_json(self, key: str) -> dict[str, Any]: ...


class _JsonMixin:
    def put_json(self, key: str, payload: dict[str, Any]) -> None:
        self.put_text(key, json.dumps(payload, indent=2, default=str), content_type="application/json")

    def get_json(self, key: str) -> dict[str, Any]:
        return json.loads(self.get_text(key))


def make_s3_client(storage: StorageConfig):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=storage.endpoint_url,
        aws_access_key_id=storage.access_key,
        aws_secret_access_key=storage.secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )


class S3ObjectStore(_JsonMixin):
    def __init__(self, s3_client, bucket: str):
        self.s3 = s3_client
        self.bucket = bucket

    def put_text(self, key: str, body: str, content_type: str = "text/csv") -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body.encode("utf-8"), ContentType=content_type)

    def get_text(self, key: str) -> str:
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read().decode("utf-8")

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise

    def clear_prefix(self, prefix: str) -> int:
        """Supprime tous les objets sous un préfixe (rend la ré-ingestion d'un jour idempotente)."""
        deleted = 0
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
            if keys:
                self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": keys, "Quiet": True})
                deleted += len(keys)
        return deleted


class LocalObjectStore(_JsonMixin):
    def __init__(self, root: str | Path, bucket: str):
        self.bucket = bucket
        self.base = Path(root) / bucket

    def _path(self, key: str) -> Path:
        return self.base / key

    def put_text(self, key: str, body: str, content_type: str = "text/csv") -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_text(body, encoding="utf-8")
        tmp.replace(path)  # écriture atomique

    def get_text(self, key: str) -> str:
        return self._path(key).read_text(encoding="utf-8")

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def clear_prefix(self, prefix: str) -> int:
        target = self._path(prefix)
        files = [p for p in target.rglob("*") if p.is_file()] if target.is_dir() else []
        for p in files:
            p.unlink()
        return len(files)


def get_object_store(storage: StorageConfig, layer: str) -> ObjectStore:
    if storage.local_root:
        return LocalObjectStore(storage.local_root, storage.bucket(layer))
    return S3ObjectStore(make_s3_client(storage), storage.bucket(layer))
