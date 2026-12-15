"""Central configuration for the pipeline.

All settings come from environment variables (optionally via a local
``.env`` file); ``load_settings`` returns an immutable :class:`Settings`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from dotenv import load_dotenv

from src.ingestion.jetstream_client import DEFAULT_COLLECTIONS, DEFAULT_HOST

PROJECT_ROOT = Path(__file__).resolve().parents[1]

VALID_BACKENDS = ("local", "gcs")


@dataclass(frozen=True)
class Settings:
    """Runtime configuration, resolved once from the environment."""

    jetstream_host: str = DEFAULT_HOST
    collections: tuple[str, ...] = DEFAULT_COLLECTIONS
    batch_seconds: float = 300.0
    batch_max_events: int = 50000
    storage_backend: str = "local"  # "local" | "gcs"
    data_dir: Path = PROJECT_ROOT / "data"
    state_dir: Path = PROJECT_ROOT / "state"
    gcs_bucket: str | None = None
    gcp_project: str | None = None
    bq_dataset: str = "bluesky"
    bq_location: str = "europe-west3"
    bq_max_bytes_billed: int = 500000000 #2_000_000_000
    topics_file: Path = PROJECT_ROOT / "config" / "topics.yaml"
    log_level: str = "INFO"


def _path(value: str | None, default: Path) -> Path:
    if not value:
        return default
    p = Path(value)
    return p if p.is_absolute() else PROJECT_ROOT / p


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build :class:`Settings` from ``env`` (defaults to ``os.environ``).

    When ``env`` is None, a ``.env`` file is loaded first. Raises
    ``ValueError`` for an invalid backend, a gcs backend without a bucket,
    or non-positive batch values.
    """
    if env is None:
        load_dotenv()
        env = os.environ

    def get(name: str, default: str = "") -> str:
        return env.get(name, default)

    collections_raw = get("JETSTREAM_COLLECTIONS")
    collections = (
        tuple(c.strip() for c in collections_raw.split(",") if c.strip())
        if collections_raw
        else DEFAULT_COLLECTIONS
    )

    try:
        batch_seconds = float(get("BATCH_SECONDS") or 300)
        batch_max_events = int(get("BATCH_MAX_EVENTS") or 50000)
    except ValueError as exc:
        raise ValueError(f"invalid numeric batch setting: {exc}") from exc
    if batch_seconds <= 0:
        raise ValueError("BATCH_SECONDS must be positive")
    if batch_max_events <= 0:
        raise ValueError("BATCH_MAX_EVENTS must be positive")

    backend = (get("STORAGE_BACKEND") or "local").lower()
    if backend not in VALID_BACKENDS:
        raise ValueError(f"STORAGE_BACKEND must be one of {VALID_BACKENDS}, got {backend!r}")
    gcs_bucket = get("GCS_BUCKET") or None
    if backend == "gcs" and not gcs_bucket:
        raise ValueError("STORAGE_BACKEND=gcs requires GCS_BUCKET")

    try:
        bq_max_bytes_billed = int(get("BQ_MAX_BYTES_BILLED") or 2_000_000_000)
    except ValueError as exc:
        raise ValueError(f"BQ_MAX_BYTES_BILLED must be an integer: {exc}") from exc
    if bq_max_bytes_billed <= 0:
        raise ValueError("BQ_MAX_BYTES_BILLED must be positive")

    return Settings(
        jetstream_host=get("JETSTREAM_HOST") or DEFAULT_HOST,
        collections=collections,
        batch_seconds=batch_seconds,
        batch_max_events=batch_max_events,
        storage_backend=backend,
        data_dir=_path(get("DATA_DIR"), PROJECT_ROOT / "data"),
        state_dir=_path(get("STATE_DIR"), PROJECT_ROOT / "state"),
        gcs_bucket=gcs_bucket,
        gcp_project=get("GCP_PROJECT") or None,
        bq_dataset=get("BQ_DATASET") or "bluesky",
        bq_location=get("BQ_LOCATION") or "europe-west3",
        bq_max_bytes_billed=bq_max_bytes_billed,
        topics_file=_path(get("TOPICS_FILE"), PROJECT_ROOT / "config" / "topics.yaml"),
        log_level=(get("LOG_LEVEL") or "INFO").upper(),
    )
