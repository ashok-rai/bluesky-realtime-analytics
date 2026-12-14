"""Raw and processed object storage: local filesystem and GCS.

Raw objects are immutable: local writes never overwrite (identical
content is a no-op, differing content raises), and GCS uploads use
``if_generation_match=0`` so an existing object fails fast. Processed
objects are derived data and may be overwritten (``overwrite=True``).
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable

logger = logging.getLogger(__name__)


def raw_object_path(batch_id: str, batch_start: datetime) -> str:
    """Hive-style raw path: raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz (UTC)."""
    start = batch_start.astimezone(timezone.utc)
    return (
        f"raw/year={start:%Y}/month={start:%m}/day={start:%d}/hour={start:%H}"
        f"/{batch_id}.jsonl.gz"
    )


def processed_object_path(table: str, partition_date: date, batch_id: str) -> str:
    """Hive-style processed path: processed/<table>/dt=YYYY-MM-DD/<batch_id>.parquet."""
    return f"processed/{table}/dt={partition_date:%Y-%m-%d}/{batch_id}.parquet"


def encode_jsonl_gz(events: Iterable[dict[str, Any]]) -> bytes:
    """Encode envelopes as gzipped JSONL. Deterministic (mtime=0)."""
    lines = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in events)
    return gzip.compress(lines.encode("utf-8"), mtime=0)


def read_jsonl_gz(path: Path) -> list[dict[str, Any]]:
    """Read a gzipped JSONL file; blank and malformed lines are skipped."""
    events: list[dict[str, Any]] = []
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as exc:
                logger.warning("Skipping malformed line in %s: %s", path, exc)
    return events


def write_local(data: bytes, rel_path: str, base_dir: Path) -> Path:
    """Write ``data`` to ``base_dir/rel_path`` immutably and atomically.

    If the file already exists with identical bytes it is returned as-is
    (idempotent writes); differing bytes raise ``FileExistsError``. The
    file is created exclusively in a temp name and hard-linked into place
    so a partial file can never appear at the final path.
    """
    target = Path(base_dir) / rel_path
    if target.exists():
        if target.read_bytes() == data:
            logger.info("Object already exists with identical content: %s", target)
            return target
        raise FileExistsError(f"refusing to overwrite existing object: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=target.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.link(tmp_name, target)  # fails if the target appeared concurrently
    except BaseException:
        try:
            os.unlink(tmp_name)
        finally:
            pass
        raise
    os.unlink(tmp_name)
    logger.info("Wrote %d bytes to %s", len(data), target)
    return target


def upload_to_gcs(
    local_path: Path,
    bucket_name: str,
    object_name: str,
    client: Any = None,
    *,
    overwrite: bool = False,
) -> bool:
    """Upload ``local_path`` to ``gs://bucket_name/object_name``.

    By default uses ``if_generation_match=0`` so the upload never
    overwrites an existing object (raw data is immutable). With
    ``overwrite=True`` no generation precondition is sent — safe because
    re-uploading identical derived (processed) content is idempotent, so
    the library's default retry cannot corrupt it. Returns True on
    upload, False when the object already exists (``PreconditionFailed``).
    Other errors propagate. The google storage library is imported lazily
    so the local backend needs no GCP dependencies loaded.
    """
    from google.api_core import exceptions as gcp_exceptions
    from google.cloud import storage as gcs_storage

    if client is None:
        client = gcs_storage.Client()
    blob = client.bucket(bucket_name).blob(object_name)
    if overwrite:
        blob.upload_from_filename(
            str(local_path),
            retry=gcs_storage.retry.DEFAULT_RETRY,
        )
        logger.info("Uploaded (overwrite) %s to gs://%s/%s", local_path, bucket_name, object_name)
        return True
    try:
        blob.upload_from_filename(
            str(local_path),
            if_generation_match=0,
            retry=gcs_storage.retry.DEFAULT_RETRY,
        )
    except gcp_exceptions.PreconditionFailed:
        logger.info("gs://%s/%s already exists; skipping upload", bucket_name, object_name)
        return False
    logger.info("Uploaded %s to gs://%s/%s", local_path, bucket_name, object_name)
    return True
