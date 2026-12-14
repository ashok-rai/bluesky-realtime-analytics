"""Storage paths, deterministic encoding, immutable local writes, mocked GCS."""

import gzip
import io
import json
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pytest

from src import storage
from src.storage import (
    encode_jsonl_gz,
    processed_object_path,
    raw_object_path,
    read_jsonl_gz,
    upload_to_gcs,
    write_local,
)


def test_raw_object_path():
    p = raw_object_path("B1", datetime(2026, 12, 1, 10, 30, tzinfo=timezone.utc))
    assert p == "raw/year=2026/month=12/day=01/hour=10/B1.jsonl.gz"


def test_processed_object_path():
    p = processed_object_path("posts", date(2026, 12, 1), "B1")
    assert p == "processed/posts/dt=2026-12-01/B1.parquet"


def test_encode_deterministic():
    events = [{"a": "ü1"}, {"b": 2}]
    assert encode_jsonl_gz(events) == encode_jsonl_gz(events)
    raw = gzip.decompress(encode_jsonl_gz(events)).decode()
    assert raw.endswith("\n") and "ü" in raw  # ensure_ascii=False


def test_read_jsonl_gz_skips_bad_lines(tmp_path):
    p = tmp_path / "x.jsonl.gz"
    p.write_bytes(gzip.compress(b'{"a":1}\n\nnot-json\n{"b":2}\n', mtime=0))
    assert read_jsonl_gz(p) == [{"a": 1}, {"b": 2}]


def test_write_local_idempotent_and_conflict(tmp_path):
    data = b"payload-bytes"
    p1 = write_local(data, "raw/x.gz", tmp_path)
    assert p1.read_bytes() == data
    assert write_local(data, "raw/x.gz", tmp_path) == p1  # same content ok
    with pytest.raises(FileExistsError):
        write_local(b"different", "raw/x.gz", tmp_path)
    # no stray temp files
    assert list(p1.parent.iterdir()) == [p1]


def test_upload_to_gcs_success(tmp_path):
    f = tmp_path / "o.bin"
    f.write_bytes(b"x")
    client = MagicMock()
    blob = client.bucket.return_value.blob.return_value
    assert upload_to_gcs(f, "bucket", "obj", client=client) is True
    blob.upload_from_filename.assert_called_once()
    _, kw = blob.upload_from_filename.call_args
    assert kw["if_generation_match"] == 0


def test_upload_to_gcs_already_exists(tmp_path):
    from google.api_core import exceptions as gcp_exc
    f = tmp_path / "o.bin"
    f.write_bytes(b"x")
    client = MagicMock()
    blob = client.bucket.return_value.blob.return_value
    blob.upload_from_filename.side_effect = gcp_exc.PreconditionFailed("exists")
    assert upload_to_gcs(f, "bucket", "obj", client=client) is False


def test_upload_to_gcs_overwrite(tmp_path):
    f = tmp_path / "o.bin"
    f.write_bytes(b"x")
    client = MagicMock()
    blob = client.bucket.return_value.blob.return_value
    assert upload_to_gcs(f, "bucket", "obj", client=client, overwrite=True) is True
    blob.upload_from_filename.assert_called_once()
    _, kw = blob.upload_from_filename.call_args
    assert "if_generation_match" not in kw
