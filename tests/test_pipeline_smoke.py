"""End-to-end pipeline worker with a fake stream, local backend."""

import asyncio
import gzip
import json
from pathlib import Path
from unittest.mock import patch

import pytest

import src.pipeline as pl
from src.config import load_settings
from src.state import latest_statuses, load_cursor

FIXTURE = Path(__file__).parent / "fixtures" / "sample_events.jsonl"
TOPICS = Path(__file__).resolve().parents[1] / "config" / "topics.yaml"


def fixture_events():
    out = []
    for line in FIXTURE.read_text().splitlines():
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return out


def settings_for(tmp_path):
    return load_settings({
        "DATA_DIR": str(tmp_path / "data"),
        "STATE_DIR": str(tmp_path / "state"),
        "TOPICS_FILE": str(TOPICS),
        "BATCH_SECONDS": "0.05",
        "BATCH_MAX_EVENTS": "4",
        "STORAGE_BACKEND": "local",
    })


def test_run_flow(tmp_path, monkeypatch):
    events = fixture_events()
    stop = asyncio.Event()

    async def fake_stream(host, collections, **kw):
        for e in events:
            yield e
        stop.set()

    monkeypatch.setattr(pl, "stream_events", fake_stream)
    s = settings_for(tmp_path)

    batches = asyncio.run(pl._run(30, s))
    assert batches == 2  # 8 events / max 4 per batch

    statuses = latest_statuses(s.state_dir)
    assert len(statuses) == 2
    assert all(r["status"] == "processed" for r in statuses.values())
    assert load_cursor(s.state_dir) == 107  # last seq
    raws = list(s.data_dir.glob("raw/**/*.jsonl.gz"))
    assert len(raws) == 2
    posts = list(s.data_dir.glob("processed/posts/**/*.parquet"))
    assert len(posts) == 2


def test_retry_failed(tmp_path, monkeypatch):
    events = fixture_events()

    async def fake_stream(host, collections, **kw):
        for e in events[:3]:
            yield e

    monkeypatch.setattr(pl, "stream_events", fake_stream)
    s = settings_for(tmp_path)

    # Force a processing failure
    with patch.object(pl, "process_raw_batch", side_effect=RuntimeError("boom")):
        asyncio.run(pl._run(30, s))
    statuses = latest_statuses(s.state_dir)
    assert len(statuses) == 1
    assert next(iter(statuses.values()))["status"] == "failed"
    # raw still written -> cursor advanced
    assert load_cursor(s.state_dir) == 103

    retried = pl._cmd_retry_failed(s)
    assert retried == 1
    statuses = latest_statuses(s.state_dir)
    assert next(iter(statuses.values()))["status"] == "processed"


def test_process_command(tmp_path):
    from src.storage import encode_jsonl_gz
    raw = tmp_path / "raw" / "20261201T100000Z-101-107.jsonl.gz"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(encode_jsonl_gz(fixture_events()))
    s = settings_for(tmp_path)
    pl._cmd_process(raw, s)
    assert (tmp_path / "data" / "processed" / "posts"
            / "dt=2026-12-01" / "20261201T100000Z-101-107.parquet").exists()


def test_gcs_backend_overwrite_flags(tmp_path, monkeypatch):
    """Raw uploads stay immutable; processed uploads pass overwrite=True."""
    events = fixture_events()

    async def fake_stream(host, collections, **kw):
        for e in events[:3]:
            yield e

    uploads = []
    monkeypatch.setattr(pl, "stream_events", fake_stream)
    monkeypatch.setattr(
        pl, "upload_to_gcs",
        lambda path, bucket, obj, **kw: uploads.append((obj, kw)) or True)

    s = load_settings({
        "DATA_DIR": str(tmp_path / "data"),
        "STATE_DIR": str(tmp_path / "state"),
        "TOPICS_FILE": str(TOPICS),
        "BATCH_SECONDS": "0.05",
        "BATCH_MAX_EVENTS": "100",
        "STORAGE_BACKEND": "gcs",
        "GCS_BUCKET": "bkt",
    })
    asyncio.run(pl._run(30, s))
    assert len(uploads) == 3  # 1 raw + 2 processed
    by_kind = {("raw" if o.startswith("raw/") else "processed"): kw
               for o, kw in uploads}
    assert by_kind["raw"] == {} or by_kind["raw"].get("overwrite") is not True
    assert by_kind["processed"].get("overwrite") is True
