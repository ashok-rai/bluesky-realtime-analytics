"""Settings loading and validation."""

from pathlib import Path

import pytest

from src.config import PROJECT_ROOT, Settings, load_settings


def test_defaults():
    s = load_settings({})
    assert s.jetstream_host == "jetstream.us-east.bsky.network"
    assert s.collections == (
        "app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost")
    assert s.batch_seconds == 300
    assert s.batch_max_events == 50000
    assert s.storage_backend == "local"
    assert s.data_dir == PROJECT_ROOT / "data"
    assert s.bq_dataset == "bluesky"


def test_env_overrides():
    s = load_settings({
        "JETSTREAM_HOST": "jetstream.us-west.bsky.network",
        "JETSTREAM_COLLECTIONS": "app.bsky.feed.post, app.bsky.feed.like",
        "BATCH_SECONDS": "20",
        "BATCH_MAX_EVENTS": "100",
        "DATA_DIR": "out",
        "LOG_LEVEL": "debug",
    })
    assert s.collections == ("app.bsky.feed.post", "app.bsky.feed.like")
    assert s.batch_seconds == 20.0
    assert s.data_dir == PROJECT_ROOT / "out"
    assert s.log_level == "DEBUG"


def test_invalid_backend():
    with pytest.raises(ValueError):
        load_settings({"STORAGE_BACKEND": "s3"})


def test_gcs_requires_bucket():
    with pytest.raises(ValueError):
        load_settings({"STORAGE_BACKEND": "gcs"})
    s = load_settings({"STORAGE_BACKEND": "gcs", "GCS_BUCKET": "b"})
    assert s.gcs_bucket == "b"


def test_nonpositive_batch_values():
    with pytest.raises(ValueError):
        load_settings({"BATCH_SECONDS": "0"})
    with pytest.raises(ValueError):
        load_settings({"BATCH_MAX_EVENTS": "-5"})
