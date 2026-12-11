"""Unit tests for the Jetstream client — all offline, no live connection."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.jetstream_client import (  # noqa: E402
    append_jsonl,
    build_subscription_url,
    parse_event,
    read_jsonl,
    validate_event,
)


def make_envelope(operation="create", record=None, **payload_overrides):
    payload = {
        "$type": "network.bsky.jetstream.subscribeEvents#commit",
        "did": "did:plc:abc123",
        "seq": 24664288881,
        "time": "2026-08-13T06:47:43.959305Z",
        "operation": operation,
        "collection": "app.bsky.feed.post",
        "rkey": "3msx2efqdxs27",
        "rev": "3msx2efqjtc27",
    }
    if record is not None:
        payload["record"] = record
        payload["cid"] = "bafyexample"
    payload.update(payload_overrides)
    return {"$type": "message", "cursor": 24664288880, "payload": payload}


POST_RECORD = {
    "$type": "app.bsky.feed.post",
    "text": "hello bluesky",
    "createdAt": "2026-08-13T06:47:44.859Z",
}


def test_build_url_defaults():
    url = build_subscription_url()
    assert url == (
        "wss://jetstream.us-east.bsky.network"
        "/xrpc/network.bsky.jetstream.subscribeEvents"
        "?collections=app.bsky.feed.post&kinds=commit"
    )


def test_build_url_multiple_filters_and_cursor():
    url = build_subscription_url(
        host="jetstream.us-west.bsky.network",
        collections=["app.bsky.feed.post", "app.bsky.feed.like"],
        kinds=["commit", "identity"],
        cursor=12345,
    )
    assert url.startswith("wss://jetstream.us-west.bsky.network")
    assert url.count("collections=") == 2
    assert url.count("kinds=") == 2
    assert "cursor=12345" in url


def test_parse_create_event():
    parsed = parse_event(make_envelope(record=POST_RECORD))
    assert parsed.valid
    assert parsed.kind == "commit"
    assert parsed.operation == "create"
    assert parsed.did == "did:plc:abc123"
    assert parsed.seq == 24664288881
    assert parsed.collection == "app.bsky.feed.post"
    assert parsed.rkey == "3msx2efqdxs27"
    assert parsed.text == "hello bluesky"
    assert parsed.time is not None and parsed.time.year == 2026


def test_parse_update_event():
    parsed = parse_event(make_envelope(operation="update", record=POST_RECORD))
    assert parsed.valid
    assert parsed.operation == "update"


def test_parse_delete_event():
    parsed = parse_event(make_envelope(operation="delete"))
    assert parsed.valid
    assert parsed.operation == "delete"
    assert parsed.text is None


def test_parse_missing_optional_fields():
    parsed = parse_event(make_envelope(record=POST_RECORD, rev=None, cid=None))
    assert parsed.valid
    assert parsed.text == "hello bluesky"


def test_parse_invalid_json():
    parsed = parse_event("{not json")
    assert not parsed.valid
    assert "invalid JSON" in parsed.error


def test_parse_missing_payload():
    parsed = parse_event({"$type": "message"})
    assert not parsed.valid
    assert parsed.error == "missing payload"


def test_jsonl_round_trip(tmp_path):
    events = [make_envelope(record=POST_RECORD), make_envelope(operation="delete")]
    path = tmp_path / "events.jsonl"
    assert append_jsonl(events, path) == 2
    loaded = read_jsonl(path)
    assert loaded == events
    # append mode preserves existing lines
    append_jsonl([make_envelope(operation="delete")], path)
    assert len(read_jsonl(path)) == 3


def test_validate_valid_create():
    assert validate_event(make_envelope(record=POST_RECORD))


def test_validate_delete_without_record():
    assert validate_event(make_envelope(operation="delete"))


def test_validate_rejects_bad_inputs():
    assert not validate_event({"payload": {}})  # missing everything
    assert not validate_event(make_envelope(operation="create"))  # record required
    assert not validate_event(make_envelope(record=POST_RECORD, collection="app.bsky.feed.like"))
    assert not validate_event(make_envelope(record=POST_RECORD, operation="bogus"))
    assert not validate_event(make_envelope(record=POST_RECORD, seq=None))
    assert not validate_event(make_envelope(record=POST_RECORD, time="not-a-time"))
