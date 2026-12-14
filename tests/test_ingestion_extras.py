"""Backoff, keys, cursor fix, like/repost validation, stream_events."""

import asyncio
import json
import random

import pytest
import websockets.exceptions as ws_exc

import src.ingestion.jetstream_client as jc
from src.ingestion.jetstream_client import (
    IngestionMetrics,
    backoff_delay,
    event_key,
    parse_event,
    record_uri,
    stream_events,
    validate_event,
)


def make_envelope(seq, operation="create", collection="app.bsky.feed.post",
                  record=None, rkey="rk1", did="did:plc:a", rev="r1"):
    payload = {
        "$type": "network.bsky.jetstream.subscribeEvents#commit",
        "did": did, "seq": seq, "time": "2026-12-01T10:00:00.000Z",
        "operation": operation, "collection": collection,
        "rkey": rkey, "rev": rev,
    }
    if record is not None:
        payload["record"] = record
        payload["cid"] = "cid"
    return {"$type": "message", "payload": payload}


LIKE = {"$type": "app.bsky.feed.like", "createdAt": "2026-12-01T10:00:00Z",
        "subject": {"uri": "at://did:plc:b/app.bsky.feed.post/x", "cid": "c"}}


def test_backoff_bounds_and_jitter():
    rng = random.Random(42)
    vals = [backoff_delay(1, rng=rng) for _ in range(200)]
    assert all(0 <= v <= 1.0 for v in vals)
    assert len(set(vals)) > 100  # actually random, not a fixed cap
    vals3 = [backoff_delay(3, rng=rng) for _ in range(100)]
    assert all(0 <= v <= 4.0 for v in vals3)
    assert all(0 <= v <= 60.0 for v in (backoff_delay(10, rng=rng) for _ in range(50)))


def test_record_uri_and_event_key():
    payload = make_envelope(1)["payload"]
    assert record_uri(payload) == "at://did:plc:a/app.bsky.feed.post/rk1"
    assert event_key(payload) == "at://did:plc:a/app.bsky.feed.post/rk1|create|r1"


def test_cursor_falls_back_to_seq():
    parsed = parse_event(make_envelope(777))
    assert parsed.cursor == 777  # no envelope cursor -> payload.seq
    env = make_envelope(777)
    env["cursor"] = 776
    assert parse_event(env).cursor == 776


def test_validate_like_repost():
    like = make_envelope(1, collection="app.bsky.feed.like", record=LIKE)
    assert not validate_event(like)  # posts-only default
    assert validate_event(like, ["app.bsky.feed.post", "app.bsky.feed.like",
                                 "app.bsky.feed.repost"])
    # subject.uri required on create
    bad = make_envelope(1, collection="app.bsky.feed.like",
                        record={"$type": "app.bsky.feed.like"})
    assert not validate_event(bad, ["app.bsky.feed.like"])
    # delete without record is fine
    assert validate_event(make_envelope(1, operation="delete",
                                        collection="app.bsky.feed.like"),
                          ["app.bsky.feed.like"])


class FakeWS:
    """Minimal async-context-manager websocket returning queued frames."""

    def __init__(self, frames, fail_after=None):
        self.frames = list(frames)
        self.fail_after = fail_after

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def recv(self):
        if not self.frames:
            await asyncio.sleep(0.05)
            raise ws_exc.ConnectionClosedOK(None, None)
        item = self.frames.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_stream_reconnect_and_duplicate_skip(monkeypatch):
    """Reconnect resumes from last_seq; inclusive-cursor dupes skipped."""
    stop = asyncio.Event()
    calls = []

    connections = [
        FakeWS([json.dumps(make_envelope(10)), "garbage{",
                ws_exc.ConnectionClosedError(None, None)]),
        FakeWS([json.dumps(make_envelope(10)),  # inclusive cursor duplicate
                json.dumps(make_envelope(11))]),
    ]

    def fake_connect(url, **kw):
        calls.append(url)
        return connections.pop(0) if connections else FakeWS([])

    monkeypatch.setattr(jc.websockets, "connect", fake_connect)

    async def main():
        metrics = IngestionMetrics()
        got = []
        async for e in stream_events("h", ["app.bsky.feed.post"],
                                     stop_event=stop, metrics=metrics,
                                     max_reconnects=5, ping_interval=None):
            got.append(e)
            if len(got) == 2:
                stop.set()
        assert [e["payload"]["seq"] for e in got] == [10, 11]
        assert metrics.invalid_json == 1
        assert metrics.duplicates_skipped == 1
        assert metrics.reconnects == 1
        assert metrics.last_seq == 11
        # second connect resumed from last_seq=10
        assert "cursor=10" in calls[1]

    asyncio.run(asyncio.wait_for(main(), timeout=10))


def test_stream_gives_up_after_max_reconnects(monkeypatch):
    def fake_connect(url, **kw):
        raise OSError("refused")

    monkeypatch.setattr(jc.websockets, "connect", fake_connect)

    async def main():
        metrics = IngestionMetrics()
        got = [
            e async for e in stream_events(
                "h", ["app.bsky.feed.post"], metrics=metrics,
                max_reconnects=2,
            )
        ]
        assert got == []
        assert metrics.reconnects == 3

    asyncio.run(asyncio.wait_for(main(), timeout=10))


def test_stream_stale_cursor_falls_back_to_live(monkeypatch):
    """A rejected resume cursor (HTTP 400) resumes from the live tip."""
    from websockets.datastructures import Headers
    from websockets.http11 import Response

    stop = asyncio.Event()
    calls = []

    def fake_connect(url, **kw):
        calls.append(url)
        if "cursor=" in url:
            raise ws_exc.InvalidStatus(Response(400, "Bad Request", Headers()))
        return FakeWS([json.dumps(make_envelope(100)),
                       json.dumps(make_envelope(101))])

    monkeypatch.setattr(jc.websockets, "connect", fake_connect)

    async def main():
        metrics = IngestionMetrics()
        got = []
        async for e in stream_events("h", ["app.bsky.feed.post"],
                                     start_cursor=5, stop_event=stop,
                                     metrics=metrics, max_reconnects=3,
                                     ping_interval=None):
            got.append(e)
            if len(got) == 2:
                stop.set()
        return metrics, got

    metrics, got = asyncio.run(asyncio.wait_for(main(), timeout=10))
    assert "cursor=5" in calls[0]
    assert "cursor=" not in calls[1]
    assert metrics.cursor_resets == 1
    assert metrics.reconnects == 0
    assert [e["payload"]["seq"] for e in got] == [100, 101]


def test_stream_400_without_cursor_uses_backoff(monkeypatch):
    """A 400 without a cursor falls through to normal bounded backoff."""
    from websockets.datastructures import Headers
    from websockets.http11 import Response

    def fake_connect(url, **kw):
        raise ws_exc.InvalidStatus(Response(400, "Bad Request", Headers()))

    monkeypatch.setattr(jc.websockets, "connect", fake_connect)
    monkeypatch.setattr(jc, "backoff_delay", lambda *a, **k: 0)

    async def main():
        metrics = IngestionMetrics()
        got = [
            e async for e in stream_events(
                "h", ["app.bsky.feed.post"], metrics=metrics,
                max_reconnects=1, ping_interval=None,
            )
        ]
        return metrics, got

    metrics, got = asyncio.run(asyncio.wait_for(main(), timeout=10))
    assert got == []
    assert metrics.cursor_resets == 0
    assert metrics.reconnects == 2
