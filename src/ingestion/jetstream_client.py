"""Async client for the Bluesky Jetstream v2 streaming API.

Jetstream v2 delivers JSON envelopes of the form::

    {"$type": "message", "cursor": 12345, "payload": {...}}

For commit events the payload carries ``did``, ``seq``, ``time`` (ISO-8601),
``operation`` (create | update | delete), ``collection``, ``rkey``, ``rev``,
``cid`` and (for non-delete operations) the decoded ``record``.

Delivery is at-least-once: consumers must treat ``seq``/``at://`` URIs as
idempotency keys rather than assume exactly-once processing.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlencode

import websockets
import websockets.exceptions

logger = logging.getLogger(__name__)

DEFAULT_HOST = "jetstream.us-east.bsky.network"
SUBSCRIBE_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
SUBPROTOCOL = "xrpc.v1.json"

VALID_OPERATIONS = {"create", "update", "delete"}

# Collections subscribed to by default in the pipeline worker. Likes and
# reposts are engagement records pointing at posts via record.subject.
DEFAULT_COLLECTIONS = (
    "app.bsky.feed.post",
    "app.bsky.feed.like",
    "app.bsky.feed.repost",
)
POST_COLLECTION = "app.bsky.feed.post"
ENGAGEMENT_COLLECTIONS = ("app.bsky.feed.like", "app.bsky.feed.repost")


@dataclass
class ParsedEvent:
    """Normalised view of a single Jetstream event."""

    valid: bool
    did: str | None = None
    seq: int | None = None
    cursor: int | None = None
    time: datetime | None = None
    kind: str | None = None
    operation: str | None = None
    collection: str | None = None
    rkey: str | None = None
    text: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


def build_subscription_url(
    host: str = DEFAULT_HOST,
    collections: Iterable[str] = ("app.bsky.feed.post",),
    kinds: Iterable[str] = ("commit",),
    cursor: int | None = None,
) -> str:
    """Build a Jetstream ``subscribeEvents`` WebSocket URL.

    ``collections``, ``kinds`` and ``cursor`` map to the server-side filters
    documented at https://bsky.network/docs/jetstream/.
    """
    params: list[tuple[str, str]] = []
    params += [("collections", c) for c in collections]
    params += [("kinds", k) for k in kinds]
    if cursor is not None:
        params.append(("cursor", str(cursor)))
    query = urlencode(params)
    return f"wss://{host}{SUBSCRIBE_PATH}?{query}"


def backoff_delay(
    attempt: int,
    initial: float = 1.0,
    maximum: float = 60.0,
    rng: random.Random | None = None,
) -> float:
    """Full-jitter exponential backoff: uniform(0, min(maximum, initial*2**(attempt-1)))."""
    cap = min(maximum, initial * (2 ** (attempt - 1)))
    return (rng or random).uniform(0, cap)


@dataclass
class IngestionMetrics:
    """Counters accumulated over a streaming session."""

    received: int = 0
    invalid_json: int = 0
    reconnects: int = 0
    cursor_resets: int = 0
    duplicates_skipped: int = 0
    last_seq: int | None = None


async def stream_events(
    host: str,
    collections: Iterable[str],
    *,
    start_cursor: int | None = None,
    stop_event: asyncio.Event | None = None,
    metrics: IngestionMetrics | None = None,
    max_reconnects: int | None = None,
    open_timeout: float = 20.0,
    ping_interval: float = 20.0,
    ping_timeout: float = 20.0,
) -> AsyncIterator[dict[str, Any]]:
    """Yield decoded Jetstream envelopes, reconnecting on failures.

    On every (re)connect the URL carries ``cursor`` = ``metrics.last_seq``
    (or ``start_cursor`` for the first connect); because the server cursor
    is inclusive, frames whose ``payload.seq <= last_seq`` are skipped and
    counted as duplicates. Undecodable frames are counted, never raised.
    ``max_reconnects=None`` retries forever. Stops promptly when
    ``stop_event`` is set. ``asyncio.CancelledError`` propagates.
    """
    metrics = metrics if metrics is not None else IngestionMetrics()
    attempt = 0

    while stop_event is None or not stop_event.is_set():
        cursor = metrics.last_seq if metrics.last_seq is not None else start_cursor
        url = build_subscription_url(host=host, collections=collections, cursor=cursor)
        got_frame = False
        try:
            async with websockets.connect(
                url,
                subprotocols=[SUBPROTOCOL],
                open_timeout=open_timeout,
                ping_interval=ping_interval,
                ping_timeout=ping_timeout,
            ) as ws:
                logger.info("Connected to %s", url)
                while stop_event is None or not stop_event.is_set():
                    try:
                        # Race recv against the stop flag so shutdown never
                        # blocks on a quiet socket.
                        frame = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    got_frame = True
                    try:
                        envelope = json.loads(frame)
                    except (json.JSONDecodeError, TypeError) as exc:
                        metrics.invalid_json += 1
                        logger.warning("Skipping undecodable frame: %s", exc)
                        continue
                    if not isinstance(envelope, dict):
                        metrics.invalid_json += 1
                        continue
                    seq = envelope.get("payload", {}).get("seq") if isinstance(envelope.get("payload"), dict) else None
                    if isinstance(seq, int):
                        if metrics.last_seq is not None and seq <= metrics.last_seq:
                            metrics.duplicates_skipped += 1
                            continue
                        metrics.last_seq = seq
                    metrics.received += 1
                    yield envelope
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # connection closed, refused, DNS, etc.
            if stop_event is not None and stop_event.is_set():
                return
            if (isinstance(exc, websockets.exceptions.InvalidStatus)
                    and exc.response.status_code == 400 and cursor is not None):
                # Cursor is older than Jetstream's bounded replay window: retrying it
                # can never succeed, so resume from the live tip and report the gap.
                logger.warning(
                    "Jetstream rejected resume cursor %s (HTTP 400, likely outside the replay "
                    "window); resuming from live tip - events after this cursor until now are "
                    "NOT collected", cursor)
                metrics.cursor_resets += 1
                metrics.last_seq = None
                start_cursor = None
                continue
            metrics.reconnects += 1
            if got_frame:
                attempt = 0  # connection was healthy until it dropped
            attempt += 1
            if max_reconnects is not None and attempt > max_reconnects:
                logger.error("Giving up after %d reconnect attempts: %s", attempt, exc)
                return
            delay = backoff_delay(attempt)
            logger.warning("Connection dropped (%s); reconnecting in %.1fs", exc, delay)
            if stop_event is not None:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(delay)
        else:
            return  # stop_event set: leave the generator cleanly


async def receive_events(
    url: str,
    max_events: int,
    duration_s: float,
    *,
    open_timeout: float = 20.0,
    ping_interval: float = 20.0,
    ping_timeout: float = 20.0,
    max_reconnects: int = 3,
) -> list[dict[str, Any]]:
    """Collect raw Jetstream event envelopes.

    Stops when ``max_events`` is reached or ``duration_s`` seconds elapse,
    whichever comes first. Reconnects on dropped connections with
    exponential backoff (``backoff_delay``), bounded by ``max_reconnects``.
    Returns whatever was received, even if fewer than ``max_events``.
    """
    events: list[dict[str, Any]] = []
    deadline = asyncio.get_event_loop().time() + duration_s
    attempt = 0

    while len(events) < max_events:
        remaining = deadline - asyncio.get_event_loop().time()
        if remaining <= 0:
            break
        try:
            async with websockets.connect(
                url,
                subprotocols=[SUBPROTOCOL],
                open_timeout=open_timeout,
                ping_interval=ping_interval,
                ping_timeout=ping_timeout,
            ) as ws:
                attempt = 0
                logger.info("Connected to %s", url)
                while len(events) < max_events:
                    remaining = deadline - asyncio.get_event_loop().time()
                    if remaining <= 0:
                        break
                    try:
                        frame = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    except asyncio.TimeoutError:
                        break
                    try:
                        events.append(json.loads(frame))
                    except (json.JSONDecodeError, TypeError) as exc:
                        logger.warning("Skipping undecodable frame: %s", exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # connection closed, refused, DNS, etc.
            attempt += 1
            if attempt > max_reconnects:
                logger.error("Giving up after %d reconnect attempts: %s", attempt, exc)
                break
            delay = backoff_delay(attempt)
            logger.warning("Connection dropped (%s); reconnecting in %.1fs", exc, delay)
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(delay, remaining))

    logger.info("Collected %d events", len(events))
    return events


def _parse_time(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp into an aware UTC datetime."""
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_event(raw: str | dict[str, Any]) -> ParsedEvent:
    """Parse one Jetstream envelope into a :class:`ParsedEvent`.

    Never raises on malformed input; check ``.valid`` and ``.error``.
    """
    if isinstance(raw, str):
        try:
            envelope = json.loads(raw)
        except json.JSONDecodeError as exc:
            return ParsedEvent(valid=False, error=f"invalid JSON: {exc}")
    else:
        envelope = raw

    if not isinstance(envelope, dict):
        return ParsedEvent(valid=False, error="envelope is not an object")

    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        return ParsedEvent(valid=False, raw=envelope, error="missing payload")

    payload_type = payload.get("$type", "")
    kind = payload_type.rsplit("#", 1)[-1] if isinstance(payload_type, str) else None

    operation = payload.get("operation")
    collection = payload.get("collection")
    record = payload.get("record") if isinstance(payload.get("record"), dict) else None
    text = record.get("text") if record else None

    # Real v2 envelopes carry no top-level "cursor"; payload.seq is the
    # resume key accepted by ?cursor=N (inclusive, at-least-once).
    cursor = envelope.get("cursor")
    if cursor is None:
        cursor = payload.get("seq")

    return ParsedEvent(
        valid=True,
        did=payload.get("did"),
        seq=payload.get("seq"),
        cursor=cursor,
        time=_parse_time(payload.get("time")),
        kind=kind,
        operation=operation,
        collection=collection,
        rkey=payload.get("rkey"),
        text=text if isinstance(text, str) else None,
        raw=envelope,
    )


def record_uri(payload: dict[str, Any]) -> str:
    """Return the AT-URI identifying the record a commit payload touches."""
    return f"at://{payload.get('did')}/{payload.get('collection')}/{payload.get('rkey')}"


def event_key(payload: dict[str, Any]) -> str:
    """Idempotency key for a commit event: uri|operation|rev."""
    return f"{record_uri(payload)}|{payload.get('operation')}|{payload.get('rev')}"


def validate_event(
    raw: dict[str, Any],
    collections: Iterable[str] = (POST_COLLECTION,),
) -> bool:
    """Check that a raw envelope satisfies the NB01 field requirements.

    Valid means: payload is a commit event with ``did``, ``seq``, parseable
    ``time``, ``collection`` in ``collections``, a known ``operation`` and
    ``rkey``. ``create``/``update`` must carry a ``record``; ``delete`` may
    not. Like/repost create/update additionally require
    ``record.subject.uri`` — that URI is the only link to the target post.
    """
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        return False
    if payload.get("did") is None or payload.get("seq") is None:
        return False
    if _parse_time(payload.get("time")) is None:
        return False
    collection = payload.get("collection")
    if collection not in collections:
        return False
    operation = payload.get("operation")
    if operation not in VALID_OPERATIONS:
        return False
    if not payload.get("rkey"):
        return False
    record = payload.get("record")
    if operation in {"create", "update"}:
        if not isinstance(record, dict):
            return False
        if collection in ENGAGEMENT_COLLECTIONS:
            subject = record.get("subject")
            if not isinstance(subject, dict) or not isinstance(subject.get("uri"), str):
                return False
    return True


def append_jsonl(events: Iterable[dict[str, Any]], path: str | Path) -> int:
    """Append raw event envelopes to a JSONL file (one object per line, UTF-8).

    Returns the number of lines written.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("a", encoding="utf-8") as fh:
        for event in events:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            count += 1
    return count


def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    """Load a JSONL file back into a list of dicts."""
    records = []
    with Path(path).open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def event_statistics(events: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Compute NB01 collection statistics over raw envelopes."""
    stats = {
        "total": 0,
        "create": 0,
        "update": 0,
        "delete": 0,
        "other_kind": 0,
        "invalid": 0,
        "missing_text": 0,
    }
    for raw in events:
        stats["total"] += 1
        parsed = parse_event(raw)
        if parsed.kind != "commit":
            stats["other_kind"] += 1
        if parsed.operation in VALID_OPERATIONS:
            stats[parsed.operation] += 1
        if parsed.collection:
            short = parsed.collection.rsplit(".", 1)[-1]
            stats[short] = stats.get(short, 0) + 1
        if not validate_event(raw, DEFAULT_COLLECTIONS):
            stats["invalid"] += 1
        elif (parsed.collection == POST_COLLECTION
              and parsed.operation != "delete" and parsed.text is None):
            stats["missing_text"] += 1
    return stats
