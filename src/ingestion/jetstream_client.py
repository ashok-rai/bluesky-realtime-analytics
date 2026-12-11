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
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlencode

import websockets

logger = logging.getLogger(__name__)

DEFAULT_HOST = "jetstream.us-east.bsky.network"
SUBSCRIBE_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
SUBPROTOCOL = "xrpc.v1.json"

VALID_OPERATIONS = {"create", "update", "delete"}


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
    whichever comes first. Reconnects on dropped connections with linear
    backoff, bounded by ``max_reconnects``. Returns whatever was received,
    even if fewer than ``max_events``.
    """
    events: list[dict[str, Any]] = []
    deadline = asyncio.get_event_loop().time() + duration_s
    attempts = 0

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
                attempts = 0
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
            attempts += 1
            if attempts > max_reconnects:
                logger.error("Giving up after %d reconnect attempts: %s", attempts, exc)
                break
            delay = min(2.0 * attempts, 10.0)
            logger.warning("Connection dropped (%s); reconnecting in %.1fs", exc, delay)
            await asyncio.sleep(delay)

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

    return ParsedEvent(
        valid=True,
        did=payload.get("did"),
        seq=payload.get("seq"),
        cursor=envelope.get("cursor"),
        time=_parse_time(payload.get("time")),
        kind=kind,
        operation=operation,
        collection=collection,
        rkey=payload.get("rkey"),
        text=text if isinstance(text, str) else None,
        raw=envelope,
    )


def validate_event(raw: dict[str, Any]) -> bool:
    """Check that a raw envelope satisfies the NB01 field requirements.

    Valid means: payload is a commit event with ``did``, ``seq``, parseable
    ``time``, ``collection == app.bsky.feed.post``, a known ``operation`` and
    ``rkey``. ``create``/``update`` must carry a ``record``; ``delete`` may not.
    """
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        return False
    if payload.get("did") is None or payload.get("seq") is None:
        return False
    if _parse_time(payload.get("time")) is None:
        return False
    if payload.get("collection") != "app.bsky.feed.post":
        return False
    operation = payload.get("operation")
    if operation not in VALID_OPERATIONS:
        return False
    if not payload.get("rkey"):
        return False
    if operation in {"create", "update"} and not isinstance(payload.get("record"), dict):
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
        if not validate_event(raw):
            stats["invalid"] += 1
        elif parsed.operation != "delete" and parsed.text is None:
            stats["missing_text"] += 1
    return stats
