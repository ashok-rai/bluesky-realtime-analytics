"""Micro-batching over an async event stream.

Batches are flushed when they reach ``batch_max_events``, when
``batch_seconds`` has elapsed since the batch start, when the stream
ends, or when ``stop_event`` is set (remaining events are flushed first).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

_STREAM_END = object()  # queue sentinel


@dataclass
class BatchInfo:
    """Metadata describing one flushed batch."""

    batch_id: str
    start: datetime
    end: datetime
    count: int
    first_seq: int | None
    last_seq: int | None


def make_batch_id(start: datetime, first_seq: int | None, last_seq: int | None) -> str:
    """Deterministic batch id: UTC start timestamp plus the seq range."""
    return f"{start.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}-{first_seq}-{last_seq}"


def _seqs(events: list[dict[str, Any]]) -> tuple[int | None, int | None]:
    seqs = [
        p.get("seq")
        for e in events
        if isinstance((p := e.get("payload")), dict) and isinstance(p.get("seq"), int)
    ]
    return (seqs[0], seqs[-1]) if seqs else (None, None)


async def run_batches(
    stream: AsyncIterator[dict[str, Any]],
    on_batch: Callable[[list[dict[str, Any]], BatchInfo], Awaitable[None]],
    *,
    batch_seconds: float,
    batch_max_events: int,
    stop_event: asyncio.Event,
) -> int:
    """Consume ``stream`` and flush micro-batches through ``on_batch``.

    Returns the number of batches flushed. A producer task feeds an
    ``asyncio.Queue`` (the stream's ``__anext__`` is never wrapped in
    ``wait_for``, which would kill the generator on cancellation); the
    consumer waits on the queue with the remaining batch window as its
    timeout so time-based flushes fire on schedule.
    """
    loop = asyncio.get_event_loop()
    queue: asyncio.Queue = asyncio.Queue()

    async def produce() -> None:
        try:
            async for item in stream:
                await queue.put(item)
                if stop_event.is_set():
                    break
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("event stream failed")
        finally:
            await queue.put(_STREAM_END)

    producer = asyncio.create_task(produce())

    flushed = 0
    batch: list[dict[str, Any]] = []
    batch_start: datetime | None = None
    batch_started_at: float | None = None
    stream_ended = False

    async def flush() -> None:
        nonlocal flushed, batch, batch_start, batch_started_at
        if not batch:
            batch_start = batch_started_at = None
            return
        first_seq, last_seq = _seqs(batch)
        info = BatchInfo(
            batch_id=make_batch_id(batch_start, first_seq, last_seq),
            start=batch_start,
            end=datetime.now(timezone.utc),
            count=len(batch),
            first_seq=first_seq,
            last_seq=last_seq,
        )
        events = batch
        batch = []
        batch_start = batch_started_at = None
        await on_batch(events, info)
        flushed += 1

    try:
        while True:
            deadline = batch_seconds if batch_started_at is None else max(
                0.0, batch_seconds - (loop.time() - batch_started_at)
            )
            # Poll the stop flag between queue waits so shutdown is prompt
            # even when the stream is quiet.
            timeout = min(deadline if deadline > 0 else 1.0, 1.0)
            try:
                item = await asyncio.wait_for(queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                item = None
            if item is _STREAM_END:
                stream_ended = True
                break
            if item is not None:
                if batch_started_at is None:
                    batch_start = datetime.now(timezone.utc)
                    batch_started_at = loop.time()
                batch.append(item)
            if len(batch) >= batch_max_events:
                await flush()
            elif (
                batch
                and batch_started_at is not None
                and loop.time() - batch_started_at >= batch_seconds
            ):
                await flush()
            if stop_event.is_set():
                # Drain anything already queued, then flush the remainder.
                while True:
                    try:
                        item = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if item is _STREAM_END:
                        stream_ended = True
                        break
                    batch.append(item)
                break
        await flush()
        if stop_event.is_set() and not stream_ended:
            logger.info("stop requested; flushed %d batches", flushed)
    finally:
        producer.cancel()
        try:
            await producer
        except (asyncio.CancelledError, Exception):
            pass
    return flushed
