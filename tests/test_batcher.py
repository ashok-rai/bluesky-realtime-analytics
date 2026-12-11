"""run_batches flush semantics with a fake async stream."""

import asyncio

import pytest

from src.ingestion.batcher import make_batch_id, run_batches


def env(seq):
    return {"payload": {"seq": seq}}


async def fake_stream(events, delay=0.0):
    for e in events:
        if delay:
            await asyncio.sleep(delay)
        yield e


class Collector:
    def __init__(self):
        self.batches = []

    async def __call__(self, events, info):
        self.batches.append((list(events), info))


def test_make_batch_id():
    from datetime import datetime, timezone
    bid = make_batch_id(datetime(2026, 12, 1, 10, 0, 1, tzinfo=timezone.utc), 101, 109)
    assert bid == "20261201T100001Z-101-109"


def test_size_flush():
    async def main():
        got = Collector()
        stop = asyncio.Event()
        stream = fake_stream([env(i) for i in range(1, 8)])
        n = await run_batches(stream, got, batch_seconds=60, batch_max_events=3,
                              stop_event=stop)
        assert n == 3  # 3 + 3 + 1 (remainder flushed at stream end)
        assert [len(b[0]) for b in got.batches] == [3, 3, 1]
        assert got.batches[0][1].first_seq == 1
        assert got.batches[0][1].last_seq == 3
    asyncio.run(main())


def test_time_flush():
    async def main():
        got = Collector()
        stop = asyncio.Event()
        # Slow stream: one event per 50ms; batch window 120ms -> ~3 per batch
        stream = fake_stream([env(i) for i in range(1, 6)], delay=0.05)
        n = await run_batches(stream, got, batch_seconds=0.12, batch_max_events=100,
                              stop_event=stop)
        assert n >= 2
        total = sum(len(b[0]) for b in got.batches)
        assert total == 5
    asyncio.run(main())


def test_stop_event_flushes_remainder():
    async def main():
        got = Collector()
        stop = asyncio.Event()

        async def hanging_stream():
            yield env(1)
            yield env(2)
            stop.set()
            yield env(3)
            while True:  # would hang without the stop check
                await asyncio.sleep(10)
                yield env(9)

        n = await run_batches(hanging_stream(), got, batch_seconds=60,
                              batch_max_events=100, stop_event=stop)
        assert n >= 1
        events = [e for b in got.batches for e in b[0]]
        assert len(events) == 3
    asyncio.run(asyncio.wait_for(main(), timeout=10))


def test_empty_batches_not_flushed():
    async def main():
        got = Collector()

        async def empty():
            return
            yield

        n = await run_batches(empty(), got, batch_seconds=0.05,
                              batch_max_events=10, stop_event=asyncio.Event())
        assert n == 0
        assert got.batches == []
    asyncio.run(main())
