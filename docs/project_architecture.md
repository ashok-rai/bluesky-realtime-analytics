# Project Architecture

This document records both the **original proposal** (kept for reference) and
what is **actually implemented** as of December 2026.

---

## Implemented architecture (Dec 2026)

```
Bluesky Jetstream v2 (wss, kinds=commit)
  collections: app.bsky.feed.post, app.bsky.feed.like, app.bsky.feed.repost
        │
        ▼
src/ingestion/jetstream_client.py   stream_events() — async generator,
        │                            resume via ?cursor=<payload.seq>,
        │                            exponential backoff + jitter,
        │                            duplicate skip (inclusive cursor)
        ▼
src/ingestion/batcher.py            micro-batches: BATCH_SECONDS (300)
        │                            or BATCH_MAX_EVENTS (50 000)
        ▼
src/storage.py + src/pipeline.py    per batch:
        │                            1. raw JSONL.gz → gs://bucket/raw/
        │                               year=/month=/day=/hour=/<batch>.jsonl.gz
        │                            2. manifest raw_written → raw_uploaded
        │                            3. transform → Parquet posts +
        │                               engagement_events → gs://bucket/processed/
        │                            4. manifest processed; cursor saved
        ▼
src/state.py                        state/cursor.json + state/batches.jsonl
                                     (local, gitignored; enables resume +
                                      retry-failed)
        │
        ▼  (next phases — teammate)
BigQuery dataset `bluesky`  →  SQL views  →  Streamlit dashboard
```

### Design decisions actually taken

- **Batch ELT, not streaming.** Events are micro-batched (5 min / 50k) through
  GCS Parquet into BigQuery batch loads. Chosen because the analytical use
  case does not need per-event latency.
- **No Pub/Sub.** The original phase plan mentioned it; it was deliberately
  excluded — a single consumer plus the batch manifest already provides
  buffering, ordering (by `seq`) and retry. Adding a message bus would add a
  service, cost and dedup complexity without analytical benefit.
- **Raw zone is immutable and retained.** `if_generation_match=0` prevents
  overwrites; a 30-day lifecycle rule bounds storage cost and privacy
  exposure. Raw data is the source of truth — transformations can be
  re-run (`python -m src.pipeline process|retry-failed`).
- **Idempotency everywhere.** At-least-once Jetstream delivery is handled by
  inclusive-cursor duplicate skipping in `stream_events`, `event_key`
  dedup in `transform_events`, and conditional (no-overwrite) object writes.
- **Local-first.** `STORAGE_BACKEND=local` reproduces the entire pipeline
  without cloud credentials; `gcs` only changes where objects land.

### Verified results (real runs)

| Run | Events | Rate | Result |
|---|---|---|---|
| 2026-12-11 local, 4×20 s batches | 23 365 | ~390 ev/s | 2 606 posts, 22 010 engagement events |
| 2026-12-13 GCS, 2×20 s batches | 18 287 | ~388–547 ev/s | raw + Parquet objects confirmed in `gs://bluesky-analytics-srh` |

Known data caveats (documented, not bugs): ~1.2% of engagement subjects
match posts observed in-window; ~87% of posts classify as `other` under the
deterministic topic rules; like/repost deletes carry no subject URI.

---

## Original proposal (pre-implementation, kept for reference)

> The sections below describe the plan as originally written. Several
> details changed during implementation — see "Implemented architecture"
> above for what is real.

### Planned stages

#### 1. Batch processing → cloud storage

- Normalise envelopes into a typed schema (pandas → pyarrow → Parquet).
- Partition by ingestion date: `gs://<bucket>/posts/dt=YYYY-MM-DD/`.
- Upload via `google-cloud-storage`; keep JSONL raw zone immutable.

#### 2. Warehouse modelling (BigQuery)

- External or native table over the Parquet files.
- Tables: `posts`, `likes`, `reposts`, `replies`; engagement fact tables.
- Deduplication on `at://` URI + `seq` (delivery is **at-least-once** —
  reconnection/replay can produce duplicates, so merges must be idempotent).
- Handle deletes as tombstones.

#### 3. SQL analytics

- Topic volume per window (hashtags, n-grams or facet extraction).
- Engagement rates (likes + reposts + replies per post per hour).
- Activity patterns: posting peaks by hour-of-day / day-of-week (UTC).

#### 4. Serving

- Streamlit dashboard reading BigQuery via `google-cloud-bigquery` /
  pandas-gbq.
- Deployment on Cloud Run (containerised).

#### 5. Operations (stretch)

- Automated cloud ingestion (Cloud Run job / scheduler) instead of a local
  loop.
- Cursor-based resume and historical replay (Jetstream Network Replay).
- Pipeline monitoring, data-quality checks (Great Expectations or custom).
- Docker packaging.

### Reliability notes

- Jetstream is at-least-once; `cursor` resume is inclusive, so the last seen
  event arrives again. Exactly-once is **not** claimed anywhere.
- Reconnect policy: bounded retries with backoff (implemented); persistent
  cursor resume: planned.
