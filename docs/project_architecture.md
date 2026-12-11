# Project Architecture — Planned Evolution

> **Status:** planning document. Only the *Local ingestion* stage is
> implemented (NB01). Everything below that line is future work and is not
> yet implemented.

## Implemented now (NB01)

```
Bluesky Jetstream v2 (wss, subprotocol xrpc.v1.json)
    └── src/ingestion/jetstream_client.py  (asyncio + websockets)
            └── data/raw/bluesky_events.jsonl   (raw envelopes, append-only)
```

- Server-side filters: `collections=app.bsky.feed.post`, `kinds=commit`.
- Raw envelopes are preserved verbatim — no destructive transformation
  during ingestion.
- `seq` / `cursor` are captured for future deduplication and resume.

## Planned stages

### 1. Batch processing → cloud storage

- Normalise envelopes into a typed schema (pandas → pyarrow → Parquet).
- Partition by ingestion date: `gs://<bucket>/posts/dt=YYYY-MM-DD/`.
- Upload via `google-cloud-storage`; keep JSONL raw zone immutable.

### 2. Warehouse modelling (BigQuery)

- External or native table over the Parquet files.
- Tables: `posts`, `likes`, `reposts`, `replies`; engagement fact tables.
- Deduplication on `at://` URI + `seq` (delivery is **at-least-once** —
  reconnection/replay can produce duplicates, so merges must be idempotent).
- Handle deletes as tombstones.

### 3. SQL analytics

- Topic volume per window (hashtags, n-grams or facet extraction).
- Engagement rates (likes + reposts + replies per post per hour).
- Activity patterns: posting peaks by hour-of-day / day-of-week (UTC).

### 4. Serving

- Streamlit dashboard reading BigQuery via `google-cloud-bigquery` /
  pandas-gbq.
- Deployment on Cloud Run (containerised).

### 5. Operations (stretch)

- Automated cloud ingestion (Cloud Run job / scheduler) instead of a local
  loop.
- Cursor-based resume and historical replay (Jetstream Network Replay).
- Pipeline monitoring, data-quality checks (Great Expectations or custom).
- Docker packaging.

## Reliability notes

- Jetstream is at-least-once; `cursor` resume is inclusive, so the last seen
  event arrives again. Exactly-once is **not** claimed anywhere.
- Reconnect policy: bounded retries with backoff (implemented); persistent
  cursor resume: planned.
