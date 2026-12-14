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
        ▼
src/warehouse.py                    stateless loader — list processed
        │                            Parquet in GCS → staging _stg_<table>
        │                            (WRITE_TRUNCATE) → idempotent MERGE →
        │                            drop staging; every query capped by
        │                            BQ_MAX_BYTES_BILLED
        ▼
BigQuery dataset `bluesky` (europe-west3, created 2026-12-14)
  posts            PARTITION BY DATE(event_time), CLUSTER BY post_uri
  engagement_events PARTITION BY DATE(event_time),
                   CLUSTER BY engagement_type, subject_post_uri
        │
        ▼
Base views (sql/views.sql)          v_posts_current (excludes deleted),
                                     v_engagement_net (creates with no
                                     later delete)
        │
        ▼  (next phases — teammate)
Analytical SQL views  →  Streamlit dashboard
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
  dedup in `transform_events`, conditional (no-overwrite) writes for raw,
  and MERGE-based loading into BigQuery (re-loading the same files changes
  nothing — verified live).
- **Raw immutable, processed overwritable.** Raw objects use
  `if_generation_match=0`; processed Parquet is derived data, so uploads
  pass `overwrite=True` and reprocessing can repair GCS in place.
- **Stale-cursor fallback.** A resume cursor outside Jetstream's bounded
  replay window gets HTTP 400; the worker drops it and reconnects at the
  live tip (WARNING + `cursor_resets` metric). Events in the gap are not
  collected.
- **Local-first.** `STORAGE_BACKEND=local` reproduces the entire pipeline
  without cloud credentials; `gcs` only changes where objects land.

### Verified results (real runs)

| Run | Events | Rate | Result |
|---|---|---|---|
| 2026-12-11 local, 4×20 s batches | 23 365 | ~390 ev/s | 2 606 posts, 22 010 engagement events |
| 2026-12-13 GCS, 2×20 s batches | 18 287 | ~388–547 ev/s | raw + Parquet objects confirmed in `gs://bluesky-analytics-srh` |
| 2026-12-14 BigQuery | — | — | `load --all` twice → 2nd run affects 0 rows; keys unique; views live |
| 2026-12-14 stale cursor (live) | 7 895 | ~283–584 ev/s | old cursor rejected once → auto-reset to live tip, `cursor_resets=1` |
| 2026-12-14 BigQuery load | — | — | `posts` 2 008 / `engagement_events` 17 201; reload → affected_rows 0 (idempotent); after a new run: 3 546 / 24 457 |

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
- Reconnect policy: exponential backoff with jitter (implemented); cursor
  resume via `payload.seq` (implemented); stale cursors (HTTP 400, outside
  the replay window) fall back to the live tip automatically (implemented
  2026-12-14).
