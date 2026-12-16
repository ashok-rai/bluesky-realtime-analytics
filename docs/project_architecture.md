# Project Architecture

Architecture of the implemented system as of December 2026 (all phases
complete). Design decisions are annotated for the report's
architecture-justification section.

---

## Implemented architecture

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
BigQuery dataset `bluesky` (europe-west3)
  posts             PARTITION BY DATE(event_time), CLUSTER BY post_uri
  engagement_events PARTITION BY DATE(event_time),
                    CLUSTER BY engagement_type, subject_post_uri
        │
        ▼
Base views (sql/views.sql)          v_posts_current (excludes deleted),
                                     v_engagement_net (creates with no
                                     later delete)
        │
        ▼
src/analytics/                      Python analytics layer over BigQuery:
        │                            cleaning, high-activity account and
        │                            language filtering, TF-IDF keywords,
        │                            spaCy NER entities, trend momentum
        │                            (current vs. previous window),
        │                            engagement scoring; queries byte-capped
        │                            by BQ_DASHBOARD_MAX_BYTES
        ▼
dashboard/app.py                    Bluesky Pulse — Streamlit + Plotly,
                                     60 s cache, manual refresh
        │
        ▼
Docker (multi-stage, non-root)      same image serves dashboard (default)
        │                            and ingestion worker (compose profile);
        ▼                            deployed locally, on Compute Engine,
                                     or Cloud Run
```

## Design decisions actually taken

- **Batch ELT, not streaming.** Events are micro-batched (5 min / 50k)
  through GCS Parquet into BigQuery batch loads. Chosen because the
  analytical use case does not need per-event latency — this is the core
  cost/performance trade-off of the whole design.
- **Lakehouse-ish shape: GCS data lake + BigQuery warehouse.** Raw and
  processed zones live as immutable/derived objects in GCS; BigQuery is the
  governed query layer. No separate Lambda/Kappa speed layer is needed —
  the batch cadence (minutes) matches the analytical question.
- **No Pub/Sub/Kafka.** The original phase plan mentioned a message bus; it
  was deliberately excluded — a single consumer plus the batch manifest
  already provides buffering, ordering (by `seq`) and retry. A bus would
  add cost and dedup complexity without analytical benefit.
- **Raw zone is immutable and bounded.** `if_generation_match=0` prevents
  overwrites; a 30-day lifecycle rule bounds storage cost and privacy
  exposure. Raw data is the source of truth — transformations can be
  re-run (`python -m src.pipeline process|retry-failed`).
- **Idempotency everywhere.** At-least-once Jetstream delivery is handled
  by inclusive-cursor duplicate skipping in `stream_events`, `event_key`
  dedup in `transform_events`, conditional (no-overwrite) writes for raw,
  and MERGE-based loading into BigQuery (re-loading the same files changes
  nothing — verified live).
- **Analytics in Python, not SQL views.** TF-IDF keyword extraction, spaCy
  NER and window-over-window trend momentum are iterative dataframe
  operations that fit pandas/scikit-learn far better than nested SQL —
  BigQuery remains the storage/scans layer, Python the analysis layer.
  Cost is controlled by time-bounded, byte-capped queries.
- **One container image, two roles.** The multi-stage Dockerfile runs the
  Streamlit dashboard by default and the ingestion worker via a Compose
  profile / command override. The dashboard fits scale-to-zero Cloud Run;
  the ingestion worker holds a continuous outbound WebSocket, so it fits a
  VM or always-on container, not a request-triggered service.
- **Stale-cursor fallback.** A resume cursor outside Jetstream's bounded
  replay window gets HTTP 400; the worker drops it and reconnects at the
  live tip (WARNING + `cursor_resets` metric). Events in the gap are not
  collected.
- **Local-first.** `STORAGE_BACKEND=local` reproduces the entire pipeline
  without cloud credentials; `gcs` only changes where objects land.

## Cost, scalability, performance (the rubric justification)

- **Cost:** serverless GCS + BigQuery charge per byte stored/scanned. Byte
  caps on every query (`BQ_MAX_BYTES_BILLED`, `BQ_DASHBOARD_MAX_BYTES`),
  partition pruning, the 30-day raw lifecycle and bounded collection
  windows keep a multi-hour demo inside the free tier.
- **Scalability:** GCS/BigQuery scale transparently; the loader is
  stateless, so any number of machines can load disjoint date partitions;
  the firehose rate (~300–550 events/s) is far below what one async
  consumer handles.
- **Performance:** partitioning on `event_time` + clustering on join keys
  keeps MERGE and dashboard scans small; the dashboard caches results for
  60 s so repeated views cost nothing.

## Verified results (real runs)

| Run | Events | Rate | Result |
|---|---|---|---|
| 2026-12-11 local, 4×20 s batches | 23 365 | ~390 ev/s | 2 606 posts, 22 010 engagement events |
| 2026-12-13 GCS, 2×20 s batches | 18 287 | ~388–547 ev/s | raw + Parquet objects confirmed in `gs://bluesky-analytics-srh` |
| 2026-12-14 BigQuery | — | — | `load --all` twice → 2nd run affects 0 rows; keys unique; views live |
| 2026-12-14 stale cursor (live) | 7 895 | ~283–584 ev/s | old cursor rejected once → auto-reset to live tip, `cursor_resets=1` |
| 2026-12-14 incremental load | — | — | `posts` 3 546 / `engagement_events` 24 457 after new batches |

Known data caveats (documented, not bugs): ~1.2% of engagement subjects
match posts observed in-window; ~87% of posts classify as `other` under the
deterministic topic rules; like/repost deletes carry no subject URI.

---

## Evolution notes (original proposal vs. implementation)

The original proposal planned: batch processing into cloud storage ✅,
BigQuery warehouse modelling ✅, SQL analytics *(implemented as a Python
analytics layer instead — see decision above)*, a Streamlit dashboard on
Cloud Run ✅, and stretch operations (automated cloud ingestion, Docker
packaging ✅). Pub/Sub was considered and deliberately dropped; the rest of
the plan was implemented as designed.
