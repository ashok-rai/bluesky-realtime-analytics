# Handover — Phases 1–3 (Ashok) → Phases 4–6 (Mrudul)

This document describes exactly what exists, what has been verified, and
what the next phases must build on. Read `docs/WORKFLOW.md` alongside it —
it is the operations runbook.

---

## 1. What exists and is verified

- **Ingestion worker** — `python -m src.pipeline run` streams the Bluesky
  Jetstream v2 firehose (`app.bsky.feed.post` / `.like` / `.repost` commit
  events), flushes micro-batches every `BATCH_SECONDS` (default 300 s) or
  `BATCH_MAX_EVENTS` (default 50 000) — whichever comes first — and writes:
  1. immutable `raw/year=/month=/day=/hour=/<batch_id>.jsonl.gz`,
  2. transformed Parquet `posts` + `engagement_events` under
     `processed/<table>/dt=YYYY-MM-DD/<batch_id>.parquet`,
  3. both uploaded to `gs://bluesky-analytics-srh` when
     `STORAGE_BACKEND=gcs`.
- **State** — `state/cursor.json` (resume seq, saved after raw is durable)
  and `state/batches.jsonl` (append-only batch manifest;
  `raw_written → raw_uploaded → processed | failed`).
- **Verified live on GCS (2026-12-13)** — 18 287 events in 2 batches;
  raw + Parquet objects confirmed in the bucket; read-back verified.
- **Tests** — 47 offline unit tests pass (`pytest -q`), GCS mocked.
- **Repo** — `github.com/ashok-rai/bluesky-realtime-analytics` (private),
  `main` pushed.

## 2. Data you will work with

### `posts` (Parquet, one row per post URI — latest state wins)

`post_uri, did, rkey, cid, seq, operation, created_at, event_time,
ingested_at, text, langs, hashtags, mentions, topics, is_reply,
reply_parent_uri, reply_root_uri, is_deleted, deleted_at`

- `event_time` = commit time from the stream — **use this for analytics**.
  `created_at` is the record's own timestamp; `ingested_at` is operational.
- `topics` and `hashtags` are `ARRAY<STRING>` — UNNEST for aggregations.
- `mentions` = DIDs of mentioned accounts (`app.bsky.richtext.facet#mention`
  facets). Added 2026-12-13 — the two `dt=2026-12-13` Parquet objects
  already in the GCS bucket were written before this column existed;
  reprocess-and-reupload is pending (see §5 note).
- Deletes: `is_deleted=true`, `deleted_at` set, text/lists empty.

### `engagement_events` (Parquet, one row per engagement record event)

`event_key, record_uri, engagement_type (like|repost|reply), operation,
actor_did, subject_post_uri, seq, event_time, ingested_at`

- `event_key` = `at-uri|operation|rev` — the deduplication key.
- Likes/reposts: `subject_post_uri` = the post they point at.
- Replies: derived from post creates; `record_uri` = the reply post,
  `subject_post_uri` = the parent post.
- Like/repost **deletes** have `operation='delete'` and no subject
  (Jetstream deletes carry no record) — they cannot be attributed.

## 3. What Phase 4 must build

1. **BigQuery load** — new `src/warehouse.py`. Dataset `bluesky` already
   exists. Load the Parquet files from their GCS URIs into tables
   `posts` and `engagement_events`.
   - **Do not append blindly.** Batches can be reprocessed; load into a
     staging table per batch, then `MERGE` on `post_uri` (posts) /
     `event_key` (engagement). Otherwise counts inflate.
   - Partition by `DATE(event_time)`; cluster on `post_uri` /
     `engagement_type` if useful.
2. **SQL views** — create `sql/` (doesn't exist yet). Required queries
   (PROJECT_PLAN.md, M5):
   - posts per topic per hour
   - most discussed topics
   - topic growth between consecutive windows (`LAG`)
   - posting activity by hour-of-day / day-of-week
   - likes/reposts/replies counts over time
   - engagement by topic, joined on `subject_post_uri = post_uri`
     **with coverage % reported** (see caveats)
3. Keep queries partition-aware (`WHERE event_time >= …`) to control cost.

## 4. Data caveats — respect these in every chart and claim

- **Engagement coverage ~1%.** Only ~1.2% of like/repost subjects match
  posts observed in the same window, because most liked posts predate our
  observation. Present engagement as *observed* engagement, never
  platform-wide. Coverage grows with longer observation windows —
  accumulate data early.
- **~87% of posts classify as `other`.** The topic rules
  (`config/topics.yaml`) are simple hashtag/keyword matching. Consider
  refining rules or incorporating mentions before the dashboard phase.
- **At-least-once delivery.** Jetstream redelivers after reconnects.
  Ingestion and transform already dedup; keep the MERGE idempotent.
- **Small sample.** Short collection runs mean trends are demonstrative,
  not statistically meaningful — say so in the report.

## 5. Ops you will need

- **Runbook:** `docs/WORKFLOW.md` — setup, demo procedure, troubleshooting.
- **Reprocess a batch:** `python -m src.pipeline process --raw-file <path>`
- **Reprocess failures:** `python -m src.pipeline retry-failed`
- **Known bug (Ashok's TODO):** a cursor older than Jetstream's bounded
  replay window causes HTTP 400 on every reconnect — the worker retries
  politely but collects nothing. If a run shows 0 events with reconnects
  climbing, delete `state/cursor.json` and restart. Timestamp-cursor
  fallback is planned (M8).
- **Credentials:** `gcloud auth application-default login`. Service
  account `bluesky-pipeline@…` currently has `roles/storage.objectAdmin`
  on the bucket **only** — BigQuery work needs `roles/bigquery.dataEditor`
  (dataset) and `roles/bigquery.jobUser` (project). Ask Ashok before
  granting.
- **Raw lifecycle:** objects under `raw/` auto-delete after 30 days —
  reprocess anything important before then.
- **Schema note (mentions):** local Parquet was reprocessed 2026-12-13 and
  includes `mentions`; the GCS copies of the two `dt=2026-12-13` batches do
  not (immutable writes — no overwrite). Before loading to BigQuery, delete
  those four objects and re-upload the reprocessed versions, or load with
  schema autodetect handling the drift.

## 6. Suggested split of remaining work

| Phase | Scope | Owner |
|---|---|---|
| 4 — Analytics | `src/warehouse.py`, `sql/*.sql`, SQL views | Mrudul (Ashok can pair-review) |
| 5 — Dashboard | `dashboard/app.py` Streamlit reading BQ views | Mrudul |
| 6 — Deployment | Dockerfile, GCP deploy, monitoring | Mrudul |

Deployment notes for Phase 6: the ingestion worker holds a continuous
outbound WebSocket — it fits a Compute Engine VM or Cloud Run worker pool,
**not** a Cloud Run job or request-triggered service. The dashboard fits a
Cloud Run service (scale-to-zero). See `docs/project_architecture.md` for
the rationale behind excluding Pub/Sub — reuse it in the report's
architecture-justification section.
