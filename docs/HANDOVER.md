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
- **Warehouse layer** — `src/warehouse.py` + `sql/` (delivered by Ashok,
  verified live 2026-12-14). BigQuery dataset `bluesky` (europe-west3)
  contains tables `posts` and `engagement_events` (both partitioned
  `DATE(event_time)`, clustered) plus base views `v_posts_current` and
  `v_engagement_net`. `python -m src.warehouse setup|load|status` — the
  loader is stateless, idempotent (re-loading the same files yields
  `affected_rows=0`), and every query is capped by
  `BQ_MAX_BYTES_BILLED`. Live counts after the latest load: `posts`
  3 546 rows, `engagement_events` 24 457 rows.
- **Tests** — 64 offline unit tests pass (`pytest -q`), GCS + BigQuery
  mocked.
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
  facets). The two `dt=2026-12-13` Parquet objects that predated this
  column were reprocessed and re-uploaded on 2026-12-14 — schema drift
  resolved.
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

The warehouse base layer is already done (Ashok): `src/warehouse.py`
stages processed Parquet from GCS into `_stg_<table>` and MERGEs
idempotently into `posts` / `engagement_events`; `sql/` holds the DDL,
both MERGE statements, and base views `v_posts_current` /
`v_engagement_net` — build the analytical views **on top of these**.

Phase 4 = **analytical views/queries** (PROJECT_PLAN.md M6):
- posts per topic per hour
- most discussed topics
- topic growth between consecutive windows (`LAG`)
- posting activity by hour-of-day / day-of-week
- likes/reposts/replies counts over time
- engagement by topic, joined on `subject_post_uri = post_uri`
  **with coverage % reported** (see caveats)

Keep queries partition-aware (`WHERE event_time >= …`) to control cost;
every job is already capped by `BQ_MAX_BYTES_BILLED` (default 2 GB).
Runbook: `docs/WORKFLOW.md` §3.4 (BigQuery quickstart + access grants).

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

- **Runbook:** `docs/WORKFLOW.md` — setup, BigQuery quickstart (§3.4),
  demo procedure, troubleshooting.
- **Reprocess a batch:** `python -m src.pipeline process --raw-file <path>`
  (re-uploads processed outputs too when `STORAGE_BACKEND=gcs` —
  processed objects are derived data and overwritable; raw stays
  immutable).
- **Reprocess failures:** `python -m src.pipeline retry-failed`
- **Stale cursor:** a cursor older than Jetstream's bounded replay window
  gets HTTP 400 — the worker logs a WARNING, drops the cursor and resumes
  at the live tip (`cursor_resets` counted). Events in the gap are not
  collected; note it if the gap matters for analysis.
- **Credentials:** `gcloud auth application-default login`. Access grants
  for Mrudul and the pipeline service account (BigQuery roles) are in
  `docs/WORKFLOW.md` §3.4 — Ashok runs them.
- **Raw lifecycle:** objects under `raw/` auto-delete after 30 days —
  reprocess anything important before then.
- **Cost:** continuous ingestion (~300–550 events/s ≈ tens of millions of
  events/day) would exceed BigQuery's 10 GB free storage tier within
  days — collect in bounded windows (a few hours). Queries are
  byte-capped and the engagement MERGE is partition-pruned.

## 6. Suggested split of remaining work

| Phase | Scope | Owner |
|---|---|---|
| 4 — Analytics | Analytical SQL views/queries on `v_posts_current` / `v_engagement_net` (warehouse load layer already delivered by Ashok) | Mrudul |
| 5 — Dashboard | `dashboard/app.py` Streamlit reading BQ views | Mrudul |
| 6 — Deployment | Dockerfile, GCP deploy, monitoring | Mrudul |

Deployment notes for Phase 6: the ingestion worker holds a continuous
outbound WebSocket — it fits a Compute Engine VM or Cloud Run worker pool,
**not** a Cloud Run job or request-triggered service. The dashboard fits a
Cloud Run service (scale-to-zero). See `docs/project_architecture.md` for
the rationale behind excluding Pub/Sub — reuse it in the report's
architecture-justification section.
