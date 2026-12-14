# Project Plan — Bluesky Real-Time Analytics

End-to-end cloud data pipeline answering:
**"How do trending topics and user engagement on Bluesky evolve over time?"**

- **Status:** Phases 1–3 complete + BigQuery warehouse layer (load/MERGE,
  base views) implemented and verified live
- **Last updated:** 2026-12-14
- **Repo:** https://github.com/ashok-rai/bluesky-realtime-analytics (private)
- **Docs:** `README.md` · `docs/project_architecture.md` ·
  `docs/WORKFLOW.md` (operations runbook) · `notebooks/NB02_pipeline_walkthrough.ipynb`

## 1. Overview

| Layer | Technology | Status |
|---|---|---|
| Language | Python 3.13 | Done |
| Streaming | `websockets` + `asyncio` — Jetstream v2 (`xrpc.v1.json`) | Done |
| Raw storage | gzip JSONL → `gs://bluesky-analytics-srh/raw/` | Done (live-verified) |
| Transform | pandas / pyarrow → Parquet (`posts`, `engagement_events`) | Done |
| Processed storage | Parquet → `gs://bluesky-analytics-srh/processed/` | Done (live-verified) |
| State | `state/cursor.json` + `state/batches.jsonl` manifest | Done |
| Warehouse | BigQuery `bluesky` — tables + base views, staging + MERGE loader | Done (live-verified) |
| Analytics | Analytical SQL views (Phase 4) | Planned |
| Dashboard | Streamlit on Cloud Run | Planned |
| Deploy | Docker + Cloud Run job / scheduler | Planned |
| CI | GitHub Actions | Planned |

## 2. Architecture

```mermaid
flowchart LR
    JS[Bluesky Jetstream v2<br/>WebSocket firehose] --> ING[stream_events<br/>async generator]
    ING --> BAT[run_batches<br/>5 min / 50k events]
    BAT --> RAW[raw JSONL.gz<br/>gs://.../raw/year=/month=/day=/hour=/]
    RAW --> PROC[transform_events<br/>pandas / pyarrow]
    PROC --> PQ[Parquet<br/>gs://.../processed/&lt;table&gt;/dt=YYYY-MM-DD/]
    PQ --> STG[staging _stg_&lt;table&gt;<br/>WRITE_TRUNCATE]
    STG --> BQ[(BigQuery MERGE<br/>posts + engagement_events)]
    BQ --> V[base views]
    V --> AN[analytical views — Phase 4]
    AN --> ST[Streamlit dashboard — Phase 5]
```

**Key design decisions** (details in `docs/project_architecture.md`):

- **Batch ELT** — micro-batches, not per-event streaming; latency isn't needed.
- **No Pub/Sub** — single consumer + batch manifest already gives buffering,
  ordering (`seq`) and retry.
- **Immutable raw zone** — `if_generation_match=0`; 30-day lifecycle bounds
  cost and privacy exposure. Raw is the source of truth; transforms can re-run
  via `python -m src.pipeline process|retry-failed`.
- **Idempotent at-least-once** — inclusive-cursor duplicate skip +
  `event_key` dedup + conditional (no-overwrite) object writes.
- **Local-first** — `STORAGE_BACKEND=local` runs the full pipeline without
  cloud credentials.

## 3. State & resume

Ingestion is checkpointed, not polled. Two local files (gitignored) carry
all recovery state:

- **`state/cursor.json`** — `{seq, ts}`: last processed `payload.seq`. Saved
  atomically once per batch, *after* the raw object is durable (raw is the
  source of truth). On every WebSocket (re)connect the client subscribes
  with `?cursor=<seq>`; because Jetstream's cursor is inclusive, the
  boundary event is redelivered and skipped via `seq` dedup.
- **`state/batches.jsonl`** — append-only manifest, last record per batch
  wins: `raw_written → raw_uploaded → processed | failed`. Enables
  `retry-failed` to reprocess batches whose transform failed after raw was
  safely stored.

Cadence: batches flush every `BATCH_SECONDS` (300 s) or `BATCH_MAX_EVENTS`
(50 000) — whichever first. The cursor is event-driven (per batch + per
reconnect), not on a timer. For demos, `BATCH_SECONDS=20` shows live
checkpointing. Full details: `docs/WORKFLOW.md` §4.

## 4. Milestones

| ID | Milestone | Scope | Status |
|---|---|---|---|
| M1 | Scaffold | Project setup, config, `.env.example`, topics.yaml | ✅ Done |
| M2 | Ingestion | Jetstream client, reconnect/backoff, cursor resume, dedup, batcher | ✅ Done |
| M3 | Storage | Local + GCS backends, immutable writes, batch manifest | ✅ Done |
| M4 | Transform | Parquet conversion, `run`/`process`/`retry-failed`, metrics | ✅ Done |
| M5 | BigQuery | Parquet load → `posts`/`engagement_events`, MERGE dedup, base views | ✅ Done (analytical views = Phase 4) |
| M6 | Analytics | Topic volume, engagement rates, activity patterns | ⬜ Planned |
| M7 | Dashboard | Streamlit on Cloud Run | ⬜ Planned |
| M8 | Hardening | Monitoring, data-quality checks | ⬜ Planned (cursor-replay fallback done 2026-12-14) |
| M9 | CI/CD | GitHub Actions, Dockerfile, Cloud Run job + scheduler | ⬜ Planned |

## 5. Completed work log

| Date | Milestone | Status | Details |
|---|---|---|---|
| 2026-12-11 | M2–M4 local runs | ✅ | 4×20 s batches, 23 365 events @ ~390 ev/s → 2 606 posts + 22 010 engagement events |
| 2026-12-13 | M3 GCS raw layer | ✅ | Bucket `gs://bluesky-analytics-srh` (europe-west3, UBLA, PAP enforced, 30-day raw lifecycle); SA `bluesky-pipeline@…` with `objectAdmin`. Live run: 2 raw + 4 parquet objects; read-back verified (18 287 events @ ~388–547 ev/s) |
| 2026-12-13 | Docs | ✅ | README + `project_architecture.md` updated (implemented vs proposal), NB02 notebook added, local-only worklog `docs/PHASES_1_3.local.md` (gitignored). Repo pushed to GitHub (private). |
| 2026-12-13 | Bug found | ⚠️→✅ | Stale-cursor HTTP 400: cursor older than Jetstream replay window rejected on every reconnect; worker retries but collects nothing. Manual cursor reset applied; **fixed in code 2026-12-14** (auto fallback to live tip). |
| 2026-12-13 | Phase 2 close-out | ✅ | Mention facets extracted into `posts.mentions`; 47/47 tests pass. `docs/HANDOVER.md` added for Phases 4→6; README documents team split. |
| 2026-12-14 | M5 BigQuery + fixes | ✅ | `src/warehouse.py` + `sql/` delivered: `setup` created dataset/tables/base views (europe-west3); load 1 → posts 2 008 / engagement 17 201; reload → affected_rows 0 (idempotent); post-run `--days 2` → 3 546 / 24 457. Stale-cursor fallback verified live (cursor_resets=1, ~1 s recovery). Processed objects now overwritable in GCS; dt=2026-12-13 batches reprocessed + re-uploaded (mentions drift resolved). 64 tests pass. |

## 6. Verification status

- ✅ `pytest -q` — 64 offline unit tests (GCS + BigQuery mocked)
- ✅ Live GCS run — raw + Parquet objects confirmed in bucket
- ✅ BigQuery load — staging + MERGE verified idempotent live (2026-12-14)
- ⬜ Analytical views — Phase 4
- ⬜ Deployed end-to-end cloud run — Phase 6

## 7. Known limitations & technical debt

- **At-least-once delivery** — inclusive `?cursor=N` resume can redeliver;
  dedup via `event_key` + `seq`. Exactly-once is *not* claimed.
- **Engagement join coverage ~1%** — most like/repost subjects predate the
  observation window.
- **Topic classification ~87% `other`** — simple keyword/hashtag rules.
- **Cursor staleness** — handled: HTTP 400 drops the cursor and resumes at
  the live tip (`cursor_resets` counted); events in the gap are lost.
- **Deletes** — like/repost deletes carry no subject URI; unlikes matchable
  only downstream.
- **Storage cost** — continuous ingestion (~300–550 events/s ≈ tens of
  millions of events/day) exceeds BigQuery's 10 GB free tier within days;
  collect in bounded windows (a few hours).
- **Concurrent loads** — fixed staging table name `_stg_<table>`; run one
  `src.warehouse load` at a time.
- **Analytical views, dashboard, Docker, CI** — next phases (M6–M9).

## 8. Next steps

1. **Phase 4 / M6:** Analytical SQL views on `v_posts_current` /
   `v_engagement_net` — topic volume, engagement rate, hourly/daily activity,
   topic growth (`LAG`), engagement by topic with coverage %.
2. **Phase 5 / M7:** Streamlit dashboard reading BigQuery.
3. **M8:** Monitoring, data-quality checks.
4. **Phase 6 / M9:** Dockerfile, Cloud Run job + scheduler, GitHub Actions CI.
| 2026-12-14 | M5 Warehouse base + cursor fix | ✅ | `src.warehouse setup|load|status`; idempotency proven (2nd load 0 rows); views live; stale cursor auto-resets (verified live, cursor_resets=1); processed objects now overwritable (mentions drift repaired). Tests 64/64. |
