# Project Plan — Bluesky Real-Time Analytics

End-to-end cloud data pipeline answering:
**"How do trending topics and user engagement on Bluesky evolve over time?"**

- **Status:** Phases 1–3 complete — ingestion, storage and transform are
  implemented and verified live on GCS
- **Last updated:** 2026-12-13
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
| Warehouse | BigQuery dataset `bluesky` (created) | Next phase |
| Analytics | SQL views + BigQuery | Planned |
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
    PQ --> BQ[(BigQuery — next phase)]
    BQ --> ST[Streamlit dashboard — next phase]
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
| M5 | BigQuery | Parquet load → `posts`/`engagement_events`, MERGE dedup, views | ⬜ Planned |
| M6 | Analytics | Topic volume, engagement rates, activity patterns | ⬜ Planned |
| M7 | Dashboard | Streamlit on Cloud Run | ⬜ Planned |
| M8 | Hardening | Monitoring, data-quality checks, cursor-replay fallback | ⬜ Planned |
| M9 | CI/CD | GitHub Actions, Dockerfile, Cloud Run job + scheduler | ⬜ Planned |

## 5. Completed work log

| Date | Milestone | Status | Details |
|---|---|---|---|
| 2026-12-11 | M2–M4 local runs | ✅ | 4×20 s batches, 23 365 events @ ~390 ev/s → 2 606 posts + 22 010 engagement events |
| 2026-12-13 | M3 GCS raw layer | ✅ | Bucket `gs://bluesky-analytics-srh` (europe-west3, UBLA, PAP enforced, 30-day raw lifecycle); SA `bluesky-pipeline@…` with `objectAdmin`. Live run: 2 raw + 4 parquet objects; read-back verified (18 287 events @ ~388–547 ev/s) |
| 2026-12-13 | Docs | ✅ | README + `project_architecture.md` updated (implemented vs proposal), NB02 notebook added, local-only worklog `docs/PHASES_1_3.local.md` (gitignored). Repo pushed to GitHub (private). |
| 2026-12-13 | Bug found | ⚠️ | Stale-cursor HTTP 400: cursor older than Jetstream replay window rejected on every reconnect; worker retries but collects nothing. Manual cursor reset applied; timestamp-cursor fallback is a TODO (M8). |
| 2026-12-13 | Phase 2 close-out | ✅ | Mention facets extracted into `posts.mentions`; 47/47 tests pass. `docs/HANDOVER.md` added for Phases 4→6; README documents team split. |

## 6. Verification status

- ✅ `pytest -q` — 45 offline unit tests (GCS client mocked)
- ✅ Live GCS run — raw + Parquet objects confirmed in bucket
- ⬜ BigQuery load — not started
- ⬜ End-to-end cloud run — not started

## 7. Known limitations & technical debt

- **At-least-once delivery** — inclusive `?cursor=N` resume can redeliver;
  dedup via `event_key` + `seq`. Exactly-once is *not* claimed.
- **Engagement join coverage ~1%** — most like/repost subjects predate the
  observation window.
- **Topic classification ~87% `other`** — simple keyword/hashtag rules.
- **Cursor staleness** — old cursors get HTTP 400; needs timestamp-cursor
  fallback (M8).
- **Deletes** — like/repost deletes carry no subject URI; unlikes matchable
  only downstream.
- **BigQuery load/MERGE, views, dashboard, Docker, CI** — next phases
  (M5–M9).

## 8. Next steps

1. **M5:** BigQuery load job — Parquet → `bluesky.posts` /
   `bluesky.engagement_events`, idempotent MERGE, staging tables for deletes.
2. **M6:** SQL views — topic volume, engagement rate, hourly/daily activity.
3. **M7:** Streamlit dashboard reading BigQuery.
4. **M8:** Cursor fallback, monitoring, data-quality checks.
5. **M9:** Dockerfile, Cloud Run job + scheduler, GitHub Actions CI.
