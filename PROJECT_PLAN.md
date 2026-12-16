# Project Plan — Bluesky Real-Time Analytics

End-to-end cloud data pipeline answering:
**"How do trending topics and user engagement on Bluesky evolve over time?"**

- **Status:** ✅ All phases complete — ingestion, processing, warehouse,
  analytics, dashboard, Docker/deployment
- **Last updated:** 2026-12-16
- **Docs:** `README.md` · `docs/project_architecture.md` ·
  `docs/WORKFLOW.md` (operations runbook) · `docs/TEAM_GCP_SETUP.md`
  (infrastructure reproduction)

## 1. Overview

| Layer | Technology | Status |
|---|---|---|
| Language | Python 3.12+/3.13 | Done |
| Streaming | `websockets` + `asyncio` — Jetstream v2 | Done |
| Raw storage | gzip JSONL → `gs://bluesky-analytics-srh/raw/` | Done (live-verified) |
| Transform | pandas / pyarrow → Parquet (`posts`, `engagement_events`) | Done |
| Processed storage | Parquet → `gs://bluesky-analytics-srh/processed/` | Done (live-verified) |
| State | `state/cursor.json` + `state/batches.jsonl` manifest | Done |
| Warehouse | BigQuery `bluesky` — tables + base views, staging + MERGE loader | Done (live-verified) |
| Analytics | TF-IDF keywords, spaCy NER entities, trend momentum, engagement scoring (`src/analytics/`) | Done |
| Dashboard | Bluesky Pulse — Streamlit + Plotly (`dashboard/app.py`) | Done |
| Deploy | Docker multi-stage image + Compose; VM / Cloud Run paths documented | Done |

## 2. Milestones

| ID | Milestone | Scope | Status |
|---|---|---|---|
| M1 | Scaffold | Project setup, config, `.env.example`, topics.yaml | ✅ Done |
| M2 | Ingestion | Jetstream client, reconnect/backoff, cursor resume, dedup, batcher | ✅ Done |
| M3 | Storage | Local + GCS backends, immutable writes, batch manifest | ✅ Done |
| M4 | Transform | Parquet conversion, `run`/`process`/`retry-failed`, metrics | ✅ Done |
| M5 | BigQuery | Parquet load → `posts`/`engagement_events`, MERGE dedup, base views | ✅ Done |
| M6 | Analytics | NLP + trend analytics layer (`src/analytics/pipeline.py`) | ✅ Done |
| M7 | Dashboard | Bluesky Pulse Streamlit dashboard on BigQuery | ✅ Done |
| M8 | Hardening | Cursor-replay fallback, byte caps, empty-data handling | ✅ Done |
| M9 | Deployment | Multi-stage Dockerfile, Compose, VM/Cloud Run documentation | ✅ Done |

Not implemented (consciously descoped): GitHub Actions CI, automated
cloud-scheduled ingestion — ingestion is run in bounded windows by design
(cost control), so a scheduler was unnecessary.

## 3. Completed work log

| Date | Milestone | Details |
|---|---|---|
| 2026-12-11 | M2–M4 local runs | 4×20 s batches, 23 365 events @ ~390 ev/s → 2 606 posts + 22 010 engagement events |
| 2026-12-13 | M3 GCS raw layer | Bucket provisioned (europe-west3, UBLA, PAP, 30-day raw lifecycle); live run verified with read-back (18 287 events) |
| 2026-12-13 | M4 close-out | Mention facets extracted into `posts.mentions`; schema drift in early objects repaired by reprocessing |
| 2026-12-14 | M5 BigQuery + fixes | `src.warehouse setup\|load\|status`; idempotency proven (2nd load 0 rows); views live; stale cursor auto-reset verified live (`cursor_resets=1`) |
| 2026-12-15 | M6–M7 analytics + dashboard | `src/analytics/` pipeline (TF-IDF, NER, trend momentum, engagement scoring) + Bluesky Pulse dashboard tabs (overview, topics, momentum, top posts, data quality) |
| 2026-12-16 | M8–M9 hardening + deploy | Multi-stage non-root Dockerfile with healthcheck, Compose dashboard + ingestion profile, ADC credential mounting, byte-cap configurability; README/docs finalized |

## 4. Verification status

- ✅ `pytest -q` — 85 offline unit tests pass (GCS + BigQuery mocked); 5
  analytics tests require a local `data_fresh/` sample
- ✅ Live GCS run — raw + Parquet objects confirmed in bucket
- ✅ BigQuery load — staging + MERGE verified idempotent live (2026-12-14)
- ✅ Dashboard — live BigQuery reads, byte-capped queries
- ✅ Containerized run — Docker Compose dashboard + ingestion services

## 5. Known limitations & technical debt

- **At-least-once delivery** — inclusive `?cursor=N` resume can redeliver;
  dedup via `event_key` + `seq` + MERGE. Exactly-once is *not* claimed.
- **Engagement join coverage ~1%** — most like/repost subjects predate the
  observation window.
- **Topic classification ~87% `other`** — simple keyword/hashtag rules;
  compensated analytically by TF-IDF/NER trend detection.
- **Cursor staleness** — HTTP 400 drops the cursor and resumes at the live
  tip; events in the gap are lost.
- **Deletes** — like/repost deletes carry no subject URI.
- **Storage cost** — continuous ingestion exceeds BigQuery's 10 GB free
  tier within days; collect in bounded windows.
- **Concurrent loads** — fixed staging table name `_stg_<table>`; run one
  `src.warehouse load` at a time.

## 6. Team split

| Member | Scope |
|---|---|
| **Ashok Rai** | Phases 1–3 — ingestion, processing, cloud infrastructure, warehouse load layer |
| **Mrudul** | Phases 4–6 — analytics, dashboard, Docker/deployment |
