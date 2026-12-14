# Bluesky Real-Time Social Media Analytics

Academic/portfolio project: an end-to-end cloud data pipeline that answers
**"How do trending topics and user engagement on Bluesky evolve over time?"**

The pipeline tails the Bluesky Jetstream v2 firehose (posts, likes, reposts),
writes immutable gzipped JSONL micro-batches to Google Cloud Storage, transforms
them into Parquet tables (`posts`, `engagement_events`), and uploads those to
GCS as well. A stateless loader (`src/warehouse.py`) stages the Parquet into
BigQuery and applies an idempotent MERGE — verified live. Analytical views and
a Streamlit dashboard are the next phases (developed separately).

## Analytical objectives

1. **Topic volume** — posts per topic over time.
2. **Engagement** — likes, reposts and replies.
3. **Activity patterns** — posting peaks by hour and day.

## Team & project phases

| Member | Phases | Scope |
|---|---|---|
| **Ashok Rai** | 1–3 | Local ingestion, data processing, cloud infrastructure — plus the warehouse load layer (`src/warehouse.py`, `sql/`) and base views, delivered ahead of Phase 4 |
| **Mrudul** | 4–6 | Analytical views/queries on top of the base views, Streamlit dashboard, deployment |

| Phase | Scope | Status |
|---|---|---|
| 1 — Local ingestion | Jetstream client, batching, cursor resume, dedup | ✅ Done |
| 2 — Data processing | posts / engagement / topics / mentions → Parquet | ✅ Done |
| 3 — Cloud infrastructure | GCS bucket, IAM, BigQuery tables + base views, verified load | ✅ Done |
| 4 — Analytics | SQL views: topic trends, engagement, activity patterns | ⬜ Next |
| 5 — Dashboard | Streamlit visualizations, periodic refresh | ⬜ Planned |
| 6 — Deployment | Docker, GCP deployment, monitoring | ⬜ Planned |

Phases 1–3 are handed over in [`docs/HANDOVER.md`](docs/HANDOVER.md).

## Architecture

```mermaid
flowchart LR
    JS[Bluesky Jetstream<br/>WebSocket firehose] --> ING[stream_events<br/>async generator]
    ING --> BAT[run_batches<br/>time/size micro-batches]
    BAT --> RAW[raw JSONL.gz<br/>gs://bucket/raw/]
    RAW --> PROC[transform_events<br/>pandas / pyarrow]
    PROC --> PQ[processed Parquet<br/>gs://bucket/processed/]
    PQ --> STG[staging _stg_&lt;table&gt;<br/>WRITE_TRUNCATE load]
    STG --> BQ[(BigQuery MERGE<br/>posts + engagement_events)]
    BQ --> V[base views<br/>v_posts_current · v_engagement_net]
    V --> AN[analytical views — Phase 4]
    AN --> ST[Streamlit dashboard — Phase 5]
```

A `state/` directory (gitignored) holds `cursor.json` (last processed
`payload.seq`, used for resume via `?cursor=N`) and `batches.jsonl`, an
append-only batch manifest (`raw_written` → `raw_uploaded` → `processed` /
`failed`).

## Technology stack

| Layer | Technology |
|---|---|
| Language | Python 3.13 |
| Streaming | `websockets` + `asyncio` (Jetstream v2, subprotocol `xrpc.v1.json`) |
| Storage format | gzip JSONL (raw), Parquet (processed) |
| Dataframes | pandas, pyarrow |
| Notebooks | JupyterLab (`ipykernel`) |
| Testing | pytest |
| Config | python-dotenv, PyYAML topic rules |
| Cloud | google-cloud-storage + google-cloud-bigquery (both verified live) |

## Project structure

```
bluesky-realtime-analytics/
├── config/
│   └── topics.yaml          # hashtag/keyword -> topic rules
├── src/
│   ├── config.py            # Settings dataclass, env loading, validation
│   ├── logging_setup.py     # UTC logging, idempotent
│   ├── state.py             # cursor.json + batches.jsonl manifest
│   ├── storage.py           # local/GCS object storage (immutable writes)
│   ├── processing.py        # envelopes -> posts/engagement Parquet
│   ├── warehouse.py         # GCS Parquet -> BigQuery staging + MERGE
│   ├── pipeline.py          # worker: run | process | retry-failed
│   ├── warehouse.py         # BigQuery: setup | load | status
│   └── ingestion/
│       ├── jetstream_client.py
│       └── batcher.py
├── sql/
│   ├── schemas.sql          # table DDL (partitioned + clustered)
│   ├── merge_posts.sql      # latest-seq-wins upsert
│   ├── merge_engagement.sql # insert-if-new on event_key
│   └── views.sql            # v_posts_current, v_engagement_net
├── data/
│   ├── raw/                 # raw/year=.../*.jsonl.gz (+ legacy NB01 bluesky_events.jsonl)
│   └── processed/           # processed/<table>/dt=YYYY-MM-DD/*.parquet
├── state/                   # cursor.json, batches.jsonl (gitignored)
├── sql/                     # schemas.sql, merge_*.sql, views.sql
├── tests/
│   ├── fixtures/sample_events.jsonl
│   └── test_*.py            # offline unit tests, mocked GCS + BigQuery
│       # incl. test_warehouse.py
├── notebooks/
│   ├── NB01_environment_setup.ipynb
│   └── NB02_pipeline_walkthrough.ipynb
├── docs/
│   ├── project_architecture.md
│   ├── WORKFLOW.md            # operations runbook: setup, state/resume, demo, troubleshooting
│   └── HANDOVER.md            # Phases 1-3 -> Phases 4-6 handover
├── .env.example
├── requirements.txt         # runtime, pinned
├── requirements-dev.txt     # + pytest, jupyterlab, ipykernel
├── README.md
└── main.py                  # one-shot collector (kept working)
```

## Installation

```bash
cd bluesky-realtime-analytics
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt   # or requirements.txt for runtime only
python -m ipykernel install --user --name bluesky-analytics \
    --display-name "Python (Bluesky Analytics)"
```

All commands run from the project root. Copy `.env.example` to `.env` to
override defaults — no credentials are needed for the local backend.

## Configuration

Environment variables (see `.env.example`): `JETSTREAM_HOST`,
`JETSTREAM_COLLECTIONS` (comma-separated), `BATCH_SECONDS`,
`BATCH_MAX_EVENTS`, `STORAGE_BACKEND` (`local`|`gcs`), `DATA_DIR`,
`STATE_DIR`, `GCS_BUCKET`, `GCP_PROJECT`, `BQ_DATASET`, `BQ_LOCATION`
(default `europe-west3`), `BQ_MAX_BYTES_BILLED` (per-query cost cap,
default 2 GB), `TOPICS_FILE`, `LOG_LEVEL`.

For `STORAGE_BACKEND=gcs`, authenticate with Application Default
Credentials (`gcloud auth application-default login`) and set
`GCS_BUCKET`. See "Cloud resources" below for the provisioned setup.

## Cloud resources (provisioned)

| Resource | Value |
|---|---|
| GCP project | `srh-cloud-data-arc` |
| Region | `europe-west3` (Frankfurt) |
| Bucket | `gs://bluesky-analytics-srh` |
| Bucket settings | uniform bucket-level access, public access prevention enforced, STANDARD class |
| Lifecycle | objects under `raw/` auto-deleted after 30 days |
| Service account | `bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com` (`roles/storage.objectAdmin` on the bucket only) |
| BigQuery dataset | `bluesky` (europe-west3) — tables `posts`, `engagement_events`; views `v_posts_current`, `v_engagement_net` |
| Auth | Application Default Credentials — no key files in the repo |

Object layout: `raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz`
and `processed/<table>/dt=YYYY-MM-DD/<batch_id>.parquet`.

Verified live: GCS end-to-end 2026-12-13 (2 batches / 18 287 events);
BigQuery setup + idempotent MERGE load 2026-12-14 — see
`docs/WORKFLOW.md` §9 for the numbers.

## Usage

### Pipeline worker

```bash
python -m src.pipeline run                  # until SIGINT/SIGTERM
python -m src.pipeline run --duration 300   # bounded run
python -m src.pipeline process --raw-file data/raw/.../BATCH.jsonl.gz
python -m src.pipeline retry-failed         # reprocess failed batches
```

`run` streams events, flushes a batch every `BATCH_SECONDS` or
`BATCH_MAX_EVENTS`, writes `raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz`,
transforms it to `processed/posts` and `processed/engagement_events`
Parquet partitioned by `dt=YYYY-MM-DD`, saves the resume cursor, and logs
one metrics line per batch. SIGINT/SIGTERM flushes the current batch.
Restarts resume from `state/cursor.json` (inclusive cursor — duplicates
are skipped).

`main.py` remains as a one-shot collector for NB01 compatibility
(`python main.py --duration 60 --max-events 100`).

### Warehouse loader

```bash
python -m src.warehouse setup                      # dataset + tables + views (idempotent)
python -m src.warehouse load --days 2              # or --date YYYY-MM-DD ... | --all
python -m src.warehouse load --table posts         # single table
python -m src.warehouse status                     # row counts, time ranges
```

`load` is stateless — it reads processed Parquet straight from GCS (no
local `state/` needed), stages it into `_stg_<table>` (WRITE_TRUNCATE),
then MERGEs idempotently (posts: latest `seq` wins; engagement:
insert-if-new on `event_key`), and drops staging. Every query is capped
by `BQ_MAX_BYTES_BILLED`. Don't run two loads concurrently — the staging
table name is fixed.

### Tests

```bash
pytest -q
```

64 tests, all offline (GCS + BigQuery mocked). No live connection required.

The worker logs one metrics line per batch (event count, rate,
per-collection breakdown, duplicates, last seq) — see
`docs/WORKFLOW.md` §3.1 for an example.

## Warehouse (BigQuery)

```bash
python -m src.warehouse setup   # create dataset + tables + views (idempotent)
python -m src.warehouse load --days 2   # or --all / --date YYYY-MM-DD
python -m src.warehouse status  # row counts, event_time range, last ingest
```

`load` reads processed Parquet directly from GCS (no local state needed),
stages it (WRITE_TRUNCATE, list inference), MERGEs it idempotently (posts:
latest seq wins, deletes only flag; engagement: insert-if-new on event_key
with partition pruning), and drops staging. Safe to re-run; every query is
capped by `BQ_MAX_BYTES_BILLED` (default 2 GB). The same commands run from
any machine with GCP credentials — laptop, Docker or a Cloud Run job.

Verified (2026-12-14): loading the same files twice inserted 0 rows;
incremental loads only add new rows. See `docs/WORKFLOW.md` for the full
team handoff runbook.

## Known limitations

- **At-least-once delivery**: the inclusive `?cursor=N` resume can redeliver
  events; consumers dedup by `at://` URI + operation + rev (`event_key`) and
  by `seq`. Handled in `stream_events` and `transform_events`.
- Engagement joins: most like/repost subjects point at posts created before
  observation began (~1% match observed), so engagement-by-topic covers only
  matched subjects.
- Topic rules are simple keyword/hashtag matching — most posts fall into
  `other` (~87% observed).
- Cursor may advance past a batch whose *processing* failed (raw file is
  already durable); `retry-failed` reprocesses it from the raw file.
- Deletes of likes/reposts carry no record, so unlikes can only be matched
  to previously seen creates downstream.
- A resume cursor older than Jetstream's bounded replay window is rejected
  with HTTP 400; the worker drops it and reconnects at the live tip
  (WARNING logged, `cursor_resets` counted) — events in the gap are not
  collected.
- Cost: continuous ingestion (~300–550 events/s ≈ tens of millions of
  events/day) would exceed BigQuery's 10 GB free storage tier within
  days — collect in bounded windows (a few hours). Queries are byte-capped
  and the engagement MERGE is partition-pruned.
- Analytical views, dashboard, and Docker deployment are the next
  phases — see `PROJECT_PLAN.md`, `docs/WORKFLOW.md` and
  `docs/project_architecture.md`.

## Roadmap

| Milestone | Scope | Status |
|---|---|---|
| M1–M5 | Config, ingestion, storage, transform, BigQuery load + base views | Done |
| M6 | Analytical SQL views (Phase 4) | Planned |
| M7–M9 | Dashboard, Docker/deploy, CI | Planned |

See `PROJECT_PLAN.md` for the milestone plan and `docs/WORKFLOW.md` for the
operations runbook (setup, state/resume, demo script, troubleshooting).
