# Bluesky Real-Time Social Media Analytics

Academic/portfolio project: an end-to-end cloud data pipeline that answers
**"How do trending topics and user engagement on Bluesky evolve over time?"**

The pipeline tails the Bluesky Jetstream v2 firehose (posts, likes, reposts),
writes immutable gzipped JSONL micro-batches to Google Cloud Storage, transforms
them into Parquet tables (`posts`, `engagement_events`), and uploads those to
GCS as well. Progress is tracked in a local batch manifest with cursor-based
resume. BigQuery loading, SQL analytics and a Streamlit dashboard are the next
phases (developed separately).

## Analytical objectives

1. **Topic volume** — posts per topic over time.
2. **Engagement** — likes, reposts and replies.
3. **Activity patterns** — posting peaks by hour and day.

## Team & project phases

| Member | Phases | Scope |
|---|---|---|
| **Ashok Rai** | 1–3 | Local ingestion, data processing, cloud infrastructure |
| **Mrudul** | 4–6 | BigQuery analytics, Streamlit dashboard, deployment |

| Phase | Scope | Status |
|---|---|---|
| 1 — Local ingestion | Jetstream client, batching, cursor resume, dedup | ✅ Done |
| 2 — Data processing | posts / engagement / topics / mentions → Parquet | ✅ Done |
| 3 — Cloud infrastructure | GCS bucket, IAM, BQ dataset, verified upload | ✅ Done |
| 4 — Analytics | Engagement metrics, trending topics, aggregates | ⬜ Next |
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
    PQ --> BQ[(BigQuery — next phase)]
    BQ --> ST[Streamlit dashboard — next phase]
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
| Cloud | google-cloud-storage (verified live), google-cloud-bigquery (installed, used next phase) |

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
│   ├── pipeline.py          # worker: run | process | retry-failed
│   └── ingestion/
│       ├── jetstream_client.py
│       └── batcher.py
├── data/
│   ├── raw/                 # raw/year=.../*.jsonl.gz (+ legacy NB01 bluesky_events.jsonl)
│   └── processed/           # processed/<table>/dt=YYYY-MM-DD/*.parquet
├── state/                   # cursor.json, batches.jsonl (gitignored)
├── tests/
│   ├── fixtures/sample_events.jsonl
│   └── test_*.py            # offline unit tests, mocked GCS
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
`STATE_DIR`, `GCS_BUCKET`, `GCP_PROJECT`, `BQ_DATASET`, `TOPICS_FILE`,
`LOG_LEVEL`.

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
| BigQuery dataset | `bluesky` (created; tables land in the analytics phase) |
| Auth | Application Default Credentials — no key files in the repo |

Object layout: `raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz`
and `processed/<table>/dt=YYYY-MM-DD/<batch_id>.parquet`.

Verified live (2026-12-13): 2 batches / 18 287 events uploaded end-to-end —
see `docs/PHASES_1_3.local.md` locally or the NB02 notebook for the run log.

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

### Tests

```bash
pytest -q
```

45 tests, all offline (GCS client mocked). No live connection required.

The worker logs one metrics line per batch (event count, rate,
per-collection breakdown, duplicates, last seq) — see
`docs/WORKFLOW.md` §3.1 for an example.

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
  with HTTP 400 on every reconnect; the worker retries politely but collects
  nothing until the cursor is reset (fallback to a timestamp cursor is a
  known TODO).
- BigQuery load/MERGE, SQL views, dashboard, and Docker deployment are the
  next phases — see `PROJECT_PLAN.md`, `docs/WORKFLOW.md` and
  `docs/project_architecture.md`.

## Roadmap

| Milestone | Scope | Status |
|---|---|---|
| M1–M4 | Config, reliable ingestion, storage, transform | Done |
| M5 | BigQuery load + MERGE + SQL views | Planned |
| M6 | Streamlit dashboard | Planned |
| M7–M9 | Pipeline hardening, Docker/deploy, CI | Planned |

See `PROJECT_PLAN.md` for the milestone plan and `docs/WORKFLOW.md` for the
operations runbook (setup, state/resume, demo script, troubleshooting).
