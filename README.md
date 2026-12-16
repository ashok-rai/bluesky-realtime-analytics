# Bluesky Real-Time Social Media Analytics

An end-to-end cloud data pipeline that answers
**"How do trending topics and user engagement on Bluesky evolve over time?"**

The pipeline tails the Bluesky Jetstream v2 firehose (posts, likes, reposts),
writes immutable gzipped JSONL micro-batches to Google Cloud Storage, transforms
them into Parquet tables, and loads them into BigQuery with an idempotent
staging + MERGE pattern. An NLP analytics layer (hashtags, keywords, named
entities, trend momentum) runs on top and is visualized in **Bluesky Pulse**, a
live Streamlit dashboard deployable locally, on a GCP VM, or on Cloud Run.

## Architecture

```mermaid
flowchart LR
    JS[Bluesky Jetstream v2<br/>WebSocket firehose<br/>posts · likes · reposts]
      --> ING[Ingestion worker<br/>src/pipeline.py]
    ING --> BAT[Micro-batches<br/>every 300 s or 50k events]
    BAT --> RAW[raw JSONL.gz<br/>gs://bucket/raw/]
    RAW --> PROC[transform_events<br/>pandas / pyarrow]
    PROC --> PQ[processed Parquet<br/>gs://bucket/processed/]
    PQ --> STG[staging _stg_&lt;table&gt;<br/>WRITE_TRUNCATE]
    STG --> BQ[(BigQuery MERGE<br/>posts + engagement_events)]
    BQ --> V[base views<br/>v_posts_current · v_engagement_net]
    BQ --> AN[NLP & trend analytics<br/>src/analytics/]
    V --> AN
    AN --> ST[Bluesky Pulse<br/>Streamlit dashboard]
```

### Why Batch ELT on a GCS + BigQuery "lakehouse"

| Criterion | Rationale |
|---|---|
| **Cost** | Analytics do not need per-event latency. Micro-batching into partitioned, clustered BigQuery tables keeps queries cheap; every query is byte-capped (`BQ_MAX_BYTES_BILLED`) and the raw zone is auto-deleted after 30 days. |
| **Scalability** | GCS and BigQuery scale serverlessly; the stateless loader can scan any time range, and new machines/containers need only credentials to join. |
| **Performance** | Partition pruning on `event_time` plus clustering on `post_uri` / engagement keys keeps MERGEs and dashboard scans small. |
| **No Kafka/Pub/Sub** | A single consumer plus the append-only batch manifest already provides buffering, ordering (`seq`) and retry. A message bus would add cost and dedup complexity without analytical benefit. |
| **Reliability** | At-least-once delivery is handled idempotently at three layers: cursor `seq` skipping, `event_key` dedup, and MERGE upserts. |

## Tech stack

| Layer | Technology |
|---|---|
| Language | Python 3.12+ (developed on 3.13; Docker uses 3.12-slim) |
| Streaming | `websockets` + `asyncio` (Jetstream v2 firehose) |
| Processing | pandas, pyarrow — gzip JSONL (raw) → Parquet (processed) |
| Cloud | Google Cloud Storage · BigQuery (staging + MERGE, ADC auth) |
| Analytics / NLP | scikit-learn (TF-IDF), spaCy (`en_core_web_sm`), matplotlib |
| Dashboard | Streamlit + Plotly |
| Packaging | Docker multi-stage build (non-root runtime) + Docker Compose |
| Testing | pytest — 90 tests (85 fully offline; GCS + BigQuery mocked) |

## Repository structure

```
bluesky-realtime-analytics/
├── config/
│   ├── topics.yaml           # hashtag/keyword → topic rules
│   └── gcs_lifecycle.json    # 30-day auto-delete rule for raw/
├── src/
│   ├── config.py             # Settings dataclass, env loading, validation
│   ├── logging_setup.py      # UTC logging, idempotent
│   ├── state.py              # cursor.json + batches.jsonl manifest
│   ├── storage.py            # local/GCS object storage (immutable raw writes)
│   ├── processing.py         # envelopes → posts/engagement Parquet
│   ├── pipeline.py           # worker: run | process | retry-failed
│   ├── warehouse.py          # BigQuery: setup | load | status
│   ├── ingestion/
│   │   ├── jetstream_client.py
│   │   └── batcher.py
│   └── analytics/
│       ├── pipeline.py       # run_analytics() — end-to-end NLP + trends
│       ├── bigquery_loader.py  / bigquery_setup.py / bigquery_upload.py / bigquery_writer.py
│       ├── data_loader.py · activity.py · engagement.py
│       ├── topics.py · entities.py · trends.py
├── sql/
│   ├── schemas.sql           # table DDL (partitioned + clustered)
│   ├── merge_posts.sql       # latest-seq-wins upsert
│   ├── merge_engagement.sql  # insert-if-new on event_key
│   └── views.sql             # v_posts_current, v_engagement_net
├── dashboard/
│   └── app.py                # Bluesky Pulse Streamlit dashboard
├── tests/                    # unit tests (GCS + BigQuery mocked)
├── docs/
│   ├── TEAM_GCP_SETUP.md     # reproduce the GCP infra step by step
│   ├── WORKFLOW.md           # operations runbook: demo, resume, troubleshooting
│   ├── project_architecture.md
│   └── HANDOVER.md
├── Dockerfile                # multi-stage, non-root, health-checked
├── compose.yaml              # dashboard service + ingestion profile
├── .env.example              # all configuration knobs
├── requirements.txt          # runtime, pinned
├── requirements-dev.txt      # + pytest, jupyterlab, ipykernel
└── main.py                   # one-shot collector (legacy convenience entrypoint)
```

## Prerequisites

- Python 3.12+ · Docker + Docker Compose · `gcloud` CLI (cloud setups only)
- No credentials are needed for local ingestion — the Jetstream firehose is
  public. Cloud access uses **Application Default Credentials**:

```bash
gcloud auth application-default login
```

Never commit service-account key files; containers mount the ADC file read-only.

## Configuration

Copy `.env.example` to `.env` and adjust:

```bash
cp .env.example .env
```

| Variable | Default | Purpose |
|---|---|---|
| `JETSTREAM_HOST` | `jetstream.us-east.bsky.network` | firehose endpoint |
| `JETSTREAM_COLLECTIONS` | post, like, repost | subscribed collections |
| `BATCH_SECONDS` / `BATCH_MAX_EVENTS` | `300` / `50000` | micro-batch flush bounds |
| `STORAGE_BACKEND` | `local` | `local` or `gcs` |
| `GCS_BUCKET` / `GCP_PROJECT` | — | required when backend is `gcs` |
| `BQ_DATASET` / `BQ_LOCATION` | `bluesky` / `europe-west3` | warehouse dataset + location |
| `BQ_MAX_BYTES_BILLED` | `500000000` | per-query cost cap for warehouse loads |
| `BQ_DASHBOARD_MAX_BYTES` | `1073741824` | per-query scan cap for dashboard reads |
| `GCP_ADC_PATH` | `~/.config/gcloud/application_default_credentials.json` | ADC file mounted into Docker containers |
| `TOPICS_FILE` | `config/topics.yaml` | topic classification rules |
| `LOG_LEVEL` | `INFO` | logging verbosity |

## Setup & reproduction

### A. Local (Python venv)

```bash
git clone <repo-url> && cd bluesky-realtime-analytics
python3 -m venv venv
source venv/bin/activate               # Windows: venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
python -m spacy download en_core_web_sm
cp .env.example .env

pytest -q                              # offline tests (5 analytics tests need local data)
python -m src.pipeline run --duration 60   # bounded ingestion sample
streamlit run dashboard/app.py         # needs BigQuery access for data
```

With `STORAGE_BACKEND=local` the entire pipeline reproduces with zero cloud
credentials. For the cloud path, set `STORAGE_BACKEND=gcs`, `GCS_BUCKET` and
`GCP_PROJECT` in `.env` after `gcloud auth application-default login`.

### B. Local Docker & Docker Compose

```bash
cp .env.example .env
# edit .env: set STORAGE_BACKEND=gcs, GCS_BUCKET, GCP_PROJECT,
# and GCP_ADC_PATH to your ADC JSON (see .env.example comments)

docker compose up --build                          # dashboard only → http://127.0.0.1:8501
docker compose --profile ingestion up --build      # dashboard + ingestion worker
```

The multi-stage image runs as a non-root user, exposes port 8501, and health-checks
the Streamlit endpoint. The ADC file is mounted read-only — no keys are baked in.

### C. GCP VM (Compute Engine + Docker Compose)

```bash
# create a VM attached to the pipeline service account
gcloud compute instances create bluesky-vm \
  --zone=europe-west3-a --machine-type=e2-small \
  --service-account=bluesky-pipeline@YOUR_PROJECT.iam.gserviceaccount.com \
  --scopes=cloud-platform --image-family=debian-12 --image-project=debian-cloud

# on the VM: install Docker, clone the repo, configure .env, then:
docker compose --profile ingestion up -d --build

# access the dashboard securely via SSH tunnel (no firewall opening needed):
gcloud compute ssh bluesky-vm --zone=europe-west3-a -- -L 8501:localhost:8501
# → open http://localhost:8501
```

When the VM runs with a service account, containers authenticate through the
metadata server — remove the `GOOGLE_APPLICATION_CREDENTIALS`/volume ADC mount
or keep ADC mounted for a user-credential flow.

### D. GCP Cloud Run (serverless dashboard)

```bash
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com

gcloud run deploy bluesky-dashboard \
  --source . --region=europe-west3 --port=8501 \
  --service-account=bluesky-pipeline@YOUR_PROJECT.iam.gserviceaccount.com \
  --set-env-vars GCP_PROJECT=YOUR_PROJECT,BQ_DATASET=bluesky,BQ_LOCATION=europe-west3,BQ_DASHBOARD_MAX_BYTES=1073741824 \
  --allow-unauthenticated   # or use IAM authentication for a private demo
```

The service account needs `roles/bigquery.jobUser` and `roles/bigquery.dataViewer`
(on the dataset) for the dashboard, plus `roles/storage.objectAdmin` on the bucket
for ingestion. Keep the byte-cap env vars set — they are the cost guardrail.

## Pipeline & warehouse CLI

```bash
# ingestion worker
python -m src.pipeline run [--duration 300]      # streams until stopped; SIGINT flushes
python -m src.pipeline process --raw-file data/raw/.../BATCH.jsonl.gz
python -m src.pipeline retry-failed              # reprocess failed batches

# BigQuery warehouse (stateless — reads Parquet straight from GCS)
python -m src.warehouse setup                    # dataset + tables + views (idempotent)
python -m src.warehouse load --days 2            # or --all / --date YYYY-MM-DD / --table posts
python -m src.warehouse status                   # row counts + time ranges
```

`load` stages into `_stg_<table>` (WRITE_TRUNCATE), MERGEs idempotently
(posts: latest `seq` wins; engagement: insert-if-new on `event_key`), and drops
staging — safe to re-run. Don't run two loads concurrently.

### Reference deployment (provisioned)

| Resource | Value |
|---|---|
| GCP project | `srh-cloud-data-arc` |
| Region | `europe-west3` (Frankfurt) |
| Bucket | `gs://bluesky-analytics-srh` — uniform bucket-level access, public access prevention, STANDARD |
| Lifecycle | `raw/` objects auto-deleted after 30 days |
| Service account | `bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com` (least privilege) |
| BigQuery | dataset `bluesky` — tables `posts`, `engagement_events`; views `v_posts_current`, `v_engagement_net` |

To reproduce this infrastructure on your own project, follow
[`docs/TEAM_GCP_SETUP.md`](docs/TEAM_GCP_SETUP.md).

## Testing

```bash
pytest -q
```

85 unit tests pass fully offline — GCS and BigQuery are mocked, no credentials
or network access required. The 5 tests in `tests/test_analytics.py`
additionally expect a locally generated `data_fresh/` sample directory
(produced by a live ingestion run), so they are skipped/error on a fresh clone.

## Cost controls & known limitations

- **Bounded collection windows** — the firehose delivers ~300–550 events/s
  (tens of millions/day); continuous ingestion would exceed BigQuery's free
  storage tier within days. Collect in bounded windows (minutes/hours).
- **Byte caps** — every BigQuery query (warehouse and dashboard) is capped by
  `BQ_MAX_BYTES_BILLED` / `BQ_DASHBOARD_MAX_BYTES`; tables are partitioned by
  `event_time` and clustered, and MERGEs prune partitions.
- **At-least-once delivery** — the inclusive `?cursor=N` resume can redeliver
  events; duplicates are skipped by `seq` and `event_key` at every layer.
- **Stale cursor** — a cursor older than Jetstream's replay window is rejected
  (HTTP 400); the worker resets to the live tip (WARNING logged) and events in
  the gap are not collected.
- **Engagement coverage** — most like/repost subjects are posts created before
  observation began (~1% in-window match), so engagement-by-topic covers only
  matched subjects.
- **Topic rules** — deterministic keyword/hashtag matching; most posts fall into
  `other` (~87% observed).

## Team & contributions

| Member | Contribution |
|---|---|
| **Ashok Rai** | Phases 1–3 — ingestion, processing, cloud infrastructure, warehouse load layer (`src/warehouse.py`, `sql/`) and base views |
| **Mrudul** | Phases 4–6 — NLP analytics (`src/analytics/`), Bluesky Pulse dashboard, Docker & deployment |

| Phase | Scope | Status |
|---|---|---|
| 1 — Local ingestion | Jetstream client, batching, cursor resume, dedup | ✅ Done |
| 2 — Data processing | posts / engagement / topics / mentions → Parquet | ✅ Done |
| 3 — Cloud infrastructure | GCS bucket, IAM, BigQuery tables + base views, verified load | ✅ Done |
| 4 — Analytics | TF-IDF keywords, NER entities, trend momentum, engagement scoring | ✅ Done |
| 5 — Dashboard | Bluesky Pulse Streamlit visualizations | ✅ Done |
| 6 — Deployment | Docker multi-stage image, Compose, VM / Cloud Run deploy | ✅ Done |

## Additional documentation

- [`docs/TEAM_GCP_SETUP.md`](docs/TEAM_GCP_SETUP.md) — reproduce the GCP infrastructure step by step
- [`docs/WORKFLOW.md`](docs/WORKFLOW.md) — operations runbook: state/resume, demo script, troubleshooting
- [`docs/project_architecture.md`](docs/project_architecture.md) — design decisions and verified run results
- [`docs/HANDOVER.md`](docs/HANDOVER.md) — phase handover notes
