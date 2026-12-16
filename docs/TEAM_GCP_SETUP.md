# Team GCP Setup & Runbook — Bluesky Real-Time Analytics

Step-by-step guide to reproduce the complete pipeline — ingestion, GCS data
lake, BigQuery warehouse, analytics and dashboard — on **your own GCP project
and bucket**.

- **Project question:** *How do trending topics and user engagement on
  Bluesky evolve over time?*
- **Stack:** Python 3.12+ · Jetstream v2 WebSocket · gzip JSONL + Parquet ·
  GCS · BigQuery (staging + MERGE) · spaCy/scikit-learn analytics ·
  Streamlit dashboard · Docker
- **Reference implementation:** `gs://bluesky-analytics-srh` in project
  `srh-cloud-data-arc`, verified live 2026-12-13/14.

> **Golden rules**
> 1. Never commit credentials or service-account key files. Use
>    Application Default Credentials (`gcloud auth application-default login`).
> 2. Never overwrite `raw/` objects — they are immutable. `processed/`
>    objects are derived data and may be overwritten by reprocessing.
> 3. Collect in **bounded windows** (minutes/hours, not days) — see §9.

---

## 0. Prerequisites

- Google account with a GCP project you own (or can create), billing enabled
- macOS/Linux terminal with Python 3.12+
- `gcloud` CLI — macOS: `brew install --cask google-cloud-sdk`
- Docker + Docker Compose (for the containerised run)

## 1. Set your variables

Use **your own** values, not the reference ones:

```bash
export PROJECT_ID="your-gcp-project-id"
export BUCKET="bluesky-analytics-yourname"     # must be GLOBALLY unique
export REGION="europe-west3"                   # Frankfurt
export SA_NAME="bluesky-pipeline"
export SA_EMAIL="$SA_NAME@$PROJECT_ID.iam.gserviceaccount.com"
```

## 2. Project + APIs

```bash
# only if you need a new project:
gcloud projects create $PROJECT_ID --name="Bluesky Analytics"
# then link billing in the console: https://console.cloud.google.com/billing

gcloud config set project $PROJECT_ID
gcloud services enable storage.googleapis.com bigquery.googleapis.com
```

**Checkpoint:** `gcloud services list --enabled` shows both APIs.

## 3. Bucket + lifecycle rule

```bash
gcloud storage buckets create gs://$BUCKET \
  --project=$PROJECT_ID --location=$REGION \
  --default-storage-class=STANDARD \
  --uniform-bucket-level-access --public-access-prevention

# auto-delete raw objects after 30 days (privacy + cost bound):
gcloud storage buckets update gs://$BUCKET \
  --lifecycle-file=config/gcs_lifecycle.json
```

**Checkpoint:** `gcloud storage buckets describe gs://$BUCKET` shows
`europe-west3`, UBLA, public-access-prevention enforced, lifecycle rule.

## 4. Service account + IAM (least privilege)

```bash
gcloud iam service-accounts create $SA_NAME \
  --display-name="Bluesky pipeline" --project=$PROJECT_ID

gcloud storage buckets add-iam-policy-binding gs://$BUCKET \
  --member="serviceAccount:$SA_EMAIL" --role="roles/storage.objectAdmin"
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.dataEditor"
```

For local development you do **not** need a key file — your own user ADC is
used.

## 5. Local authentication

```bash
gcloud auth login
gcloud auth application-default login
```

**Checkpoint:** `gcloud storage ls gs://$BUCKET` runs without errors.

## 6. Repo + Python environment

```bash
git clone <repo-url> && cd bluesky-realtime-analytics
python3 -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
python -m spacy download en_core_web_sm
cp .env.example .env
pytest -q
```

**Checkpoint:** 85 offline tests pass (GCS + BigQuery mocked). The 5 tests in
`tests/test_analytics.py` need a locally generated `data_fresh/` sample and
will error on a fresh clone — expected.

## 7. Configure `.env` for YOUR project

```bash
STORAGE_BACKEND=gcs
GCS_BUCKET=bluesky-analytics-yourname      # YOUR bucket
GCP_PROJECT=your-gcp-project-id            # YOUR project
BQ_DATASET=bluesky
BQ_LOCATION=europe-west3

# demo-friendly batching (use 300/50000 for long runs):
BATCH_SECONDS=20
BATCH_MAX_EVENTS=5000
```

`.env` is gitignored — never commit it.

## 8. Run the pipeline end-to-end

```bash
python -m src.pipeline run --duration 120
```

Per batch the worker: micro-batches events → writes immutable raw
`.jsonl.gz` → uploads to `gs://$BUCKET/raw/...` (`if_generation_match=0`) →
transforms to `posts` + `engagement_events` Parquet in `processed/` → saves
the resume cursor. Verify:

```bash
gcloud storage ls --recursive gs://$BUCKET/raw/ | tail -n 5
gcloud storage ls --recursive gs://$BUCKET/processed/ | tail -n 5
```

Expected layout: `raw/year=/month=/day=/hour=/<batch>.jsonl.gz` and
`processed/<table>/dt=YYYY-MM-DD/<batch>.parquet`.

## 9. BigQuery warehouse

```bash
python -m src.warehouse setup         # dataset + tables + views (idempotent)
python -m src.warehouse load --all    # or --days 2 / --date YYYY-MM-DD
python -m src.warehouse load --all    # run twice: 2nd run must affect 0 rows
python -m src.warehouse status        # row counts, event_time ranges
```

**Checkpoint:** the second `load --all` reports `affected_rows: 0` for both
tables — idempotency proven. Never run two loads concurrently (fixed staging
table name `_stg_<table>`).

## 10. Dashboard

```bash
streamlit run dashboard/app.py    # → http://localhost:8501
# or containerised:
docker compose up --build         # set GCP_ADC_PATH in .env first
```

The dashboard queries BigQuery directly (byte-capped by
`BQ_DASHBOARD_MAX_BYTES`). Pick a retrieval window that covers your
ingestion period in the sidebar.

For deployment to a **Compute Engine VM** or **Cloud Run**, follow the
README § Setup & reproduction C/D — the same container image serves both.

## 11. Cost control (read before long runs)

- Continuous ingestion is ~300–550 events/s ≈ tens of millions of
  events/day — BigQuery's 10 GB free storage tier fills within days.
- Collect in bounded windows: use `--duration` or `Ctrl-C`.
- Warehouse queries are byte-capped by `BQ_MAX_BYTES_BILLED` (500 MB
  default), dashboard queries by `BQ_DASHBOARD_MAX_BYTES` (1 GiB default).
- `raw/` objects auto-delete after 30 days (§3).
- Sanity-check spend: console → Billing → Reports.

## 12. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Bucket create fails "already exists" | names are global | pick a different `$BUCKET` |
| `STORAGE_BACKEND=gcs requires GCS_BUCKET` | `.env` incomplete | set `GCS_BUCKET` + `GCP_PROJECT` |
| `PermissionDenied` on upload | wrong identity/role | re-run `gcloud auth application-default login`; check §4 bindings |
| HTTP 400 on connect, then recovery | stale cursor outside Jetstream replay window | handled automatically — worker resumes at live tip; events in the gap are lost |
| `PreconditionFailed` on raw upload | object already exists | expected — immutable writes; identical re-upload is a no-op |
| Second `warehouse load` inserts rows | should not happen | stop and investigate — idempotency is a hard requirement |
| Dashboard shows no data | retrieval window doesn't cover ingestion period | increase "Minimum retrieval window" in the sidebar |

## 13. Teardown (only when the project is finished)

⚠️ Destructive — confirm you mean it:

```bash
gcloud storage rm --recursive gs://$BUCKET
bq rm -r -f -d $PROJECT_ID:bluesky
```

## Appendix — key design decisions (be able to defend these)

- **Batch ELT, not streaming** — analytics don't need per-event latency.
- **No Pub/Sub/Kafka** — single consumer + batch manifest already gives
  buffering, ordering and retry; a bus adds cost and dedup complexity for
  no benefit.
- **Raw immutable / processed overwritable** — raw is the source of truth;
  derived data can be repaired in place by reprocessing.
- **At-least-once, never exactly-once** — dedup at three layers: cursor
  `seq` skip, `event_key` in transform, MERGE in BigQuery.
- **Local-first** — `STORAGE_BACKEND=local` reproduces everything except
  the warehouse load without any cloud credentials.
