# Team GCP Setup & Runbook — Bluesky Real-Time Analytics

Step-by-step guide to reproduce the full pipeline (Phases 1–3 + BigQuery
warehouse layer) on **your own GCP project and bucket**, plus the tracking
checklist used to sign off each stage.

- **Project question:** *How do trending topics and user engagement on
  Bluesky evolve over time?*
- **Stack:** Python 3.13 · Jetstream v2 WebSocket · gzip JSONL + Parquet ·
  GCS · BigQuery (staging + MERGE)
- **Reference implementation:** `gs://bluesky-analytics-srh` in project
  `srh-cloud-data-arc` (Ashok), verified live 2026-12-13/14.

> **Golden rules**
> 1. Never commit credentials or service-account key files. Use
>    Application Default Credentials (`gcloud auth application-default login`).
> 2. Never overwrite `raw/` objects — they are immutable. `processed/`
>    objects are derived data and may be overwritten by reprocessing.
> 3. Collect in **bounded windows** (minutes/hours, not days) — see cost
>    warning in §10.

---

## 0. Prerequisites

- [ ] Google account with a GCP project you own (or can create)
- [ ] Billing enabled on the project (BigQuery requires it; free tier applies)
- [ ] macOS/Linux terminal with Python 3.13+
- [ ] `gcloud` CLI installed — macOS: `brew install --cask google-cloud-sdk`
- [ ] Repo access: `github.com/ashok-rai/bluesky-realtime-analytics` (private —
      ask Ashok to add you as a collaborator)

---

## 1. Set your variables

Every command below uses these. Set them once per shell session — use
**your own** values, not Ashok's:

```bash
export PROJECT_ID="your-gcp-project-id"        # e.g. bluesky-mrudul-2026
export BUCKET="bluesky-analytics-yourname"     # must be GLOBALLY unique
export REGION="europe-west3"                   # Frankfurt, same as reference
export SA_NAME="bluesky-pipeline"
export SA_EMAIL="$SA_NAME@$PROJECT_ID.iam.gserviceaccount.com"
```

Bucket names are globally unique across all of GCP. If creation fails with
"already exists", pick another name.

---

## 2. Create/select the project and enable APIs

```bash
# only if you need a new project:
gcloud projects create $PROJECT_ID --name="Bluesky Analytics"
# then link billing in the console: https://console.cloud.google.com/billing

gcloud config set project $PROJECT_ID

gcloud services enable storage.googleapis.com bigquery.googleapis.com
```

**Checkpoint:** `gcloud services list --enabled` shows both APIs.

---

## 3. Create the bucket (Phase 3 infrastructure)

```bash
gcloud storage buckets create gs://$BUCKET \
  --project=$PROJECT_ID \
  --location=$REGION \
  --default-storage-class=STANDARD \
  --uniform-bucket-level-access \
  --public-access-prevention
```

### 3.1 Lifecycle rule — auto-delete raw objects after 30 days

Raw data is the privacy/cost-sensitive zone; processed Parquet is retained.

Create `lifecycle.json`:

```json
{
  "rule": [
    {
      "action": {"type": "Delete"},
      "condition": {"age": 30, "matchesPrefix": ["raw/"]}
    }
  ]
}
```

Apply and verify:

```bash
gcloud storage buckets update gs://$BUCKET --lifecycle-file=lifecycle.json
gcloud storage buckets describe gs://$BUCKET \
  --format="yaml(location,uniformBucketLevelAccess,publicAccessPrevention,lifecycle)"
```

**Checkpoint:** location `europe-west3`, UBLA enabled, PAP `enforced`,
lifecycle rule present. (Delete `lifecycle.json` afterwards or keep it out
of the repo — it's not sensitive, just clutter.)

---

## 4. Service account + IAM

The pipeline service account gets **bucket-scoped** object admin only —
least privilege, same as the reference setup.

```bash
gcloud iam service-accounts create $SA_NAME \
  --display-name="Bluesky pipeline" --project=$PROJECT_ID

gcloud storage buckets add-iam-policy-binding gs://$BUCKET \
  --member="serviceAccount:$SA_EMAIL" --role="roles/storage.objectAdmin"

# BigQuery roles — needed for the warehouse layer and Phase 6 deployment:
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" --role="roles/bigquery.dataEditor"
```

For **local development you do not need a key file** — your own user ADC is
used. If you are the project owner, no extra grants are needed for yourself.

---

## 5. Local authentication

```bash
gcloud auth login
gcloud config set project $PROJECT_ID
gcloud auth application-default login
```

**Checkpoint:** `gcloud storage ls gs://$BUCKET` runs without errors
(empty output is fine — the bucket is new).

---

## 6. Repo + Python environment

```bash
git clone https://github.com/ashok-rai/bluesky-realtime-analytics.git
cd bluesky-realtime-analytics

python3 -m venv venv
source venv/bin/activate
pip install -r requirements-dev.txt

cp .env.example .env
pytest -q
```

**Checkpoint:** **64 tests pass**, all offline (GCS + BigQuery mocked).

---

## 7. Configure `.env` for YOUR project

Edit `.env`:

```bash
STORAGE_BACKEND=gcs
GCS_BUCKET=bluesky-analytics-yourname      # YOUR bucket
GCP_PROJECT=your-gcp-project-id            # YOUR project
BQ_DATASET=bluesky
BQ_LOCATION=europe-west3
BQ_MAX_BYTES_BILLED=2000000000             # per-query cost cap, 2 GB

# demo-friendly batching (use 300/50000 for long runs):
BATCH_SECONDS=20
BATCH_MAX_EVENTS=5000
```

`.env` is gitignored — never commit it.

---

## 8. Run the pipeline (Phases 1–3 end-to-end)

```bash
python -m src.pipeline run --duration 60
```

What happens per batch:

1. Jetstream events micro-batched (20 s or 5 000 events, whichever first).
2. Immutable raw `data/raw/year=.../batch.jsonl.gz` written locally.
3. Cursor saved to `state/cursor.json`.
4. Raw uploaded to `gs://$BUCKET/raw/...` (`if_generation_match=0` —
   never overwrites).
5. Transform → `posts` + `engagement_events` Parquet locally and in GCS.
6. Manifest appended in `state/batches.jsonl`:
   `raw_written → raw_uploaded → processed`.

**Expected evidence (from the reference run, 2026-12-14):** ~4 000–14 000
events/s in bursts, `invalid=0`, occasional `reconnects` with
`cursor_resets=0 dup=1` — the duplicate is the inclusive-cursor boundary
event being correctly skipped. A WebSocket keepalive drop followed by
reconnect within ~1 s is normal.

### 8.1 Verify locally

```bash
find data/raw -type f -name '*.jsonl.gz' | sort | tail
find data/processed -type f -name '*.parquet' | sort | tail
cat state/cursor.json
tail -n 10 state/batches.jsonl
```

### 8.2 Verify in GCS

```bash
gcloud storage ls --recursive gs://$BUCKET/raw/ | tail -n 10
gcloud storage ls --recursive gs://$BUCKET/processed/posts/ | tail -n 10
gcloud storage ls --recursive gs://$BUCKET/processed/engagement_events/ | tail -n 10
```

Expected layout:

```
raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz
processed/posts/dt=YYYY-MM-DD/<batch_id>.parquet
processed/engagement_events/dt=YYYY-MM-DD/<batch_id>.parquet
```

### 8.3 Read-back test (proves a real object, not just a listing)

```bash
gcloud storage cat "$(gcloud storage ls --recursive gs://$BUCKET/raw/ | grep '\.jsonl\.gz$' | head -n1)" \
  | gunzip | head -n 1
```

**Checkpoint:** one valid JSON event envelope printed.

---

## 9. BigQuery warehouse layer

The dataset/tables/views are created by the loader itself — no manual
`bq mk` needed:

```bash
python -m src.warehouse setup        # idempotent: dataset + tables + views
python -m src.warehouse load --days 2   # or --all / --date YYYY-MM-DD
python -m src.warehouse status       # row counts, event_time ranges
```

What `load` does per table: lists `processed/<table>/dt=...` objects in GCS
(stateless — no local files needed), stages into `_stg_<table>`
(WRITE_TRUNCATE), applies an idempotent MERGE (posts: latest `seq` wins;
engagement: insert-if-new on `event_key`), drops staging. Every query is
capped by `BQ_MAX_BYTES_BILLED`.

**Prove idempotency** — run the same load twice; the second run must report
`affected_rows: 0` for both tables:

```bash
python -m src.warehouse load --all
python -m src.warehouse load --all   # expect 'affected_rows': 0
```

Reference numbers from Ashok's project (yours will differ):

| Check | Reference result (2026-12-14) |
|---|---|
| First `load --all` | posts 2 008 / engagement 17 201 rows |
| Second `load --all` | 0 rows affected — idempotent |
| Views | `v_posts_current` 1 898 · `v_engagement_net` 16 888 |

### 9.1 Query sanity check

```bash
bq query --use_legacy_sql=false '
SELECT topic, COUNT(*) AS posts
FROM `'"$PROJECT_ID"'.bluesky.v_posts_current, UNNEST(topics) AS topic
GROUP BY topic ORDER BY posts DESC LIMIT 10'
```

**Checkpoint:** `python -m src.warehouse status` prints both tables with
non-zero row counts and sensible `min/max_event_time`.

⚠️ **Never run two `load` commands concurrently** — the staging table name
is fixed (`_stg_<table>`).

---

## 10. Cost control (read before long runs)

- Continuous ingestion is ~300–550 events/s ≈ **tens of millions of
  events/day** — BigQuery's 10 GB free storage tier fills within days.
- Collect in bounded windows: use `--duration` or `Ctrl-C`.
- Queries are byte-capped by `BQ_MAX_BYTES_BILLED` (default 2 GB).
- `raw/` objects auto-delete after 30 days (lifecycle rule from §3.1).
- Sanity-check spend: console → Billing → Reports.

---

## 11. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `command not found: gcloud` | SDK not installed | `brew install --cask google-cloud-sdk`, reopen terminal |
| Bucket create fails "already exists" | names are global | pick a different `$BUCKET` |
| `STORAGE_BACKEND=gcs requires GCS_BUCKET` | `.env` incomplete | set `GCS_BUCKET` + `GCP_PROJECT` |
| `PermissionDenied` on upload | wrong identity/role | re-run `gcloud auth application-default login`; check IAM bindings in §4 |
| HTTP 400 on connect, then recovery | stale cursor outside Jetstream replay window | **handled automatically** — worker logs WARNING, drops cursor, resumes at live tip (`cursor_resets` counted); events in the gap are lost |
| `PreconditionFailed` on raw upload | object already exists | expected — immutable writes; identical re-upload is a no-op |
| Second `warehouse load` inserts rows | should not happen | stop and ask — idempotency is a hard requirement |
| Low `posts` vs `likes` counts | normal — likes dominate the firehose (~75%) | not a bug |

---

## 12. Teardown (only when the project is finished)

⚠️ Destructive — confirm you mean it:

```bash
# delete all objects, then the bucket
gcloud storage rm --recursive gs://$BUCKET
# delete the BigQuery dataset and all tables/views
bq rm -r -f -d $PROJECT_ID:bluesky
```

---

## 13. Progress tracker — copy this table and fill it in

One row per person; paste evidence (command output snippets) in the notes.
This is the same checklist Ashok's reference setup was verified against.

| Step | Done? | Evidence / notes |
|---|---|---|
| 0. Prerequisites (billing, gcloud, repo access) | ☐ | |
| 2. APIs enabled (storage, bigquery) | ☐ | |
| 3. Bucket created (UBLA, PAP, STANDARD, europe-west3) | ☐ | `buckets describe` output |
| 3.1 Lifecycle rule `raw/` 30 days | ☐ | |
| 4. SA created + IAM bindings (objectAdmin on bucket, BQ roles) | ☐ | |
| 5. ADC login works (`gcloud storage ls` clean) | ☐ | |
| 6. `pytest -q` → 64 passing | ☐ | |
| 7. `.env` points at YOUR project/bucket | ☐ | |
| 8. Pipeline run ≥ 2 batches, `invalid=0` | ☐ | metrics lines |
| 8.2 Raw + both processed tables visible in GCS | ☐ | `ls --recursive` output |
| 8.3 Read-back of one raw object valid JSON | ☐ | |
| 9. `warehouse setup` + `load` + `status` non-zero rows | ☐ | row counts |
| 9. Idempotency: reload → `affected_rows: 0` | ☐ | |
| 9.1 Sample analytics query returns rows | ☐ | |
| 10. Bounded collection windows only (cost rule acknowledged) | ☐ | |

### Sign-off

| Member | Project ID | Bucket | Setup verified on | Notes |
|---|---|---|---|---|
| Ashok (reference) | `srh-cloud-data-arc` | `bluesky-analytics-srh` | 2026-12-14 | posts 3 546 / engagement 24 457 rows in BQ |
| _your name_ | | | | |

---

## Appendix A — architecture in one diagram

```
Bluesky Jetstream v2 (wss, kinds=commit)
  → src/ingestion/jetstream_client.py   (reconnect+backoff, cursor resume, dedup)
  → src/ingestion/batcher.py            (time/size micro-batches)
  → src/storage.py                      immutable raw .jsonl.gz → gs://BUCKET/raw/
  → src/processing.py                   transform → Parquet → gs://BUCKET/processed/
  → state/cursor.json + batches.jsonl   (local resume + manifest, gitignored)
  → src/warehouse.py                    stateless GCS→BQ loader, staging+MERGE
  → BigQuery bluesky.posts / .engagement_events
  → views v_posts_current / v_engagement_net
  → analytical SQL views (Phase 4) → Streamlit (Phase 5) → deploy (Phase 6)
```

## Appendix B — key design decisions (be able to defend these)

- **Batch ELT, not streaming** — analytics don't need per-event latency.
- **No Pub/Sub** — single consumer + manifest already gives buffering,
  ordering and retry; a bus adds cost and dedup complexity for no benefit.
- **Raw immutable / processed overwritable** — raw is the source of truth;
  derived data can be repaired in place by reprocessing.
- **At-least-once, never exactly-once** — dedup at three layers: cursor
  `seq` skip, `event_key` in transform, MERGE in BigQuery.
- **Local-first** — `STORAGE_BACKEND=local` reproduces everything except
  the warehouse load without any cloud credentials.