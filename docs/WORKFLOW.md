# Workflow & Operations Guide

Complete runbook for the Bluesky real-time analytics pipeline: setup,
daily operation, state/resume mechanics, demo procedure, troubleshooting,
and exam talking points.

- **Project:** Bluesky Real-Time Social Media Analytics
- **Question answered:** *How do trending topics and user engagement on
  Bluesky evolve over time?*
- **Stack:** Python 3.13 · `websockets`/`asyncio` · Jetstream v2 ·
  gzip JSONL + Parquet · GCS · BigQuery (staging + MERGE, verified) ·
  Streamlit (next)
- **Repo:** https://github.com/ashok-rai/bluesky-realtime-analytics (private)
- **Milestone tracker:** see `PROJECT_PLAN.md`

---

## 1. Architecture at a glance

```mermaid
flowchart LR
    JS[Bluesky Jetstream v2<br/>WebSocket firehose<br/>posts · likes · reposts]
      --> ING[src/ingestion/jetstream_client.py<br/>stream_events — reconnect + dedup]
    ING --> BAT[src/ingestion/batcher.py<br/>flush every 300 s or 50 000 events]
    BAT --> RAW[src/storage.py<br/>immutable .jsonl.gz<br/>local + gs://bucket/raw/]
    RAW --> PROC[src/processing.py<br/>transform → Parquet]
    PROC --> PQ[processed/&lt;table&gt;/dt=YYYY-MM-DD/<br/>posts + engagement_events]
    PQ --> STG[staging _stg_&lt;table&gt;<br/>WRITE_TRUNCATE]
    STG --> BQ[(BigQuery MERGE<br/>src/warehouse.py)]
    BQ --> V[v_posts_current<br/>v_engagement_net]
    V --> AN[analytical views — Phase 4]
    AN --> ST[Streamlit — Phase 5]
    ST -.->|state| S[(state/<br/>cursor.json + batches.jsonl)]
```

**Design principles (say these in the exam):**

1. **Batch ELT, not streaming** — micro-batches through immutable files; the
   analytics use case needs no per-event latency.
2. **Raw is the source of truth** — raw JSONL is written *before* anything
   else; transforms are re-runnable (`process`, `retry-failed`).
3. **Idempotent at-least-once** — Jetstream guarantees at-least-once
   delivery; we dedup at three layers (cursor `seq` skip, `event_key`,
   no-overwrite writes). Exactly-once is **not** claimed.
4. **No message bus** — a single consumer + append-only manifest already
   provides buffering, ordering (`seq`) and retry. Pub/Sub would add cost
   and dedup complexity without analytical benefit.
5. **Local-first** — `STORAGE_BACKEND=local` reproduces the entire pipeline
   with zero credentials; `gcs` only changes where bytes land.

---

## 2. One-time setup

```bash
cd bluesky-realtime-analytics
python3 -m venv venv
source venv/bin/activate            # Windows: venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt # runtime + pytest/jupyterlab
python -m ipykernel install --user --name bluesky-analytics \
    --display-name "Python (Bluesky Analytics)"
cp .env.example .env                # optional — defaults work as-is
```

Verify: `pytest -q` → **64 tests, all offline** (GCS + BigQuery mocked).

### Cloud setup (GCS backend, already provisioned)

| Resource | Value |
|---|---|
| GCP project | `srh-cloud-data-arc` |
| Region | `europe-west3` (Frankfurt) |
| Bucket | `gs://bluesky-analytics-srh` — UBLA, public-access-prevention, STANDARD |
| Lifecycle | `raw/` objects auto-delete after 30 days |
| Service account | `bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com` (`storage.objectAdmin` on the bucket only; Phase 6 also needs `bigquery.jobUser` + `bigquery.dataEditor` — see §3.4) |
| BigQuery dataset | `bluesky` (europe-west3) — created 2026-12-14 by `python -m src.warehouse setup`: tables `posts` (partitioned `DATE(event_time)`, clustered `post_uri`) and `engagement_events` (partitioned `DATE(event_time)`, clustered `engagement_type, subject_post_uri`); views `v_posts_current`, `v_engagement_net` |
| Auth | Application Default Credentials — **no key files in the repo** |

```bash
gcloud auth application-default login
```

Then in `.env`:

```bash
STORAGE_BACKEND=gcs
GCS_BUCKET=bluesky-analytics-srh
GCP_PROJECT=srh-cloud-data-arc
```

Object layout:

```
raw/year=YYYY/month=MM/day=DD/hour=HH/<batch_id>.jsonl.gz
processed/<table>/dt=YYYY-MM-DD/<batch_id>.parquet
```

---

## 3. Running the pipeline

### 3.1 Worker (the real pipeline)

```bash
python -m src.pipeline run                  # until SIGINT/SIGTERM
python -m src.pipeline run --duration 300   # bounded run
python -m src.pipeline process --raw-file data/raw/.../<batch>.jsonl.gz
python -m src.pipeline retry-failed         # reprocess failed batches
```

What `run` does per batch:

1. Streams Jetstream envelopes (auto-reconnect, exponential backoff + jitter).
2. Flushes when `BATCH_SECONDS` (300 s) **or** `BATCH_MAX_EVENTS` (50 000)
   is hit — whichever first.
3. Writes immutable `raw/.../<batch_id>.jsonl.gz` → uploads to GCS if
   `STORAGE_BACKEND=gcs` → transforms to Parquet `posts` +
   `engagement_events` partitioned by `dt=`.
4. Advances `state/cursor.json` once raw is durable; logs one metrics line.

```
batch=20261211T231315Z-28556832315-28556840875 events=7216 rate=360.7/s \
  collections={'like': 5463, 'repost': 908, 'post': 845} invalid=0 \
  reconnects=0 cursor_resets=0 dup=0 last_seq=28556840875
```

SIGINT/SIGTERM flushes the in-flight batch cleanly before exit.

### 3.2 One-shot collector (NB01 style)

```bash
python main.py --duration 60 --max-events 100
```

Appends raw envelopes to `data/raw/bluesky_events.jsonl`, prints stats.
Useful for demos and smoke tests.

### 3.3 Tests

```bash
pytest -q
```

### 3.4 BigQuery quickstart (Phase 4 handoff)

The dataset `bluesky` was created 2026-12-14 by
`python -m src.warehouse setup` in `europe-west3` with tables `posts` and
`engagement_events` (both `PARTITION BY DATE(event_time)`; clustered by
`post_uri` / `engagement_type, subject_post_uri`) and base views
`v_posts_current` (excludes deleted posts) and `v_engagement_net` (creates
with no later delete; replies whose post was deleted are excluded).

#### Access grants (Ashok runs these)

```bash
# Mrudul (replace EMAIL)
gcloud projects add-iam-policy-binding srh-cloud-data-arc \
  --member="user:EMAIL" --role="roles/bigquery.jobUser"
# NOTE: `bq add-iam-policy-binding` supports only table/view resources, so
# dataset-level access is granted at project level instead:
gcloud projects add-iam-policy-binding srh-cloud-data-arc \
  --member="user:EMAIL" --role="roles/bigquery.dataEditor"
gcloud storage buckets add-iam-policy-binding gs://bluesky-analytics-srh \
  --member="user:EMAIL" --role="roles/storage.objectViewer"

# Pipeline service account (for Phase 6 deploy)
SA=bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com
gcloud projects add-iam-policy-binding srh-cloud-data-arc \
  --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding srh-cloud-data-arc \
  --member="serviceAccount:$SA" --role="roles/bigquery.dataEditor"
```

#### Quickstart

```bash
gcloud auth application-default login
# .env: STORAGE_BACKEND=gcs GCS_BUCKET=bluesky-analytics-srh
#       GCP_PROJECT=srh-cloud-data-arc
#       (optional: BQ_LOCATION=europe-west3, BQ_MAX_BYTES_BILLED=2000000000)
python -m src.warehouse setup       # idempotent: dataset + tables + views
python -m src.warehouse load --days 2   # or --date YYYY-MM-DD ... | --all
python -m src.warehouse status      # row counts, event_time range, last ingested
```

The loader is **stateless** — it lists `processed/<table>/dt=...` objects in
GCS, loads them into staging `_stg_<table>` (`WRITE_TRUNCATE`, Parquet list
inference), applies an idempotent `MERGE` (posts: latest `seq` wins; a later
delete only flags `is_deleted`/`deleted_at` and never nulls content;
engagement: insert-if-new on `event_key` with a partition-pruned join window
min−1d..max+1d), then drops staging. Every query is capped by
`BQ_MAX_BYTES_BILLED` (default 2 GB). Same commands run from Mrudul's laptop,
Docker, or a Cloud Run job — no local `state/` needed. **Limitation:** the
staging table name is fixed, so never run two loads concurrently.

Example queries against the base views:

```sql
-- Top topics today
SELECT topic, COUNT(*) AS posts
FROM `srh-cloud-data-arc.bluesky.v_posts_current`, UNNEST(topics) AS topic
WHERE event_time >= TIMESTAMP('2026-12-14')
GROUP BY topic ORDER BY posts DESC LIMIT 10;

-- Engagement mix per hour
SELECT TIMESTAMP_TRUNC(event_time, HOUR) AS hour, engagement_type, COUNT(*) AS n
FROM `srh-cloud-data-arc.bluesky.v_engagement_net`
WHERE event_time >= TIMESTAMP('2026-12-14')
GROUP BY hour, engagement_type ORDER BY hour;
```

---

## 4. BigQuery quickstart (Phase 4 handoff)

The warehouse layer is **stateless**: it reads processed Parquet from GCS,
so anyone with credentials can run it — laptop, cron, Docker, Cloud Run job.

```bash
gcloud auth application-default login
# .env: STORAGE_BACKEND=gcs GCS_BUCKET=bluesky-analytics-srh GCP_PROJECT=srh-cloud-data-arc

python -m src.warehouse setup    # dataset + tables + views (idempotent, safe to re-run)
python -m src.warehouse load --days 2    # or --all / --date YYYY-MM-DD [--table posts|engagement_events|all]
python -m src.warehouse status   # row counts, event_time range, last_ingested_at
```

What `load` does per table: stages the partition files into `_stg_<table>`
(WRITE_TRUNCATE, Parquet list inference), then MERGEs — posts: latest `seq`
wins, a later delete only flags `is_deleted`/`deleted_at` (never nulls
content); engagement: insert-if-new on `event_key` with a partition-pruned
join window (min−1d..max+1d) — then drops staging. Re-running the same load
inserts 0 rows (verified live). Every query is capped by
`BQ_MAX_BYTES_BILLED` (default 2 GB); default location `europe-west3`.
**Do not run two loads concurrently** — the staging table name is fixed.

Views available now:
- `v_posts_current` — posts excluding deleted ones.
- `v_engagement_net` — like/repost/reply creates with no later delete
  (replies whose post was deleted are excluded).

Example queries:

```sql
-- posts per topic (needs UNNEST of the multi-label ARRAY)
SELECT topic, COUNT(*) AS posts
FROM `srh-cloud-data-arc.bluesky.v_posts_current`, UNNEST(topics) AS topic
WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
GROUP BY 1 ORDER BY posts DESC;

-- observed engagement by type
SELECT engagement_type, COUNT(*) AS n
FROM `srh-cloud-data-arc.bluesky.v_engagement_net`
GROUP BY 1 ORDER BY n DESC;
```

### Granting Mrudul access (Ashok runs these)

```bash
EMAIL=<mruduls-google-email>
gcloud projects add-iam-policy-binding srh-cloud-data-arc --member="user:$EMAIL" --role="roles/bigquery.jobUser"
bq add-iam-policy-binding --member="user:$EMAIL" --role="roles/bigquery.dataEditor" -d srh-cloud-data-arc:bluesky
gcloud storage buckets add-iam-policy-binding gs://bluesky-analytics-srh --member="user:$EMAIL" --role="roles/storage.objectViewer"

# Pipeline service account (for the Phase 6 deploy)
SA=bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com
gcloud projects add-iam-policy-binding srh-cloud-data-arc --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"
bq add-iam-policy-binding --member="serviceAccount:$SA" --role="roles/bigquery.dataEditor" -d srh-cloud-data-arc:bluesky
```

### Verified numbers (2026-12-14, live)

| Check | Result |
|---|---|
| `load --all` first run | posts 2 008 / engagement 17 201 rows |
| `load --all` second run | **0 rows affected** — idempotent |
| Key uniqueness | rows == COUNT(DISTINCT post_uri / event_key) |
| Views | `v_posts_current` 1 898 · `v_engagement_net` 16 888 |
| Incremental (`--days 2` after new batches) | posts 3 546 / engagement 24 457 |
| Deletes/replies/mentions in posts | 110 deleted · 927 replies · 43 with mentions |

---

## 4. State & resume — the core reliability mechanism

Two gitignored files under `state/` carry **all** recovery state.

### `state/cursor.json`

```json
{"seq": 28556840875, "ts": "2026-12-13T10:22:31.104+00:00"}
```

- Stores the last processed `payload.seq`.
- Written **atomically** (temp file + `os.replace`) once per batch, and only
  **after** the raw object is durable — raw is the source of truth, so the
  cursor may advance even if transform/GCS upload fails.
- Uses `max(seqs)` so a trailing duplicate redelivery can't regress it.

### How resume works

- Jetstream is **at-least-once**. On every (re)connect, the client opens
  `wss://…/subscribeEvents?…&cursor=<last_seq>`.
- The server cursor is **inclusive** → the boundary event arrives again →
  `stream_events` skips `seq <= last_seq` and counts it as `dup`.
- On worker restart, `load_cursor` seeds `start_cursor` and the stream
  resumes exactly where it stopped — no gaps, no double-processing beyond
  the deduped boundary event.

### `state/batches.jsonl`

Append-only manifest; **last record per `batch_id` wins**:

```
{"batch_id":"…","status":"raw_written","count":7216,"path":"raw/…","last_seq":…}
{"batch_id":"…","status":"raw_uploaded"}
{"batch_id":"…","status":"processed","posts":812,"likes":…,"invalid":0}
```

Statuses: `raw_written → raw_uploaded → processed | failed`.

This is what powers `retry-failed`: a batch whose raw file is safe but
whose transform failed gets reprocessed from disk — **no re-scraping of
Jetstream needed**.

### Cadence summary (don't confuse these)

| Mechanism | Interval | Trigger |
|---|---|---|
| Batch flush | `BATCH_SECONDS=300` **or** `BATCH_MAX_EVENTS=50000` | whichever first |
| Cursor save | once per batch, after `raw_written` | event-driven, not timed |
| Cursor use | every reconnect + every restart | `?cursor=<seq>` in WS URL |
| Backoff | 1 s → 60 s cap, full jitter | on connection drop |

**For demos:** `BATCH_SECONDS=20 BATCH_MAX_EVENTS=5000` gives a visible
flush every ~20 s so `cursor.json`/`batches.jsonl` update live.

---

## 5. Failure modes & how they're handled

| Failure | Handling | Where |
|---|---|---|
| Connection drop | Full-jitter exponential backoff, reconnect with `?cursor=` | `jetstream_client.py` |
| Duplicate delivery | `seq <= last_seq` skip (inclusive cursor) + `event_key` (`uri\|op\|rev`) dedup in transform | `jetstream_client.py`, `processing.py` |
| Processing failure | Manifest `failed` + `retry-failed` from raw file | `pipeline.py` |
| Partial file write | Temp file + hard-link / `os.replace`; `if_generation_match=0` on GCS | `storage.py` |
| Malformed frames/lines | Counted (`invalid_json`), skipped — never crash | both |
| Stale cursor (older than Jetstream replay window) | Server returns HTTP 400; worker logs a WARNING, drops the cursor and reconnects at the live tip (`cursor_resets` counted) — events in the gap are **not** collected | `jetstream_client.py` |
| Like/repost deletes | Carry no subject URI — matched downstream only | documented caveat |

---

## 6. Demo runbook (live, ~10 min)

**Goal:** show a real end-to-end run and prove reliability claims.

1. **Setup shot** — `cat .env`, `pytest -q` (64 passing), `ls state/`.
2. **Start worker** (small batches for visible output):
   ```bash
   BATCH_SECONDS=20 BATCH_MAX_EVENTS=5000 STORAGE_BACKEND=gcs \
     GCS_BUCKET=bluesky-analytics-srh GCP_PROJECT=srh-cloud-data-arc \
     python -m src.pipeline run --duration 600
   ```
3. **While running, show:**
   - metrics line per batch (`events`, `rate`, `collections`, `dup`, `last_seq`)
   - `watch -n2 'cat state/cursor.json'` — seq advancing
   - `tail -f state/batches.jsonl` — status transitions
   - `gsutil ls -r gs://bluesky-analytics-srh/raw/ | tail` — objects landing
4. **Kill test** — `Ctrl-C` mid-batch → show clean flush + cursor saved →
   restart → show resume from `?cursor=` with `dup=1` (the redelivered
   boundary event). *This is the money shot — it proves at-least-once +
   idempotency live.*
5. **Data check** — open `notebooks/NB02_pipeline_walkthrough.ipynb` or query
   the Parquet in `data/processed/`.

**Talking points (memorize):**

- "At-least-once delivery — we never claimed exactly-once. Three dedup
  layers make it effectively idempotent."
- "Cursor only advances after raw is durable — nothing is lost on
  downstream failure; `retry-failed` replays from raw."
- "Raw zone is immutable, 30-day lifecycle — bounded cost, re-runnable
  transforms."

---

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| WARNING "Jetstream rejected resume cursor" | `cursor.json` seq older than the replay window; worker auto-resumed at live tip → **gap in data** | None needed — note the gap if it matters for analysis |
| `STORAGE_BACKEND=gcs requires GCS_BUCKET` | `.env` incomplete | Set `GCS_BUCKET` + `gcloud auth application-default login` |
| `PermissionDenied` on upload | SA lacks bucket role | SA needs `roles/storage.objectAdmin` on the bucket |
| `PreconditionFailed` / `FileExistsError` | Object already exists | **Expected** — immutable writes; identical content is a no-op |
| `invalid=` rising | Malformed frames | Check logs; usually harmless upstream noise |
| Low `posts` vs `like`/`repost` counts | Normal — engagement dominates the firehose (~75% likes in observed runs) | Not a bug |

---

## 8. Project structure

```
bluesky-realtime-analytics/
├── config/topics.yaml          # hashtag/keyword → topic rules
├── src/
│   ├── config.py               # Settings dataclass, env loading, validation
│   ├── logging_setup.py        # UTC logging, idempotent
│   ├── state.py                # cursor.json + batches.jsonl manifest
│   ├── storage.py              # local/GCS, immutable writes
│   ├── processing.py           # envelopes → posts/engagement Parquet
│   ├── pipeline.py             # worker: run | process | retry-failed
│   ├── warehouse.py            # BigQuery: setup | load | status
│   └── ingestion/
│       ├── jetstream_client.py # stream_events, backoff, dedup, cursor fallback
│       └── batcher.py          # time/size micro-batches
├── sql/                        # schemas.sql, merge_posts.sql,
│                               # merge_engagement.sql, views.sql
├── data/raw/  data/processed/  # local outputs (processed/ has .gitkeep)
├── state/                      # cursor.json, batches.jsonl (gitignored)
├── tests/                      # 64 offline tests + fixtures
├── notebooks/                  # NB01 setup, NB02 walkthrough
├── docs/                       # project_architecture.md, PHASES_1_3.local.md
├── main.py                     # one-shot collector
├── .env.example
├── requirements.txt / -dev.txt
├── README.md · PROJECT_PLAN.md · docs/WORKFLOW.md (this file)
```

---

## 9. Verified results (real runs)

| Run | Events | Rate | Output |
|---|---|---|---|
| 2026-12-11 local, 4×20 s | 23 365 | ~390 ev/s | 2 606 posts, 22 010 engagement events |
| 2026-12-13 GCS, 2×20 s | 18 287 | ~388–547 ev/s | raw + Parquet confirmed in `gs://bluesky-analytics-srh` |
| 2026-12-14 BigQuery load 1 | 2 013 staged | — | `posts` 2 008 rows (2 008 affected), `engagement_events` 17 201 |
| 2026-12-14 load 2 (same files) | — | — | affected_rows 0 both tables — **idempotency proven** |
| 2026-12-14 post-run `load --days 2` | — | — | `posts` 3 546 (+1 538), `engagement_events` 24 457 (+7 256) |

Sanity checks on BigQuery (2026-12-14): `posts` rows == distinct
`post_uri` (2 008), 110 deleted, 927 replies, 43 with mentions;
`engagement_events` rows == distinct `event_key` (17 201): like create
13 982 / like delete 169 / repost create 2 050 / repost delete 69 /
reply create 931; `v_posts_current` 1 898, `v_engagement_net` 16 888.

Milestone status and next steps: see `PROJECT_PLAN.md` (M1–M5 done,
analytical views = Phase 4).

---

## 10. Known limitations (be upfront — it builds credibility)

- **At-least-once delivery** — inclusive cursor redelivers the boundary event;
  dedup handles it. Exactly-once not claimed.
- **Engagement join ~1%** — most like/repost subjects predate the
  observation window; engagement-by-topic covers matched subjects only.
- **~87% of posts → `other`** — simple keyword/hashtag topic rules.
- **Stale cursor → HTTP 400** — auto-falls back to the live tip
  (`cursor_resets` counted, WARNING logged); events in the gap are lost.
- **Like/repost deletes** carry no subject URI — unlikes matchable only
  downstream.
- **Storage cost** — continuous ingestion (~300–550 events/s ≈ tens of
  millions of events/day) would exceed BigQuery's 10 GB free tier within
  days; collect in bounded windows (a few hours).
- **Concurrent loads** — the staging table name `_stg_<table>` is fixed;
  don't run two `src.warehouse load` jobs at once.
- **Analytical views, dashboard, Docker, CI** — Phases 4–6.
