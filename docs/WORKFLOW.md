# Workflow & Operations Guide

Operations runbook for the completed Bluesky real-time analytics pipeline:
setup, daily operation, state/resume mechanics, demo procedure, and
troubleshooting.

- **Project:** Bluesky Real-Time Social Media Analytics
- **Question answered:** *How do trending topics and user engagement on
  Bluesky evolve over time?*
- **Stack:** Python 3.12+ · `websockets`/`asyncio` · Jetstream v2 ·
  gzip JSONL + Parquet · GCS · BigQuery (staging + MERGE) ·
  spaCy/scikit-learn analytics · Streamlit · Docker
- **Milestone tracker:** see `PROJECT_PLAN.md`

---

## 1. Architecture at a glance

```mermaid
flowchart LR
    JS[Bluesky Jetstream v2<br/>WebSocket firehose]
      --> ING[src/ingestion/<br/>stream_events — reconnect + dedup]
    ING --> BAT[batcher<br/>flush every 300 s or 50 000 events]
    BAT --> RAW[immutable .jsonl.gz<br/>local + gs://bucket/raw/]
    RAW --> PROC[src/processing.py<br/>transform → Parquet]
    PROC --> PQ[processed/&lt;table&gt;/dt=YYYY-MM-DD/<br/>posts + engagement_events]
    PQ --> STG[staging _stg_&lt;table&gt;<br/>WRITE_TRUNCATE]
    STG --> BQ[(BigQuery MERGE<br/>src/warehouse.py)]
    BQ --> V[v_posts_current<br/>v_engagement_net]
    BQ --> AN[src/analytics/<br/>TF-IDF · NER · trend momentum]
    V --> AN
    AN --> ST[Bluesky Pulse<br/>Streamlit dashboard]
    ST -.->|state| S[(state/<br/>cursor.json + batches.jsonl)]
```

**Design principles:**

1. **Batch ELT, not streaming** — micro-batches through immutable files; the
   analytics use case needs no per-event latency.
2. **Raw is the source of truth** — raw JSONL is written *before* anything
   else; transforms are re-runnable (`process`, `retry-failed`).
3. **Idempotent at-least-once** — Jetstream guarantees at-least-once
   delivery; we dedup at three layers (cursor `seq` skip, `event_key`,
   no-overwrite writes + MERGE). Exactly-once is **not** claimed.
4. **No message bus** — a single consumer + append-only manifest already
   provides buffering, ordering (`seq`) and retry.
5. **Local-first** — `STORAGE_BACKEND=local` reproduces the entire pipeline
   with zero credentials; `gcs` only changes where bytes land.

---

## 2. One-time setup

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
python -m spacy download en_core_web_sm
cp .env.example .env
pytest -q
```

Verify: **85 tests pass**, all offline (GCS + BigQuery mocked). The 5 tests
in `tests/test_analytics.py` expect a locally generated `data_fresh/` sample
directory — they error on a fresh clone, which is expected.

For cloud operation, authenticate and point `.env` at the provisioned
project:

```bash
gcloud auth application-default login
```

```bash
STORAGE_BACKEND=gcs
GCS_BUCKET=bluesky-analytics-srh
GCP_PROJECT=srh-cloud-data-arc
```

To reproduce the infrastructure on your own project, follow
`docs/TEAM_GCP_SETUP.md`.

---

## 3. Running the pipeline

### 3.1 Ingestion worker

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

### 3.2 One-shot collector (smoke tests)

```bash
python main.py --duration 60 --max-events 100
```

Appends raw envelopes to `data/raw/bluesky_events.jsonl`, prints stats.

### 3.3 Warehouse (stateless — reads Parquet straight from GCS)

```bash
python -m src.warehouse setup    # dataset + tables + views (idempotent)
python -m src.warehouse load --days 2   # or --all / --date YYYY-MM-DD [--table posts]
python -m src.warehouse status   # row counts, event_time range, last_ingested_at
```

`load` stages partition files into `_stg_<table>` (WRITE_TRUNCATE), then
MERGEs — posts: latest `seq` wins, a later delete only flags
`is_deleted`/`deleted_at`; engagement: insert-if-new on `event_key` with a
partition-pruned join window — then drops staging. Re-running the same load
inserts 0 rows (verified live). Every query is capped by
`BQ_MAX_BYTES_BILLED`. **Do not run two loads concurrently** — the staging
table name is fixed.

The same commands run from any machine with credentials — laptop, Docker,
VM or Cloud Run job — no local `state/` needed.

Dataset `bluesky` (europe-west3): tables `posts` / `engagement_events`
(partitioned `DATE(event_time)`, clustered) and base views
`v_posts_current` (excludes deleted posts) and `v_engagement_net` (creates
with no later delete).

### 3.4 Analytics & dashboard

```bash
streamlit run dashboard/app.py        # → http://localhost:8501
docker compose up --build             # containerised (needs GCP_ADC_PATH in .env)
```

The dashboard pulls a bounded time window from BigQuery through
`src/analytics/pipeline.py:run_analytics()` — cleaning, high-activity
account filtering, language filtering, TF-IDF keywords, spaCy NER entities,
trend momentum vs. the previous window and engagement scoring — cached for
60 s per refresh. Sidebar controls: analysis window, retrieval lookback,
language, filters. If the dashboard is empty, increase the retrieval window
so it covers your ingestion period, and check the lag warning at the top.

---

## 4. State & resume — the core reliability mechanism

Two gitignored files under `state/` carry **all** recovery state.

### `state/cursor.json`

```json
{"seq": 28556840875, "ts": "2026-12-13T10:22:31.104+00:00"}
```

- Stores the last processed `payload.seq`.
- Written **atomically** once per batch, only **after** the raw object is
  durable — the cursor may advance even if transform/upload fails, because
  raw is the source of truth.
- Uses `max(seqs)` so a trailing duplicate redelivery can't regress it.

### How resume works

- Jetstream is **at-least-once**. On every (re)connect the client opens
  `wss://…/subscribeEvents?…&cursor=<last_seq>`.
- The server cursor is **inclusive** → the boundary event arrives again →
  `stream_events` skips `seq <= last_seq` and counts it as `dup`.
- A cursor older than Jetstream's replay window is rejected (HTTP 400);
  the worker drops it and reconnects at the live tip (`cursor_resets`
  counted) — events in the gap are not collected.

### `state/batches.jsonl`

Append-only manifest; **last record per `batch_id` wins**:
`raw_written → raw_uploaded → processed | failed`. This powers
`retry-failed` — a batch whose raw file is safe but whose transform failed
gets reprocessed from disk, with no re-scraping of Jetstream.

| Mechanism | Interval | Trigger |
|---|---|---|
| Batch flush | `BATCH_SECONDS=300` **or** `BATCH_MAX_EVENTS=50000` | whichever first |
| Cursor save | once per batch, after `raw_written` | event-driven, not timed |
| Backoff | 1 s → 60 s cap, full jitter | on connection drop |

**For demos:** `BATCH_SECONDS=20 BATCH_MAX_EVENTS=5000` gives a visible
flush every ~20 s so `cursor.json`/`batches.jsonl` update live.

---

## 5. Failure modes & how they're handled

| Failure | Handling | Where |
|---|---|---|
| Connection drop | Full-jitter exponential backoff, reconnect with `?cursor=` | `jetstream_client.py` |
| Duplicate delivery | `seq <= last_seq` skip + `event_key` dedup in transform + MERGE in BigQuery | client, `processing.py`, `sql/` |
| Processing failure | Manifest `failed` + `retry-failed` from raw file | `pipeline.py` |
| Partial file write | Temp file + atomic replace; `if_generation_match=0` on GCS | `storage.py` |
| Malformed frames/lines | Counted (`invalid_json`), skipped — never crash | client + processing |
| Stale cursor | HTTP 400 → drop cursor, resume at live tip, WARNING logged | `jetstream_client.py` |
| Like/repost deletes | Carry no subject URI — matched downstream only | documented caveat |

---

## 6. Demo runbook (live, ~10 min)

**Goal:** show a real end-to-end run and prove reliability claims.

1. **Setup shot** — `cat .env`, `pytest -q`, `ls state/`.
2. **Start worker** (small batches for visible output):
   ```bash
   BATCH_SECONDS=20 BATCH_MAX_EVENTS=5000 python -m src.pipeline run --duration 600
   ```
3. **While running, show:**
   - metrics line per batch (`events`, `rate`, `collections`, `dup`, `last_seq`)
   - `cat state/cursor.json` — seq advancing
   - `tail -f state/batches.jsonl` — status transitions
   - `gcloud storage ls -r gs://bluesky-analytics-srh/raw/ | tail` — objects landing
4. **Kill test** — `Ctrl-C` mid-batch → clean flush + cursor saved →
   restart → resume with `dup=1` (the redelivered boundary event).
   *This is the money shot — it proves at-least-once + idempotency live.*
5. **Warehouse** — `python -m src.warehouse load --days 1`, then re-run and
   show `affected_rows: 0`.
6. **Dashboard** — open Bluesky Pulse (local `streamlit run` or the
   deployed URL), refresh, walk the tabs: Overview → Topics & entities →
   Trend momentum → Top posts → Data quality.

**Talking points (memorize):**

- "At-least-once delivery — we never claimed exactly-once. Three dedup
  layers make it effectively idempotent."
- "Cursor only advances after raw is durable — nothing is lost on
  downstream failure; `retry-failed` replays from raw."
- "Raw zone is immutable, 30-day lifecycle — bounded cost, re-runnable
  transforms."
- "Engagement coverage is observational (~1% in-window match) — we report
  *observed* engagement, not platform-wide totals."

---

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| WARNING "Jetstream rejected resume cursor" | cursor older than replay window; auto-resumed at live tip → **gap in data** | none needed — note the gap if it matters for analysis |
| `STORAGE_BACKEND=gcs requires GCS_BUCKET` | `.env` incomplete | set `GCS_BUCKET` + `gcloud auth application-default login` |
| `PermissionDenied` on upload | SA lacks bucket role | SA needs `roles/storage.objectAdmin` on the bucket |
| `PreconditionFailed` / `FileExistsError` | object already exists | **expected** — immutable writes; identical content is a no-op |
| Dashboard empty / "No usable posts" | retrieval window doesn't cover ingestion; or BigQuery query exceeded byte cap | increase lookback in sidebar; check `BQ_DASHBOARD_MAX_BYTES`; verify ingestion is running |
| Dashboard lag warning (> 5 min) | ingestion stopped or not loading to BigQuery | re-run `src.pipeline` + `src.warehouse load` |
| `invalid=` rising | malformed frames | check logs; usually harmless upstream noise |
| Low `posts` vs `like`/`repost` counts | normal — engagement dominates the firehose (~75% likes) | not a bug |

---

## 8. Verified results (real runs)

| Run | Events | Rate | Output |
|---|---|---|---|
| 2026-12-11 local, 4×20 s | 23 365 | ~390 ev/s | 2 606 posts, 22 010 engagement events |
| 2026-12-13 GCS, 2×20 s | 18 287 | ~388–547 ev/s | raw + Parquet confirmed in `gs://bluesky-analytics-srh` |
| 2026-12-14 BigQuery load 1 | — | — | `posts` 2 008, `engagement_events` 17 201 |
| 2026-12-14 load 2 (same files) | — | — | affected_rows 0 both tables — **idempotency proven** |
| 2026-12-14 incremental `--days 2` | — | — | `posts` 3 546, `engagement_events` 24 457 |

Sanity checks (2026-12-14): `posts` rows == distinct `post_uri`; 110
deleted, 927 replies, 43 with mentions; `engagement_events` rows ==
distinct `event_key`; `v_posts_current` 1 898, `v_engagement_net` 16 888.

---

## 9. Known limitations (be upfront — it builds credibility)

- **At-least-once delivery** — inclusive cursor redelivers the boundary
  event; dedup handles it. Exactly-once not claimed.
- **Engagement join ~1%** — most like/repost subjects predate the
  observation window; engagement-by-topic covers matched subjects only.
- **~87% of posts → `other`** — simple keyword/hashtag topic rules; the
  NLP layer (TF-IDF + NER trends) compensates analytically.
- **Stale cursor → HTTP 400** — auto-falls back to the live tip; events in
  the gap are lost.
- **Like/repost deletes** carry no subject URI — unlikes matchable only
  downstream.
- **Storage cost** — continuous ingestion exceeds BigQuery's 10 GB free
  tier within days; collect in bounded windows.
- **Concurrent loads** — fixed staging table name `_stg_<table>`; run one
  `src.warehouse load` at a time.
