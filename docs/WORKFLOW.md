# Workflow & Operations Guide

Complete runbook for the Bluesky real-time analytics pipeline: setup,
daily operation, state/resume mechanics, demo procedure, troubleshooting,
and exam talking points.

- **Project:** Bluesky Real-Time Social Media Analytics
- **Question answered:** *How do trending topics and user engagement on
  Bluesky evolve over time?*
- **Stack:** Python 3.13 · `websockets`/`asyncio` · Jetstream v2 ·
  gzip JSONL + Parquet · GCS · BigQuery (next phase) · Streamlit (next)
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
    PQ --> BQ[(BigQuery — M5)]
    BQ --> ST[Streamlit — M7]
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

Verify: `pytest -q` → **45 tests, all offline** (GCS mocked).

### Cloud setup (GCS backend, already provisioned)

| Resource | Value |
|---|---|
| GCP project | `srh-cloud-data-arc` |
| Region | `europe-west3` (Frankfurt) |
| Bucket | `gs://bluesky-analytics-srh` — UBLA, public-access-prevention, STANDARD |
| Lifecycle | `raw/` objects auto-delete after 30 days |
| Service account | `bluesky-pipeline@srh-cloud-data-arc.iam.gserviceaccount.com` (`storage.objectAdmin` on the bucket only) |
| BigQuery dataset | `bluesky` (created; tables land in M5) |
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
  reconnects=0 dup=0 last_seq=28556840875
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
| Stale cursor (older than Jetstream replay window) | Server returns HTTP 400; worker retries politely but collects nothing → **manual reset applied; timestamp-cursor fallback is M8 TODO** | known limitation |
| Like/repost deletes | Carry no subject URI — matched downstream only | documented caveat |

---

## 6. Demo runbook (live, ~10 min)

**Goal:** show a real end-to-end run and prove reliability claims.

1. **Setup shot** — `cat .env`, `pytest -q` (45 passing), `ls state/`.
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
| `HTTP 400` on connect, `reconnects` climbing, 0 events | `cursor.json` seq older than Jetstream replay window | Delete/reset `state/cursor.json` (or set a timestamp cursor — M8 TODO) |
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
│   └── ingestion/
│       ├── jetstream_client.py # stream_events, backoff, dedup
│       └── batcher.py          # time/size micro-batches
├── data/raw/  data/processed/  # local outputs (processed/ has .gitkeep)
├── state/                      # cursor.json, batches.jsonl (gitignored)
├── tests/                      # 45 offline tests + fixtures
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

Milestone status and next steps: see `PROJECT_PLAN.md` (M1–M4 done,
M5 BigQuery load next).

---

## 10. Known limitations (be upfront — it builds credibility)

- **At-least-once delivery** — inclusive cursor redelivers the boundary event;
  dedup handles it. Exactly-once not claimed.
- **Engagement join ~1%** — most like/repost subjects predate the
  observation window; engagement-by-topic covers matched subjects only.
- **~87% of posts → `other`** — simple keyword/hashtag topic rules.
- **Stale cursor → HTTP 400** — replay window exceeded; manual reset done,
  timestamp-cursor fallback planned (M8).
- **Like/repost deletes** carry no subject URI — unlikes matchable only
  downstream.
- **BigQuery load/MERGE, views, dashboard, Docker, CI** — M5–M9.
