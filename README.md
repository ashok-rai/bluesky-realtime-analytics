# Bluesky Real-Time Social Media Analytics

Academic/portfolio project: an end-to-end cloud data pipeline that answers
**"How do trending topics and user engagement on Bluesky evolve over time?"**

NB01 (this milestone) builds the local development foundation: a reproducible
Python environment and a working connection to the Bluesky Jetstream v2
firehose that collects live `app.bsky.feed.post` commit events into JSONL.

Later phases will land the data in Google Cloud Storage, model it in
BigQuery, analyse it with SQL, and visualise it in a Streamlit dashboard.

## Analytical objectives

1. **Topic volume** — posts per topic over time.
2. **Engagement** — likes, reposts and replies.
3. **Activity patterns** — posting peaks by hour and day.

## Target architecture

```mermaid
flowchart LR
    JS[Bluesky Jetstream<br/>WebSocket firehose] --> ING[Python asyncio<br/>ingestion client]
    ING --> PROC[Python processing<br/>pandas / pyarrow]
    PROC --> GCS[(Google Cloud Storage<br/>raw JSONL / Parquet)]
    GCS --> BQ[(BigQuery)]
    BQ --> SQL[SQL analytics]
    SQL --> ST[Streamlit dashboard]
```

Only the Jetstream → Python ingestion stage is implemented in NB01.
The cloud stages are documented in
[docs/project_architecture.md](docs/project_architecture.md) as future work.

## Technology stack

| Layer | Technology |
|---|---|
| Language | Python 3.11+ |
| Streaming | `websockets` + `asyncio` (Jetstream v2, subprotocol `xrpc.v1.json`) |
| Storage format | JSONL (raw), Parquet planned |
| Dataframes | pandas, pyarrow |
| Notebooks | JupyterLab (`ipykernel`) |
| Testing | pytest |
| Config | python-dotenv |
| Cloud (later) | GCS, BigQuery, Cloud Run |

## Project structure

```
bluesky-realtime-analytics/
├── notebooks/
│   └── NB01_environment_setup.ipynb
├── src/
│   └── ingestion/
│       ├── __init__.py
│       └── jetstream_client.py
├── data/
│   ├── raw/            # bluesky_events.jsonl (gitignored)
│   └── processed/
├── logs/
├── tests/
│   └── test_jetstream.py
├── docs/
│   └── project_architecture.md
├── .env.example
├── .gitignore
├── requirements.txt
├── README.md
└── main.py
```

## Installation

### macOS / Linux

```bash
cd bluesky-realtime-analytics
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python -m ipykernel install --user --name bluesky-analytics \
    --display-name "Python (Bluesky Analytics)"
```

### Windows (PowerShell)

```powershell
cd bluesky-realtime-analytics
py -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m ipykernel install --user --name bluesky-analytics `
    --display-name "Python (Bluesky Analytics)"
```

All commands run from the project root. Copy `.env.example` to `.env` if you
want to override the default Jetstream host — no credentials are needed.

## Usage

### NB01 notebook

```bash
jupyter lab
# open notebooks/NB01_environment_setup.ipynb
# select kernel: "Python (Bluesky Analytics)"
```

### Command-line collector

```bash
python main.py --duration 60 --max-events 100
```

Appends raw event envelopes to `data/raw/bluesky_events.jsonl` and prints
collection statistics. Stops at whichever limit is hit first.

### Tests

```bash
pytest tests/ -v
```

All tests are offline; no live Bluesky connection is required.

## Example output

```
=== Collection statistics ===
         total: 100
        create: 99
        update: 1
        delete: 0
    other_kind: 0
       invalid: 0
  missing_text: 4
       written: 100
```

(`update`/`delete` counts are typically low — deletes are rare and updates
of `app.bsky.feed.post` records are uncommon.)

## Known limitations

- **At-least-once delivery**: Jetstream may redeliver events after a
  reconnect (cursor resume is inclusive). Downstream processing must be
  idempotent — key on the record's `at://` URI and `seq`. NB01 does not
  deduplicate.
- Only `app.bsky.feed.post` commit events are collected; likes/reposts
  (engagement) arrive in later milestones.
- Raw JSONL append only — no schema enforcement, compaction, or Parquet yet.
- Reconnects are bounded (3 attempts, linear backoff); there is no
  cursor-based resume across restarts yet.
- Google Cloud is not configured in NB01.

## Roadmap

| Notebook | Scope |
|---|---|
| **NB01** | Environment + first Jetstream connection (this repo state) |
| NB02 | Event exploration & data schema design |
| NB03 | Processing → Parquet → GCS ingestion |
| NB04 | BigQuery modelling + SQL analytics |
| NB05 | Streamlit dashboard + Cloud Run deployment |

See [docs/project_architecture.md](docs/project_architecture.md) for details.
