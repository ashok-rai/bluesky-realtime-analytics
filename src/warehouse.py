"""BigQuery warehouse layer.

Stateless by design: processed Parquet objects in GCS are the source of
truth. Each ``load`` stages one batch of objects via ``load_table_from_uri``
(WRITE_TRUNCATE staging), then applies an idempotent ``MERGE`` into the
partitioned tables — safe to run repeatedly, from a laptop, Docker, or a
Cloud Run job. Nothing here holds state between invocations.

CLI::

    python -m src.warehouse setup
    python -m src.warehouse load [--date YYYY-MM-DD ... | --days N | --all]
                                 [--table posts|engagement_events|all]
    python -m src.warehouse status
"""

from __future__ import annotations

import argparse
import logging
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from string import Template
from typing import Any

from src.config import PROJECT_ROOT, Settings, load_settings
from src.logging_setup import configure_logging

logger = logging.getLogger(__name__)

SQL_DIR = PROJECT_ROOT / "sql"
TABLES = ("posts", "engagement_events")

BQ_TABLES = {
    "posts": "posts",
    "engagement_events": "engagement"
}

_DT_RE = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")


def render_sql(name: str, **params: str) -> str:
    """Render ``sql/<name>.sql`` substituting ``${param}`` placeholders."""
    template = Template((SQL_DIR / f"{name}.sql").read_text(encoding="utf-8"))
    return template.substitute(params)


def _require_cloud(settings: Settings) -> None:
    """Warehouse commands need both a GCP project and a GCS bucket."""
    if not settings.gcp_project or not settings.gcs_bucket:
        raise ValueError("warehouse commands require GCP_PROJECT and GCS_BUCKET")


def _job_config(settings: Settings):
    from google.cloud import bigquery

    return bigquery.QueryJobConfig(maximum_bytes_billed=settings.bq_max_bytes_billed)


def _bq_client(settings: Settings):
    from google.cloud import bigquery

    return bigquery.Client(project=settings.gcp_project, location=settings.bq_location)


def _gcs_client(settings: Settings):
    from google.cloud import storage

    return storage.Client(project=settings.gcp_project)


def setup_warehouse(settings: Settings, bq_client: Any = None) -> None:
    """Create the dataset (if needed), tables, and views."""
    from google.cloud import bigquery

    client = bq_client or _bq_client(settings)
    dataset = bigquery.Dataset(f"{settings.gcp_project}.{settings.bq_dataset}")
    dataset.location = settings.bq_location
    client.create_dataset(dataset, exists_ok=True)
    logger.info("Dataset %s ready in %s", dataset.dataset_id, settings.bq_location)
    for name in ("schemas", "views"):
        sql = render_sql(name, project=settings.gcp_project, dataset=settings.bq_dataset)
        client.query(sql, job_config=_job_config(settings),
                     location=settings.bq_location).result()
        logger.info("Applied sql/%s.sql", name)


def list_processed_uris(
    settings: Settings,
    table: str,
    day: date,
    gcs_client: Any = None,
) -> list[str]:
    """Return sorted gs:// URIs of processed parquet objects for ``day``."""
    client = gcs_client or _gcs_client(settings)
    prefix = f"processed/{table}/dt={day:%Y-%m-%d}/"
    uris = [
        f"gs://{settings.gcs_bucket}/{blob.name}"
        for blob in client.list_blobs(settings.gcs_bucket, prefix=prefix)
        if blob.name.endswith(".parquet")
    ]
    return sorted(uris)


def list_partition_dates(
    settings: Settings,
    table: str,
    gcs_client: Any = None,
) -> list[date]:
    """Return sorted unique partition dates present under processed/<table>/."""
    client = gcs_client or _gcs_client(settings)
    prefix = f"processed/{table}/"
    days = {
        date.fromisoformat(m.group(1))
        for blob in client.list_blobs(settings.gcs_bucket, prefix=prefix)
        if blob.name.endswith(".parquet")
        for m in [_DT_RE.search(blob.name)]
        if m
    }
    return sorted(days)


def resolve_days(
    dates: list[str] | None,
    days: int | None,
    all_: bool,
    settings: Settings,
    gcs_client: Any = None,
    today: date | None = None,
) -> list[date]:
    """Resolve the load CLI selectors into a list of partition dates.

    ``--date`` wins; ``--all`` unions the dates found in GCS for every
    table; otherwise the last ``days`` days (default 2) ending today.
    """
    if dates:
        return sorted(date.fromisoformat(d) for d in dates)
    if all_:
        out = {
            d for table in TABLES
            for d in list_partition_dates(settings, table, gcs_client)
        }
        return sorted(out)
    n = days if days is not None else 2
    today = today or datetime.now(timezone.utc).date()
    return sorted(today - timedelta(days=i) for i in range(n))


def load_table(
    settings: Settings,
    table: str,
    days: list[date],
    bq_client: Any = None,
    gcs_client: Any = None,
    uris: list[str] | None = None,
) -> dict[str, Any]:
    """Stage processed objects for ``days`` and MERGE them into ``table``.

    Returns a result dict with file/row counts and billed-bytes info.
    """
    from google.cloud import bigquery

    bq = bq_client or _bq_client(settings)
    gcs = gcs_client or _gcs_client(settings)

    if uris is None:
        uris = [
            uri
            for day in days
            for uri in list_processed_uris(
                settings, table, day, gcs
            )
        ]

    if not uris:
        logger.info(
            "No processed objects for %s over %s",
            table, days
        )

        return {
            "table": table,
            "files": 0,
            "staged_rows": 0,
            "affected_rows": 0
        }

    staging = f"_stg_{table}"
    staging_id = f"{settings.gcp_project}.{settings.bq_dataset}.{staging}"
    parquet_options = bigquery.ParquetOptions()
    # list<STRING> columns (hashtags, topics, ...) need LIST type inference.
    parquet_options.enable_list_inference = True
    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        parquet_options=parquet_options,
    )
    bq.load_table_from_uri(uris, staging_id, job_config=load_config,
                           location=settings.bq_location).result()
    logger.info("Staged %d file(s) into %s", len(uris), staging_id)

    try:
        staged_rows = bq.get_table(staging_id).num_rows
        if staged_rows == 0:
            return {
                "table": table,
                "files": len(uris),
                "staged_rows": 0,
                "affected_rows": 0
            }
        params = {
            "project": settings.gcp_project,
            "dataset": settings.bq_dataset,
            "staging": staging,
        }
        if table == "engagement_events":
            # The MERGE join range must cover staging event_times plus the
            # 1-day boundary buffers used for partition pruning.
            bounds = list(bq.query(
                "SELECT FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S+00',"
                " TIMESTAMP_SUB(MIN(event_time), INTERVAL 1 DAY)) AS lo,"
                " FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S+00',"
                " TIMESTAMP_ADD(MAX(event_time), INTERVAL 1 DAY)) AS hi"
                f" FROM `{staging_id}`",
                job_config=_job_config(settings),
                location=settings.bq_location,
            ).result())
            row = bounds[0]
            params["lo"] = row["lo"]
            params["hi"] = row["hi"]
        sql = render_sql(
            f"merge_{'posts' if table == 'posts' else 'engagement'}", **params)
        job = bq.query(sql, job_config=_job_config(settings),
                       location=settings.bq_location)
        job.result()  # wait; job stats are populated after completion
        affected = job.num_dml_affected_rows or 0
    finally:
        bq.delete_table(staging_id, not_found_ok=True)

    result = {
        "table": table,
        "files": len(uris),
        "staged_rows": staged_rows,
        "affected_rows": affected,
        "bytes_processed": job.total_bytes_processed,
    }
    logger.info("load_table %s: %s", table, result)
    return result


def warehouse_status(settings: Settings, bq_client: Any = None) -> list[dict[str, Any]]:
    """Row counts and time ranges for every warehouse table."""
    client = bq_client or _bq_client(settings)
    rows = []
    for table in TABLES:
        result = client.query(
            "SELECT"
            f" '{table}' AS table_name, COUNT(*) AS row_count,"
            " MIN(event_time) AS min_event_time,"
            " MAX(event_time) AS max_event_time,"
            " MAX(ingested_at) AS last_ingested_at"
            f" FROM `{settings.gcp_project}.{settings.bq_dataset}.{BQ_TABLES[table]}`"
                " WHERE event_time >= TIMESTAMP_SUB("
                "CURRENT_TIMESTAMP(), INTERVAL 7 DAY)",
            job_config=_job_config(settings),
            location=settings.bq_location,
        ).result()
        rows.extend(dict(r) for r in result)
    return rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="src.warehouse", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("setup", help="Create dataset, tables, and views")
    load = sub.add_parser("load", help="Stage processed objects and MERGE them")
    load.add_argument("--date", action="append", metavar="YYYY-MM-DD",
                      help="Partition date to load (repeatable)")
    load.add_argument("--days", type=int, default=None,
                      help="Load the last N days (default: 2)")
    load.add_argument("--all", dest="all_", action="store_true",
                      help="Load every partition date present in GCS")
    load.add_argument("--table", choices=list(TABLES) + ["all"], default="all")
    sub.add_parser("status", help="Show table row counts and time ranges")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    settings = load_settings()
    configure_logging(settings.log_level)
    _require_cloud(settings)

    if args.command == "setup":
        setup_warehouse(settings)
    elif args.command == "load":
        days = resolve_days(args.date, args.days, args.all_, settings)
        tables = TABLES if args.table == "all" else (args.table,)
        for table in tables:
            print(load_table(settings, table, days))
    elif args.command == "status":
        for row in warehouse_status(settings):
            print(row)


if __name__ == "__main__":
    main()
