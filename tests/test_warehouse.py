"""Warehouse layer tests — MagicMock clients only, no GCP calls."""

import re
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.config import load_settings
from src.processing import ENGAGEMENT_SCHEMA, POSTS_SCHEMA
from src.warehouse import (
    TABLES,
    list_partition_dates,
    list_processed_uris,
    load_table,
    render_sql,
    resolve_days,
    setup_warehouse,
)


def settings():
    return load_settings({
        "GCP_PROJECT": "proj",
        "GCS_BUCKET": "bkt",
        "STORAGE_BACKEND": "gcs",
        "BQ_MAX_BYTES_BILLED": "1234567",
        "BQ_LOCATION": "europe-west3",
    })


# --- render_sql ------------------------------------------------------------

def test_render_sql_all_templates_substitute():
    for name, params in (
        ("schemas", {"project": "p", "dataset": "d"}),
        ("views", {"project": "p", "dataset": "d"}),
        ("merge_posts", {"project": "p", "dataset": "d", "staging": "_stg_posts"}),
        ("merge_engagement", {"project": "p", "dataset": "d", "staging": "_stg_e",
                              "lo": "2026-12-01 00:00:00+00", "hi": "2026-12-03 00:00:00+00"}),
    ):
        out = render_sql(name, **params)
        assert "${" not in out
        assert "p.d" in out or "proj" not in out  # params landed


def test_render_sql_missing_param_raises():
    with pytest.raises(KeyError):
        render_sql("merge_engagement", project="p", dataset="d", staging="s")


# --- DDL column order matches pyarrow schemas (INSERT ROW depends on it) ----

def _ddl_columns(sql: str, table: str) -> list[str]:
    block = re.search(
        rf"`\$\{{project\}}\.\$\{{dataset\}}\.{table}` \((.*?)\)\s*PARTITION",
        sql, re.S).group(1)
    cols = []
    for raw in block.split("\n"):
        for part in raw.split(","):
            part = part.strip()
            if not part:
                continue
            name = part.split()[0]
            if name.isidentifier() and name == name.lower() and name not in {
                    "not", "options"} and not name.startswith("OPTIONS"):
                cols.append(name)
    return cols


def test_ddl_column_order_matches_schemas():
    sql = (
        Path(__file__).resolve().parents[1]
        / "sql" / "schemas.sql"
    ).read_text()

    assert _ddl_columns(sql, "posts") == (
        POSTS_SCHEMA.names + ["dt"]
    )

    assert _ddl_columns(sql, "engagement") == (
        ENGAGEMENT_SCHEMA.names + ["dt"]
    )

# --- listing helpers --------------------------------------------------------

def _blob(name):
    b = MagicMock()
    b.name = name
    return b


def test_list_processed_uris_filters_and_sorts():
    gcs = MagicMock()
    gcs.list_blobs.return_value = [
        _blob("processed/posts/dt=2026-12-13/b.parquet"),
        _blob("processed/posts/dt=2026-12-13/a.parquet"),
        _blob("processed/posts/dt=2026-12-13/a.parquet.tmp"),
        _blob("processed/posts/dt=2026-12-13/readme.txt"),
    ]
    uris = list_processed_uris(settings(), "posts", date(2026, 12, 13), gcs)
    gcs.list_blobs.assert_called_once_with(
        "bkt", prefix="processed/posts/dt=2026-12-13/")
    assert uris == [
        "gs://bkt/processed/posts/dt=2026-12-13/a.parquet",
        "gs://bkt/processed/posts/dt=2026-12-13/b.parquet",
    ]


def test_list_partition_dates():
    gcs = MagicMock()
    gcs.list_blobs.return_value = [
        _blob("processed/posts/dt=2026-12-13/a.parquet"),
        _blob("processed/posts/dt=2026-12-12/b.parquet"),
        _blob("processed/posts/dt=2026-12-13/c.parquet.tmp"),
    ]
    assert list_partition_dates(settings(), "posts", gcs) == [
        date(2026, 12, 12), date(2026, 12, 13)]


# --- resolve_days -----------------------------------------------------------

def test_resolve_days_variants():
    s = settings()
    assert resolve_days(None, 2, False, s, today=date(2026, 12, 14)) == [
        date(2026, 12, 13), date(2026, 12, 14)]
    assert resolve_days(["2026-12-01"], 2, True, s) == [date(2026, 12, 1)]

    gcs = MagicMock()
    gcs.list_blobs.side_effect = [
        [_blob("processed/posts/dt=2026-12-10/a.parquet")],
        [_blob("processed/engagement_events/dt=2026-12-11/b.parquet")],
    ]
    assert resolve_days(None, None, True, s, gcs) == [
        date(2026, 12, 10), date(2026, 12, 11)]


# --- load_table -------------------------------------------------------------

def test_load_table_no_uris():
    gcs = MagicMock()
    gcs.list_blobs.return_value = []
    bq = MagicMock()
    out = load_table(settings(), "posts", [date(2026, 12, 13)], bq, gcs)
    assert out == {"table": "posts", "files": 0, "staged_rows": 0,
                   "affected_rows": 0}
    bq.load_table_from_uri.assert_not_called()


def _bq_with_table(num_rows=10, affected=5):
    bq = MagicMock()
    bq.get_table.return_value.num_rows = num_rows
    job = MagicMock()
    job.num_dml_affected_rows = affected
    job.total_bytes_processed = 42
    bq.query.return_value.result.return_value = []
    # query() returns the job used for the merge result
    def query(sql, **kw):
        if "MERGE" in sql:
            return job
        m = MagicMock()
        m.result.return_value = []
        return m
    bq.query.side_effect = query
    return bq, job


def test_load_table_posts_path():
    gcs = MagicMock()
    gcs.list_blobs.return_value = [_blob("processed/posts/dt=2026-12-13/a.parquet")]
    bq, job = _bq_with_table()
    s = settings()
    out = load_table(s, "posts", [date(2026, 12, 13)], bq, gcs)

    args, kw = bq.load_table_from_uri.call_args
    assert args[0] == ["gs://bkt/processed/posts/dt=2026-12-13/a.parquet"]
    assert args[1] == "proj.bluesky._stg_posts"
    cfg = kw["job_config"]
    assert cfg.source_format == "PARQUET"
    assert cfg.write_disposition == "WRITE_TRUNCATE"
    assert cfg.parquet_options.enable_list_inference is True
    assert kw["location"] == "europe-west3"

    merge_sql = bq.query.call_args_list[-1].args[0] if bq.query.call_args_list else ""
    merges = [c for c in bq.query.call_args_list if "MERGE" in c.args[0]]
    assert merges and "`proj.bluesky.posts`" in merges[0].args[0]
    assert merges[0].kwargs["job_config"].maximum_bytes_billed == 1234567
    bq.delete_table.assert_called_once_with("proj.bluesky._stg_posts", not_found_ok=True)
    assert out["files"] == 1 and out["affected_rows"] == 5
    assert out["staged_rows"] == 10 and out["bytes_processed"] == 42


def test_load_table_deletes_staging_even_on_merge_failure():
    gcs = MagicMock()
    gcs.list_blobs.return_value = [_blob("processed/posts/dt=2026-12-13/a.parquet")]
    bq = MagicMock()
    bq.get_table.return_value.num_rows = 1
    bq.query.side_effect = RuntimeError("merge boom")
    with pytest.raises(RuntimeError):
        load_table(settings(), "posts", [date(2026, 12, 13)], bq, gcs)
    bq.delete_table.assert_called_once()


def test_load_table_engagement_lo_hi():
    gcs = MagicMock()
    gcs.list_blobs.return_value = [
        _blob("processed/engagement_events/dt=2026-12-13/a.parquet")]
    bq = MagicMock()
    bq.get_table.return_value.num_rows = 7

    bounds_job = MagicMock()
    bounds_job.result.return_value = [
        {"lo": "2026-12-12 00:00:00.000000+00", "hi": "2026-12-14 00:00:00.000000+00"}]
    merge_job = MagicMock()
    merge_job.num_dml_affected_rows = 7
    merge_job.total_bytes_processed = 1
    bq.query.side_effect = lambda sql, **kw: merge_job if "MERGE" in sql else bounds_job

    out = load_table(settings(), "engagement_events", [date(2026, 12, 13)], bq, gcs)
    merges = [c for c in bq.query.call_args_list if "MERGE" in c.args[0]]
    assert merges, "merge query was not run"
    text = merges[0].args[0]
    assert "2026-12-12 00:00:00.000000+00" in text
    assert "2026-12-14 00:00:00.000000+00" in text
    assert out["affected_rows"] == 7


# --- setup_warehouse --------------------------------------------------------

def test_setup_warehouse():
    bq = MagicMock()
    setup_warehouse(settings(), bq)
    args, kw = bq.create_dataset.call_args
    dataset = args[0]
    assert dataset.dataset_id == "bluesky"
    assert dataset.location == "europe-west3"
    assert kw["exists_ok"] is True
    assert bq.query.call_count == 2  # schemas + views
