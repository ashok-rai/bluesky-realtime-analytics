
"""Pipeline worker: Jetstream -> Raw JSONL.gz -> Parquet -> GCS -> BigQuery.

Commands:
    python -m src.pipeline run [--duration SECONDS]
    python -m src.pipeline process --raw-file PATH
    python -m src.pipeline retry-failed
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from src.config import Settings, load_settings
from src.ingestion.batcher import BatchInfo, run_batches
from src.ingestion.jetstream_client import (
    IngestionMetrics,
    stream_events,
)
from src.logging_setup import configure_logging
from src.processing import load_topic_rules, process_raw_batch
from src.state import (
    append_manifest,
    latest_statuses,
    load_cursor,
    save_cursor,
)
from src.storage import (
    encode_jsonl_gz,
    raw_object_path,
    upload_to_gcs,
    write_local,
)
from src.warehouse import load_table


logger = logging.getLogger(__name__)


# --------------------------------------------------
# Batch statistics
# --------------------------------------------------

def _collection_counts(events: list[dict]) -> Counter:
    counts: Counter = Counter()

    for e in events:
        p = e.get("payload") if isinstance(e, dict) else None

        if isinstance(p, dict) and p.get("collection"):
            counts[p["collection"].rsplit(".", 1)[-1]] += 1

    return counts


# --------------------------------------------------
# BigQuery synchronization
# --------------------------------------------------

def sync_batch_to_warehouse(stats: dict, settings: Settings):
    """Load only the current processed batch into BigQuery."""

    for table, out in stats["outputs"].items():

        obj = Path(out).relative_to(
            settings.data_dir
        ).as_posix()

        uri = f"gs://{settings.gcs_bucket}/{obj}"

        result = load_table(
            settings,
            table,
            days=[],
            uris=[uri]
        )

        logger.info("Warehouse sync: %s", result)


# --------------------------------------------------
# Process and store one batch
# --------------------------------------------------

async def _handle_batch(
    events: list[dict],
    info: BatchInfo,
    settings: Settings,
    rules: dict,
    metrics: IngestionMetrics,
    raw_base: Path,
) -> None:

    """Persist raw data, process, upload and sync to BigQuery."""

    rel = raw_object_path(info.batch_id, info.start)

    try:
        # 1. Save raw events locally
        local_path = write_local(
            encode_jsonl_gz(events),
            rel,
            raw_base
        )

        append_manifest(
            settings.state_dir,
            {
                "batch_id": info.batch_id,
                "status": "raw_written",
                "count": info.count,
                "path": rel,
                "last_seq": info.last_seq,
            },
        )

        # 2. Update cursor after raw data is saved
        seqs = [
            p["seq"]
            for e in events
            if isinstance((p := e.get("payload")), dict)
            and isinstance(p.get("seq"), int)
        ]

        if seqs:
            save_cursor(settings.state_dir, max(seqs))

        # 3. Upload raw data to GCS
        if settings.storage_backend == "gcs":

            upload_to_gcs(
                local_path,
                settings.gcs_bucket,
                rel
            )

            append_manifest(
                settings.state_dir,
                {
                    "batch_id": info.batch_id,
                    "status": "raw_uploaded",
                }
            )

        # 4. Transform raw events into Parquet
        ingested_at = datetime.now(timezone.utc)

        stats = process_raw_batch(
            local_path,
            info.batch_id,
            settings.data_dir,
            rules,
            ingested_at
        )

        # 5. Upload processed Parquet to GCS
        if settings.storage_backend == "gcs":

            for table, out in stats["outputs"].items():

                obj = Path(out).relative_to(
                    settings.data_dir
                ).as_posix()

                upload_to_gcs(
                    Path(out),
                    settings.gcs_bucket,
                    obj,
                    overwrite=True
                )

            # 6. Synchronize this batch with BigQuery
            sync_batch_to_warehouse(stats, settings)

        # 7. Mark the batch as completed
        append_manifest(
            settings.state_dir,
            {
                "batch_id": info.batch_id,
                "status": "processed",
                "posts": stats["posts"],
                "likes": stats["likes"],
                "reposts": stats["reposts"],
                "replies": stats["replies"],
                "post_deletes": stats["post_deletes"],
                "invalid": stats["invalid"],
            },
        )

    except Exception as exc:

        logger.exception(
            "Batch %s failed: %s",
            info.batch_id,
            exc
        )

        append_manifest(
            settings.state_dir,
            {
                "batch_id": info.batch_id,
                "status": "failed",
                "error": str(exc),
                "path": rel,
                "count": info.count,
            },
        )

    finally:

        elapsed = max(
            (info.end - info.start).total_seconds(),
            1e-9
        )

        logger.info(
            "batch=%s events=%d rate=%.1f/s "
            "collections=%s invalid=%d reconnects=%d "
            "cursor_resets=%d dup=%d last_seq=%s",
            info.batch_id,
            info.count,
            info.count / elapsed,
            dict(_collection_counts(events)),
            metrics.invalid_json,
            metrics.reconnects,
            metrics.cursor_resets,
            metrics.duplicates_skipped,
            info.last_seq,
        )


# --------------------------------------------------
# Continuous ingestion worker
# --------------------------------------------------

async def _run(
    duration: float | None,
    settings: Settings
) -> int:

    rules = load_topic_rules(settings.topics_file)

    settings.state_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    raw_base = settings.data_dir
    metrics = IngestionMetrics()
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    # Graceful shutdown
    for sig in (signal.SIGINT, signal.SIGTERM):

        try:
            loop.add_signal_handler(
                sig,
                stop_event.set
            )

        except (NotImplementedError, RuntimeError):
            pass

    if duration is not None:
        loop.call_later(duration, stop_event.set)

    # Resume from saved checkpoint
    start_cursor = load_cursor(settings.state_dir)

    logger.info(
        "Starting pipeline: host=%s collections=%s "
        "backend=%s cursor=%s batch=%ss/%d",
        settings.jetstream_host,
        ",".join(settings.collections),
        settings.storage_backend,
        start_cursor,
        settings.batch_seconds,
        settings.batch_max_events,
    )

    stream = stream_events(
        settings.jetstream_host,
        settings.collections,
        start_cursor=start_cursor,
        stop_event=stop_event,
        metrics=metrics,
    )

    batches = await run_batches(
        stream,
        lambda ev, info: _handle_batch(
            ev,
            info,
            settings,
            rules,
            metrics,
            raw_base
        ),
        batch_seconds=settings.batch_seconds,
        batch_max_events=settings.batch_max_events,
        stop_event=stop_event,
    )

    logger.info(
        "Stopped after %d batches (received=%d)",
        batches,
        metrics.received
    )

    return batches


# --------------------------------------------------
# Manually reprocess a raw file
# --------------------------------------------------

def _cmd_process(
    raw_file: Path,
    settings: Settings
) -> None:

    batch_id = (
        raw_file.name
        .removesuffix(".jsonl.gz")
        .removesuffix(".jsonl")
    )

    rules = load_topic_rules(settings.topics_file)

    stats = process_raw_batch(
        raw_file,
        batch_id,
        settings.data_dir,
        rules,
        datetime.now(timezone.utc)
    )

    logger.info(
        "Reprocessed %s: %s",
        raw_file,
        {
            k: v
            for k, v in stats.items()
            if k != "outputs"
        }
    )

    for table, path in stats["outputs"].items():

        print(f"{table}: {path}")

        if settings.storage_backend == "gcs":

            obj = Path(path).relative_to(
                settings.data_dir
            ).as_posix()

            upload_to_gcs(
                Path(path),
                settings.gcs_bucket,
                obj,
                overwrite=True
            )

    if settings.storage_backend == "gcs":
        sync_batch_to_warehouse(stats, settings)


# --------------------------------------------------
# Retry failed batches
# --------------------------------------------------

def _cmd_retry_failed(settings: Settings) -> int:

    """Reprocess and synchronize failed batches."""

    rules = load_topic_rules(settings.topics_file)

    retried = 0

    for batch_id, record in latest_statuses(
        settings.state_dir
    ).items():

        if record.get("status") != "failed":
            continue

        rel = record.get("path")

        if not rel:

            logger.warning(
                "Batch %s failed but has no raw path; skipping",
                batch_id
            )

            continue

        local_path = settings.data_dir / rel

        if not local_path.exists():

            logger.warning(
                "Raw file missing for failed batch %s: %s",
                batch_id,
                local_path
            )

            continue

        try:
            # Upload raw file
            if settings.storage_backend == "gcs":

                upload_to_gcs(
                    local_path,
                    settings.gcs_bucket,
                    rel
                )

            # Reprocess raw events
            stats = process_raw_batch(
                local_path,
                batch_id,
                settings.data_dir,
                rules,
                datetime.now(timezone.utc)
            )

            # Upload processed files
            if settings.storage_backend == "gcs":

                for out in stats["outputs"].values():

                    obj = Path(out).relative_to(
                        settings.data_dir
                    ).as_posix()

                    upload_to_gcs(
                        Path(out),
                        settings.gcs_bucket,
                        obj,
                        overwrite=True
                    )

                # Retry BigQuery synchronization
                sync_batch_to_warehouse(stats, settings)

            # Mark as processed
            append_manifest(
                settings.state_dir,
                {
                    "batch_id": batch_id,
                    "status": "processed",
                    "posts": stats["posts"],
                    "likes": stats["likes"],
                    "reposts": stats["reposts"],
                    "replies": stats["replies"],
                    "post_deletes": stats["post_deletes"],
                    "invalid": stats["invalid"],
                }
            )

            retried += 1

            logger.info(
                "Retried batch %s -> processed",
                batch_id
            )

        except Exception as exc:

            logger.exception(
                "Retry of %s failed: %s",
                batch_id,
                exc
            )

            append_manifest(
                settings.state_dir,
                {
                    "batch_id": batch_id,
                    "status": "failed",
                    "error": str(exc),
                    "path": rel,
                }
            )

    logger.info(
        "retry-failed: %d batch(es) reprocessed",
        retried
    )

    return retried


# --------------------------------------------------
# Command-line interface
# --------------------------------------------------

def parse_args() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        prog="src.pipeline",
        description=__doc__
    )

    sub = parser.add_subparsers(
        dest="command",
        required=True
    )

    run = sub.add_parser(
        "run",
        help="Run the ingestion worker"
    )

    run.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Stop after N seconds"
    )

    proc = sub.add_parser(
        "process",
        help="Reprocess one raw JSONL.gz file"
    )

    proc.add_argument(
        "--raw-file",
        type=Path,
        required=True
    )

    sub.add_parser(
        "retry-failed",
        help="Reprocess failed batches"
    )

    return parser.parse_args()


# --------------------------------------------------
# Entry point
# --------------------------------------------------

def main() -> None:

    args = parse_args()
    settings = load_settings()

    configure_logging(settings.log_level)

    if args.command == "run":
        asyncio.run(_run(args.duration, settings))

    elif args.command == "process":
        _cmd_process(args.raw_file, settings)

    elif args.command == "retry-failed":
        _cmd_retry_failed(settings)


if __name__ == "__main__":
    main()
