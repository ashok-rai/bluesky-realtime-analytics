"""Transform raw Jetstream envelopes into posts / engagement Parquet.

Raw JSONL.gz files are the source of truth; this module derives two
tables with fixed pyarrow schemas:

- ``posts``: latest state per post URI (deletes mark ``is_deleted``).
- ``engagement_events``: likes, reposts, and replies (replies are derived
  from post creates so engagement metrics are uniform).
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
from datetime import date, datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from src.ingestion.jetstream_client import (
    DEFAULT_COLLECTIONS,
    ENGAGEMENT_COLLECTIONS,
    POST_COLLECTION,
    _parse_time,
    event_key,
    parse_event,
    record_uri,
    validate_event,
)

logger = logging.getLogger(__name__)

UTC = "UTC"

POSTS_SCHEMA = pa.schema(
    [
        ("post_uri", pa.string()),
        ("did", pa.string()),
        ("rkey", pa.string()),
        ("cid", pa.string()),
        ("seq", pa.int64()),
        ("operation", pa.string()),
        ("created_at", pa.timestamp("us", tz=UTC)),
        ("event_time", pa.timestamp("us", tz=UTC)),
        ("ingested_at", pa.timestamp("us", tz=UTC)),
        ("text", pa.string()),
        ("langs", pa.list_(pa.string())),
        ("hashtags", pa.list_(pa.string())),
        ("mentions", pa.list_(pa.string())),
        ("topics", pa.list_(pa.string())),
        ("is_reply", pa.bool_()),
        ("reply_parent_uri", pa.string()),
        ("reply_root_uri", pa.string()),
        ("is_deleted", pa.bool_()),
        ("deleted_at", pa.timestamp("us", tz=UTC)),
    ]
)

ENGAGEMENT_SCHEMA = pa.schema(
    [
        ("event_key", pa.string()),
        ("record_uri", pa.string()),
        ("engagement_type", pa.string()),
        ("operation", pa.string()),
        ("actor_did", pa.string()),
        ("subject_post_uri", pa.string()),
        ("seq", pa.int64()),
        ("event_time", pa.timestamp("us", tz=UTC)),
        ("ingested_at", pa.timestamp("us", tz=UTC)),
    ]
)

HASHTAG_RE = re.compile(r"#(\w+)")


def load_topic_rules(path: Path) -> dict[str, dict[str, list[str]]]:
    """Load ``config/topics.yaml`` and return its ``topics`` mapping."""
    with Path(path).open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    topics = data.get("topics")
    if not isinstance(topics, dict):
        raise ValueError(f"topic rules file {path} has no 'topics' mapping")
    return {t: {"hashtags": list(r.get("hashtags", [])), "keywords": list(r.get("keywords", []))}
            for t, r in topics.items()}


def extract_hashtags(record: dict[str, Any]) -> list[str]:
    """Union of facet tags and ``#word`` matches in text, lowercased, sorted."""
    tags: set[str] = set()
    for facet in record.get("facets") or []:
        if not isinstance(facet, dict):
            continue
        for feature in facet.get("features") or []:
            if isinstance(feature, dict) and feature.get("$type") == "app.bsky.richtext.facet#tag":
                tag = feature.get("tag")
                if isinstance(tag, str):
                    tags.add(tag.lower())
    text = record.get("text")
    if isinstance(text, str):
        tags.update(m.group(1).lower() for m in HASHTAG_RE.finditer(text))
    return sorted(tags)


def extract_mentions(record: dict[str, Any]) -> list[str]:
    """DIDs of mentioned accounts from ``app.bsky.richtext.facet#mention``
    facets, sorted unique.

    Mentions live only in facets — there is no canonical @handle form in the
    record, so we keep the resolved DID rather than parsing display text.
    """
    mentions: set[str] = set()
    for facet in record.get("facets") or []:
        if not isinstance(facet, dict):
            continue
        for feature in facet.get("features") or []:
            if isinstance(feature, dict) and feature.get("$type") == "app.bsky.richtext.facet#mention":
                did = feature.get("did")
                if isinstance(did, str):
                    mentions.add(did)
    return sorted(mentions)


@lru_cache(maxsize=16)
def _compiled_keywords(keywords: tuple[str, ...]) -> tuple[re.Pattern, ...]:
    """Whole-word/phrase keyword patterns, compiled once per rules set."""
    return tuple(
        re.compile(r"\b" + re.escape(kw) + r"\b", re.IGNORECASE) for kw in keywords
    )


def _rules_key(rules: dict[str, dict[str, list[str]]]) -> tuple:
    return tuple(
        (topic, tuple(r.get("hashtags", [])), tuple(r.get("keywords", [])))
        for topic, r in sorted(rules.items())
    )


@lru_cache(maxsize=8)
def _prepared_rules(key: tuple) -> tuple[tuple[str, frozenset, tuple[re.Pattern, ...]], ...]:
    return tuple(
        (topic, frozenset(h.lower() for h in hashtags), _compiled_keywords(keywords))
        for topic, hashtags, keywords in key
    )


def classify_topics(
    text: str | None,
    hashtags: list[str],
    rules: dict[str, dict[str, list[str]]],
) -> list[str]:
    """Match a post against the rules; returns sorted topics or ``["other"]``.

    A topic matches when any rule hashtag is in ``hashtags`` or any rule
    keyword appears in ``text`` as a whole word/phrase (case-insensitive).
    """
    tag_set = {h.lower() for h in hashtags}
    matched = []
    for topic, rule_tags, patterns in _prepared_rules(_rules_key(rules)):
        if rule_tags & tag_set:
            matched.append(topic)
            continue
        if text and any(p.search(text) for p in patterns):
            matched.append(topic)
    return sorted(matched) if matched else ["other"]


def _engagement_type(collection: str) -> str | None:
    return {"app.bsky.feed.like": "like", "app.bsky.feed.repost": "repost"}.get(collection)


def transform_events(
    envelopes: Iterable[dict[str, Any]],
    rules: dict[str, dict[str, list[str]]],
    ingested_at: datetime,
    stats: dict[str, int] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Transform envelopes into (posts, engagement) DataFrames.

    Invalid envelopes (``validate_event`` over the three collections) and
    non-commit payloads are skipped and counted. ``stats``, when given, is
    filled with input/invalid/per-type/duplicate counts.
    """
    posts_by_uri: dict[str, dict[str, Any]] = {}
    engagement_by_key: dict[str, dict[str, Any]] = {}
    counts = {
        "input": 0, "invalid": 0, "posts": 0, "post_updates": 0,
        "post_deletes": 0, "likes": 0, "reposts": 0, "replies": 0,
        "duplicates_removed": 0,
    }
    ingested = pd.Timestamp(ingested_at.astimezone(timezone.utc))

    for raw in envelopes:
        counts["input"] += 1
        if not isinstance(raw, dict) or not validate_event(raw, DEFAULT_COLLECTIONS):
            counts["invalid"] += 1
            continue
        parsed = parse_event(raw)
        if parsed.kind != "commit":
            counts["invalid"] += 1
            continue
        payload = raw["payload"]
        seq = payload["seq"]
        event_time = pd.Timestamp(_parse_time(payload["time"]))
        collection = payload["collection"]
        operation = payload["operation"]
        uri = record_uri(payload)
        record = payload.get("record") if isinstance(payload.get("record"), dict) else None

        if collection == POST_COLLECTION:
            row = {
                "post_uri": uri, "did": payload["did"], "rkey": payload["rkey"],
                "cid": payload.get("cid"), "seq": seq, "operation": operation,
                "created_at": None, "event_time": event_time, "ingested_at": ingested,
                "text": None, "langs": [], "hashtags": [], "mentions": [], "topics": [],
                "is_reply": False, "reply_parent_uri": None, "reply_root_uri": None,
                "is_deleted": False, "deleted_at": None,
            }
            if operation == "delete":
                row["is_deleted"] = True
                row["deleted_at"] = event_time
                counts["post_deletes"] += 1
            else:
                text = record.get("text") if isinstance(record.get("text"), str) else None
                row["text"] = text
                row["created_at"] = (
                    pd.Timestamp(t) if (t := _parse_time(record.get("createdAt"))) else None
                )
                langs = record.get("langs")
                row["langs"] = [str(l) for l in langs] if isinstance(langs, list) else []
                row["hashtags"] = extract_hashtags(record)
                row["mentions"] = extract_mentions(record)
                row["topics"] = classify_topics(text, row["hashtags"], rules)
                reply = record.get("reply")
                if isinstance(reply, dict):
                    parent = reply.get("parent") or {}
                    root = reply.get("root") or {}
                    row["is_reply"] = True
                    row["reply_parent_uri"] = parent.get("uri")
                    row["reply_root_uri"] = root.get("uri")
                counts["post_updates" if operation == "update" else "posts"] += 1
                # Replies are also engagement events (uniform metrics).
                if operation == "create" and row["is_reply"]:
                    engagement_by_key[event_key(payload) + "|reply"] = {
                        "event_key": event_key(payload) + "|reply",
                        "record_uri": uri,
                        "engagement_type": "reply",
                        "operation": operation,
                        "actor_did": payload["did"],
                        "subject_post_uri": row["reply_parent_uri"],
                        "seq": seq,
                        "event_time": event_time,
                        "ingested_at": ingested,
                    }
                    counts["replies"] += 1
            prev = posts_by_uri.get(uri)
            if prev is not None and prev["seq"] >= seq:
                counts["duplicates_removed"] += 1
            else:
                if prev is not None:
                    counts["duplicates_removed"] += 1
                posts_by_uri[uri] = row
        elif collection in ENGAGEMENT_COLLECTIONS:
            key = event_key(payload)
            subject = None
            if operation != "delete" and record is not None:
                s = record.get("subject")
                subject = s.get("uri") if isinstance(s, dict) else None
            eng_type = _engagement_type(collection)
            if key in engagement_by_key:
                counts["duplicates_removed"] += 1
            else:
                engagement_by_key[key] = {
                    "event_key": key,
                    "record_uri": uri,
                    "engagement_type": eng_type,
                    "operation": operation,
                    "actor_did": payload["did"],
                    "subject_post_uri": subject,
                    "seq": seq,
                    "event_time": event_time,
                    "ingested_at": ingested,
                }
                if eng_type in ("like", "repost"):
                    counts[eng_type + "s"] += 1

    posts_df = _to_frame(list(posts_by_uri.values()), POSTS_SCHEMA)
    engagement_df = _to_frame(list(engagement_by_key.values()), ENGAGEMENT_SCHEMA)
    if stats is not None:
        stats.update(counts)
    return posts_df, engagement_df


def _to_frame(rows: list[dict[str, Any]], schema: pa.Schema) -> pd.DataFrame:
    table = pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()
    return table.to_pandas()


def write_parquet(df: pd.DataFrame, schema: pa.Schema, path: Path) -> Path:
    """Write ``df`` as Parquet with the fixed ``schema`` (valid even when empty)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(table, path)
    return path


def _batch_partition_date(batch_id: str, events: list[dict[str, Any]]) -> date:
    """Partition date: batch_id prefix YYYYMMDDTHHMMSSZ, else min event_time."""
    try:
        return datetime.strptime(batch_id[:16], "%Y%m%dT%H%M%SZ").date()
    except ValueError:
        pass
    times = [
        t for e in events
        if isinstance(e.get("payload"), dict) and (t := _parse_time(e["payload"].get("time")))
    ]
    if times:
        return min(times).date()
    return datetime.now(timezone.utc).date()


def process_raw_batch(
    raw_path: Path,
    batch_id: str,
    out_base: Path,
    rules: dict[str, dict[str, list[str]]],
    ingested_at: datetime,
) -> dict[str, Any]:
    """Reprocess one raw JSONL.gz file into posts + engagement Parquet.

    Idempotent: reprocessing the same raw file produces identical rows;
    the derived parquet may be overwritten. Returns a stats dict.
    """
    from src.storage import processed_object_path, read_jsonl_gz  # local import: storage pulls no heavy deps

    events = read_jsonl_gz(Path(raw_path))
    stats: dict[str, Any] = {}
    posts_df, engagement_df = transform_events(events, rules, ingested_at, stats=stats)
    dt = _batch_partition_date(batch_id, events)

    outputs = {}
    for table, df, schema in (
        ("posts", posts_df, POSTS_SCHEMA),
        ("engagement_events", engagement_df, ENGAGEMENT_SCHEMA),
    ):
        rel = processed_object_path(table, dt, batch_id)
        target = Path(out_base) / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, suffix=".tmp")
        os.close(fd)
        try:
            write_parquet(df, schema, Path(tmp))
            os.replace(tmp, target)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        outputs[table] = str(target)

    stats.update({"batch_id": batch_id, "outputs": outputs})
    return stats
