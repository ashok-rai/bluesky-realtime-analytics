"""Transform raw fixture events into posts/engagement DataFrames."""

import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src.processing import (
    ENGAGEMENT_SCHEMA,
    POSTS_SCHEMA,
    classify_topics,
    extract_hashtags,
    load_topic_rules,
    process_raw_batch,
    transform_events,
    write_parquet,
)
from src.storage import encode_jsonl_gz

FIXTURE = Path(__file__).parent / "fixtures" / "sample_events.jsonl"
TOPICS = Path(__file__).resolve().parents[1] / "config" / "topics.yaml"
INGESTED = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)


def load_fixture():
    events = []
    for line in FIXTURE.read_text().splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            pass  # malformed line by design
    return events


@pytest.fixture(scope="module")
def rules():
    return load_topic_rules(TOPICS)


def test_load_topic_rules(rules):
    assert "politics" in rules and "tech_ai" in rules
    assert "keywords" in rules["tech_ai"]


def test_extract_hashtags():
    record = {"text": "Loving #Python today",
              "facets": [{"features": [
                  {"$type": "app.bsky.richtext.facet#tag", "tag": "Bluesky"}]}]}
    assert extract_hashtags(record) == ["bluesky", "python"]


def test_classify_topics(rules):
    assert classify_topics("I love python", [], rules) == ["tech_ai"]
    assert classify_topics(None, ["nfl"], rules) == ["sports"]
    assert classify_topics("nothing relevant", [], rules) == ["other"]
    # whole word: "ai" must not match inside "said"
    assert classify_topics("he said it", [], rules) == ["other"]


def test_transform_fixture(rules):
    posts, eng = transform_events(load_fixture(), rules, INGESTED)
    # posts: p1 (update wins, seq 103), p2 reply, p3 delete
    assert len(posts) == 3
    p1 = posts[posts.rkey == "p1"].iloc[0]
    assert p1.seq == 103 and p1.operation == "update"
    assert p1.hashtags == ["python"] and "tech_ai" in p1.topics
    p2 = posts[posts.rkey == "p2"].iloc[0]
    assert p2.is_reply and p2.reply_parent_uri.startswith("at://")
    p3 = posts[posts.rkey == "p3"].iloc[0]
    assert p3.is_deleted and p3.deleted_at == p3.event_time
    import pandas as pd
    assert pd.isna(p3.text) and list(p3.topics) == []
    # engagement: like create, like delete, repost create, reply derived
    assert len(eng) == 4
    types = sorted(eng.engagement_type)
    assert types == ["like", "like", "reply", "repost"]
    like_del = eng[(eng.engagement_type == "like") & (eng.operation == "delete")].iloc[0]
    import pandas as _pd
    assert _pd.isna(like_del.subject_post_uri)
    reply = eng[eng.engagement_type == "reply"].iloc[0]
    assert reply.event_key.endswith("|reply")
    assert reply.subject_post_uri == "at://did:plc:other/app.bsky.feed.post/xyz"


def test_schema_equality(rules):
    posts, eng = transform_events(load_fixture(), rules, INGESTED)
    import pyarrow as pa
    assert pa.Table.from_pandas(posts, schema=POSTS_SCHEMA, preserve_index=False).schema == POSTS_SCHEMA
    assert pa.Table.from_pandas(eng, schema=ENGAGEMENT_SCHEMA, preserve_index=False).schema == ENGAGEMENT_SCHEMA
    assert str(POSTS_SCHEMA.field("event_time").type) == "timestamp[us, tz=UTC]"


def test_write_parquet_empty(tmp_path):
    import pandas as pd
    df = pd.DataFrame(columns=[f.name for f in POSTS_SCHEMA])
    path = write_parquet(df, POSTS_SCHEMA, tmp_path / "e.parquet")
    assert pq.read_table(path).schema == POSTS_SCHEMA
    assert pq.read_table(path).num_rows == 0


def test_process_raw_batch_and_reprocess(tmp_path, rules):
    raw = tmp_path / "raw.jsonl.gz"
    raw.write_bytes(encode_jsonl_gz(load_fixture()))
    stats1 = process_raw_batch(raw, "20261201T100000Z-101-107", tmp_path / "out", rules, INGESTED)
    assert stats1["input"] == 8 and stats1["posts"] == 3 and stats1["post_updates"] == 1
    assert stats1["post_deletes"] == 1 and stats1["likes"] == 2 and stats1["reposts"] == 1
    assert stats1["replies"] == 1 and stats1["duplicates_removed"] >= 1
    p = stats1["outputs"]["posts"]
    assert "dt=2026-12-01" in p
    # identical reprocessing
    posts_bytes = Path(p).read_bytes()
    stats2 = process_raw_batch(raw, "20261201T100000Z-101-107", tmp_path / "out", rules, INGESTED)
    assert Path(stats2["outputs"]["posts"]).read_bytes() == posts_bytes


def test_extract_mentions():
    from src.processing import extract_mentions
    record = {
        "text": "hi @alice",
        "facets": [
            {"features": [
                {"$type": "app.bsky.richtext.facet#mention", "did": "did:plc:alice"},
                {"$type": "app.bsky.richtext.facet#mention", "did": "did:plc:alice"},
                {"$type": "app.bsky.richtext.facet#tag", "tag": "x"},
                {"$type": "app.bsky.richtext.facet#mention"},
            ]}
        ],
    }
    assert extract_mentions(record) == ["did:plc:alice"]
    assert extract_mentions({}) == []
    assert extract_mentions({"facets": "not-a-list"}) == []


def test_mentions_in_posts_output(rules):
    posts, _ = transform_events(load_fixture(), rules, INGESTED)
    assert "mentions" in posts.columns
    # p1's seq-101 create carries a mention facet, but the seq-103 update
    # (no facets) wins as the latest state per post URI
    row = posts[posts.rkey == "p1"].iloc[0]
    assert list(row["mentions"]) == []
