from google.cloud import bigquery
from src.analytics.bigquery_loader import get_client
import os
from dotenv import load_dotenv
 
load_dotenv()
 
DATASET_ID = os.getenv("DATASET_ID")
# DATASET_ID = "bluesky_analytics"

F = bigquery.SchemaField

POSTS_SCHEMA = [
    F("post_uri", "STRING"),
    F("did", "STRING"),
    F("rkey", "STRING"),
    F("cid", "STRING"),
    F("seq", "INTEGER"),
    F("operation", "STRING"),
    F("created_at", "TIMESTAMP"),
    F("event_time", "TIMESTAMP"),
    F("ingested_at", "TIMESTAMP"),
    F("text", "STRING"),
    F("langs", "STRING", mode="REPEATED"),
    F("hashtags", "STRING", mode="REPEATED"),
    F("mentions", "STRING", mode="REPEATED"),
    F("topics", "STRING", mode="REPEATED"),
    F("is_reply", "BOOLEAN"),
    F("reply_parent_uri", "STRING"),
    F("reply_root_uri", "STRING"),
    F("is_deleted", "BOOLEAN"),
    F("deleted_at", "TIMESTAMP"),
    F("dt", "DATE"),
]

ENGAGEMENT_SCHEMA = [
    F("event_key", "STRING"),
    F("record_uri", "STRING"),
    F("engagement_type", "STRING"),
    F("operation", "STRING"),
    F("actor_did", "STRING"),
    F("subject_post_uri", "STRING"),
    F("seq", "INTEGER"),
    F("event_time", "TIMESTAMP"),
    F("ingested_at", "TIMESTAMP"),
    F("dt", "DATE"),
]


def create_table(client, name, schema, clustering):
    table_id = f"{client.project}.{DATASET_ID}.{name}"

    table = bigquery.Table(table_id, schema=schema)

    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="event_time",
        expiration_ms=7 * 24 * 60 * 60 * 1000
    )

    table.require_partition_filter = True
    table.clustering_fields = clustering

    table = client.create_table(table, exists_ok=True)

    print(f"Table ready: {table.full_table_id}")


if __name__ == "__main__":
    client = get_client()

    create_table(
        client,
        "posts",
        POSTS_SCHEMA,
        ["post_uri", "did"]
    )

    create_table(
        client,
        "engagement",
        ENGAGEMENT_SCHEMA,
        ["subject_post_uri", "engagement_type"]
    )