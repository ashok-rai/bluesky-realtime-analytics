import os
import pandas as pd
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

load_dotenv()

DATASET_ID = os.getenv("DATASET_ID") or os.getenv("BQ_DATASET") or "bluesky_analytics"
BQ_LOCATION = os.getenv("BQ_LOCATION")
ENGAGEMENT_TABLE = os.getenv("BQ_ENGAGEMENT_TABLE")


def get_client():
    project = os.getenv("GCP_PROJECT") or None
    return bigquery.Client(project=project)


def _resolve_location(client):
    if BQ_LOCATION:
        return BQ_LOCATION
    dataset = client.get_dataset(f"{client.project}.{DATASET_ID}")
    return dataset.location or "EU"


def _resolve_engagement_table(client):
    if ENGAGEMENT_TABLE:
        return ENGAGEMENT_TABLE
    for candidate in ("engagement_events", "engagement"):
        try:
            client.get_table(f"{client.project}.{DATASET_ID}.{candidate}")
            return candidate
        except NotFound:
            continue
    return "engagement"


def load_table(client, table_name, start_time, end_time, location=None):
    table_id = f"{client.project}.{DATASET_ID}.{table_name}"
    query_location = location or _resolve_location(client)

    query = f"""
        SELECT *
        FROM `{table_id}`
        WHERE event_time >= @start_time
          AND event_time < @end_time
        ORDER BY event_time
    """

    config = bigquery.QueryJobConfig(
        # maximum_bytes_billed=250 * 1024 * 1024,
        maximum_bytes_billed=int(os.getenv("BQ_DASHBOARD_MAX_BYTES", 1024 * 1024 * 1024)),
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "start_time", "TIMESTAMP", start_time
            ),
            bigquery.ScalarQueryParameter(
                "end_time", "TIMESTAMP", end_time
            )
        ]
    )

    job = client.query(
        query,
        job_config=config,
        location=query_location
    )

    df = job.to_dataframe(
        create_bqstorage_client=False
    )

    print(f"{table_name}: {len(df)} rows loaded")
    print(f"Bytes billed: {job.total_bytes_billed}")

    return df


def load_bigquery_data(start_time, end_time):
    client = get_client()
    location = _resolve_location(client)
    engagement_table = _resolve_engagement_table(client)

    start_time = pd.to_datetime(
        start_time, utc=True
    ).to_pydatetime()

    end_time = pd.to_datetime(
        end_time, utc=True
    ).to_pydatetime()

    posts = load_table(
        client, "posts", start_time, end_time, location=location
    )

    engagement = load_table(
        client, engagement_table, start_time, end_time, location=location
    )

    return posts, engagement


if __name__ == "__main__":
    posts, engagement = load_bigquery_data(
        start_time="2026-12-15 00:00:00",
        end_time="2026-12-16 00:00:00"
    )

    print(posts.dtypes)
    print(engagement.dtypes)