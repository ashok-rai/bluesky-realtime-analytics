import pandas as pd
from google.cloud import bigquery

DATASET_ID = "bluesky_analytics"


def get_client():
    return bigquery.Client()


def load_table(client, table_name, start_time, end_time):
    table_id = f"{client.project}.{DATASET_ID}.{table_name}"

    query = f"""
        SELECT *
        FROM `{table_id}`
        WHERE event_time >= @start_time
          AND event_time < @end_time
        ORDER BY event_time
    """

    config = bigquery.QueryJobConfig(
        maximum_bytes_billed=100 * 1024 * 1024,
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
        location="EU"
    )

    df = job.to_dataframe(
        create_bqstorage_client=False
    )

    print(f"{table_name}: {len(df)} rows loaded")
    print(f"Bytes billed: {job.total_bytes_billed}")

    return df


def load_bigquery_data(start_time, end_time):
    client = get_client()

    start_time = pd.to_datetime(
        start_time, utc=True
    ).to_pydatetime()

    end_time = pd.to_datetime(
        end_time, utc=True
    ).to_pydatetime()

    posts = load_table(
        client, "posts", start_time, end_time
    )

    engagement = load_table(
        client, "engagement", start_time, end_time
    )

    return posts, engagement


if __name__ == "__main__":
    posts, engagement = load_bigquery_data(
        start_time="2026-12-15 00:00:00",
        end_time="2026-12-16 00:00:00"
    )

    print(posts.dtypes)
    print(engagement.dtypes)