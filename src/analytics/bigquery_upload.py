import pandas as pd
from google.cloud import bigquery

from src.analytics.data_loader import load_data
from src.analytics.bigquery_loader import get_client
from src.analytics.bigquery_setup import (
    DATASET_ID,
    POSTS_SCHEMA,
    ENGAGEMENT_SCHEMA
)


def upload_dataframe(client, df, name, schema):
    df = df.copy()

    df["dt"] = pd.to_datetime(
        df["dt"].astype(str)
    ).dt.date

    table_id = f"{client.project}.{DATASET_ID}.{name}"

    config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_EMPTY
    )

    job = client.load_table_from_dataframe(
        df,
        table_id,
        job_config=config,
        location="EU"
    )

    job.result()

    print(f"Uploaded {job.output_rows} rows to {name}")


if __name__ == "__main__":
    client = get_client()

    posts, engagement = load_data("data_fresh")

    upload_dataframe(
        client, posts, "posts", POSTS_SCHEMA
    )

    upload_dataframe(
        client, engagement, "engagement", ENGAGEMENT_SCHEMA
    )