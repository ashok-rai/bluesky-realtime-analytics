import pandas as pd
from google.api_core.exceptions import Conflict
import re
from google.cloud import bigquery

from src.analytics.bigquery_loader import get_client
from src.analytics.bigquery_setup import (
    DATASET_ID,
    POSTS_SCHEMA,
    ENGAGEMENT_SCHEMA
)


class BigQueryWriter:

    def __init__(self):
        self.client = get_client()

    def write(self, df, table_name, schema, batch_id):
        if df.empty:
            return

        df = df.copy()

        df["dt"] = pd.to_datetime(
            df["event_time"], utc=True
        ).dt.date

        table_id = (
            f"{self.client.project}."
            f"{DATASET_ID}.{table_name}"
        )

        config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition="WRITE_APPEND"
        )

        safe_id = re.sub(
            r"[^a-zA-Z0-9_-]", "_", batch_id
        )

        job_id = f"{table_name}_{safe_id}"

        try:
            job = self.client.load_table_from_dataframe(
                df,
                table_id,
                job_config=config,
                location="EU",
                job_id=job_id
            )

        except Conflict:
            job = self.client.get_job(
                job_id,
                location="EU"
            )

        job.result()

        print(
            f"BigQuery: {job.output_rows} rows "
            f"written to {table_name}"
        )

    def write_posts(self, posts, batch_id):
        self.write(
            posts, "posts", POSTS_SCHEMA, batch_id
        )

    def write_engagement(self, engagement, batch_id):
        self.write(
            engagement,
            "engagement",
            ENGAGEMENT_SCHEMA,
            batch_id
        )

    def write_processed_batch(self, stats):
        batch_id = stats["batch_id"]
        outputs = stats["outputs"]

        posts = pd.read_parquet(
            outputs["posts"]
        )

        engagement = pd.read_parquet(
            outputs["engagement_events"]
        )

        self.write_posts(posts, batch_id)
        self.write_engagement(engagement, batch_id)