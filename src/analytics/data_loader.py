from pathlib import Path
import pandas as pd

def load_data(data_dir="data_fresh"):
    path = Path(data_dir) / "processed"

    posts = pd.read_parquet(path / "posts")
    engagement = pd.read_parquet(
        path / "engagement_events"
    )

    return posts, engagement

def clean_posts(posts):
    posts = posts.copy()

    for col in ["created_at", "event_time", "ingested_at"]:
        posts[col] = pd.to_datetime(posts[col], utc=True)

    posts = posts.drop_duplicates(
        subset=["post_uri", "seq"]
    )

    # Keep the latest version of each post
    posts = posts.sort_values("seq")
    posts = posts.drop_duplicates(
        subset="post_uri", keep="last"
    )

    # Exclude deleted posts
    posts = posts[~posts["is_deleted"]].copy()

    # Data freshness
    posts["ingestion_delay_seconds"] = (
        posts["ingested_at"] - posts["event_time"]
    ).dt.total_seconds()

    # Age of the post when the event occurred
    posts["post_age_seconds"] = (
        posts["event_time"] - posts["created_at"]
    ).dt.total_seconds()

    posts["is_historical"] = (
        posts["post_age_seconds"] > 3600
    )

    return posts.reset_index(drop=True)

def clean_engagement(engagement):
    engagement = engagement.copy()

    for col in ["event_time", "ingested_at"]:
        engagement[col] = pd.to_datetime(
            engagement[col], utc=True
        )

    engagement = engagement.drop_duplicates(
        subset="event_key"
    )

    return engagement.reset_index(drop=True)