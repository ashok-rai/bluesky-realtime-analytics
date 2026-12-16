import pytest

from src.analytics.data_loader import (
    load_data,
    clean_posts,
    clean_engagement
)


@pytest.fixture(scope="module")
def datasets():
    return load_data("data_fresh")


def test_load_data(datasets):
    posts, engagement = datasets

    assert not posts.empty
    assert not engagement.empty


def test_clean_posts(datasets):
    posts, _ = datasets
    cleaned = clean_posts(posts)

    assert len(cleaned) <= len(posts)
    assert cleaned["post_uri"].is_unique
    assert not cleaned["is_deleted"].any()


def test_clean_engagement(datasets):
    _, engagement = datasets
    cleaned = clean_engagement(engagement)

    assert len(cleaned) <= len(engagement)
    assert cleaned["event_key"].is_unique


def test_timestamps(datasets):
    posts, _ = datasets
    cleaned = clean_posts(posts)

    for col in ["created_at", "event_time", "ingested_at"]:
        assert str(cleaned[col].dt.tz) == "UTC"


def test_analytics_summary(datasets):
    posts, engagement = datasets

    cleaned_posts = clean_posts(posts)
    cleaned_engagement = clean_engagement(engagement)

    print("\nPosts before:", len(posts))
    print("Posts after:", len(cleaned_posts))

    print("\nEngagement before:", len(engagement))
    print("Engagement after:", len(cleaned_engagement))

    print("\nHistorical posts:")
    print(cleaned_posts["is_historical"].value_counts())

    print("\nIngestion delay:")
    print(
        cleaned_posts["ingestion_delay_seconds"].describe()
    )

    assert not cleaned_posts.empty