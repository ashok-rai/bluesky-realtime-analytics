import pandas as pd
import pytest

from src.analytics.engagement import (
    matching_coverage,
    resolve_engagement,
    engagement_per_post,
    engagement_score
)


@pytest.fixture
def sample_posts():
    return pd.DataFrame({
        "post_uri": ["p1", "p2"],
        "text": ["Artificial intelligence", "Football"]
    })


@pytest.fixture
def sample_engagement():
    return pd.DataFrame({
        "record_uri": ["r1", "r2", "r3", "r4", "r4"],
        "subject_post_uri": ["p1", "p1", "p2", "p1", None],
        "engagement_type": [
            "like", "repost", "like", "like", "like"
        ],
        "operation": [
            "create", "create", "create", "create", "delete"
        ],
        "seq": [1, 2, 3, 4, 5],
        "event_time": pd.date_range(
            "2026-12-15",
            periods=5,
            freq="s",
            tz="UTC"
        )
    })


def test_matching_coverage(sample_posts, sample_engagement):
    result = matching_coverage(
        sample_posts, sample_engagement
    )

    assert result["coverage_pct"].eq(100).all()


def test_resolve_engagement(sample_engagement):
    result = resolve_engagement(sample_engagement)

    assert len(result) == 3
    assert "r4" not in result["record_uri"].values


def test_engagement_per_post(sample_posts, sample_engagement):
    result = engagement_per_post(
        sample_posts, sample_engagement
    )

    p1 = result.set_index("post_uri").loc["p1"]

    assert p1["like"] == 1
    assert p1["repost"] == 1
    assert p1["total_engagement"] == 2


def test_engagement_score(sample_posts, sample_engagement):
    result = engagement_per_post(
        sample_posts, sample_engagement
    )

    ranked = engagement_score(result)

    assert ranked.iloc[0]["post_uri"] == "p1"
    assert ranked.iloc[0]["engagement_score"] == 3