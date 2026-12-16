import pandas as pd
import pytest

from src.analytics.activity import (
    author_activity,
    author_concentration,
    high_activity_accounts,
    filter_accounts
)


@pytest.fixture
def sample_posts():
    return pd.DataFrame({
        "post_uri": ["p1", "p2", "p3", "p4"],
        "did": ["A", "A", "A", "B"],
        "text": ["hello", "hello", "world", "test"],
        "is_historical": [True, False, False, False],
        "event_time": pd.date_range(
            "2026-12-15",
            periods=4,
            freq="min",
            tz="UTC"
        )
    })


def test_author_activity(sample_posts):
    result = author_activity(sample_posts)

    assert len(result) == 2
    assert result.iloc[0]["did"] == "A"
    assert result.iloc[0]["total_posts"] == 3


def test_repetition_rate(sample_posts):
    result = author_activity(sample_posts)

    assert result.iloc[0]["repetition_rate"] == pytest.approx(1/3)


def test_concentration(sample_posts):
    result = author_activity(sample_posts)

    assert author_concentration(result, 1) == 75


def test_high_activity(sample_posts):
    result = author_activity(sample_posts)
    flagged = high_activity_accounts(result, threshold=3)

    assert len(flagged) == 1
    assert flagged.iloc[0]["did"] == "A"


def test_filter_accounts(sample_posts):
    result = filter_accounts(sample_posts, ["A"])

    assert len(result) == 1
    assert result.iloc[0]["did"] == "B"