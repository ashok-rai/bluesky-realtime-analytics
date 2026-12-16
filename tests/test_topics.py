import pandas as pd
import pytest

from src.analytics.topics import (
    trending_hashtags,
    filter_language,
    trending_keywords
)


@pytest.fixture
def sample_posts():
    return pd.DataFrame({
        "post_uri": ["p1", "p2", "p3", "p4"],
        "did": ["A", "A", "B", "C"],
        "hashtags": [
            ["ai", "tech"],
            ["ai"],
            ["ai", "science"],
            ["music"]
        ],
        "langs": [
            ["en"], ["en-US"], ["en"], ["de"]
        ],
        "text": [
            "Artificial intelligence development",
            "Artificial intelligence research",
            "Artificial intelligence applications",
            "Music festival Berlin"
        ]
    })

def test_preprocess_text():
    from src.analytics.topics import preprocess_text

    result = preprocess_text(
        "AI research! https://example.com @user"
    )

    assert result == "ai research"

def test_trending_hashtags(sample_posts):
    result = trending_hashtags(sample_posts)

    assert result.iloc[0]["hashtags"] == "ai"
    assert result.iloc[0]["post_count"] == 3
    assert result.iloc[0]["unique_authors"] == 2


def test_filter_language(sample_posts):
    result = filter_language(sample_posts, "en")

    assert len(result) == 3


def test_trending_keywords(sample_posts):
    result = trending_keywords(
        sample_posts, min_df=2
    )

    assert not result.empty
    assert "artificial intelligence" in result["keyword"].values


def test_empty_keywords(sample_posts):
    result = trending_keywords(sample_posts.iloc[:0])

    assert result.empty