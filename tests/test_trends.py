import pandas as pd

from src.analytics.trends import trend_growth


def test_trend_growth():
    data = pd.DataFrame({
        "entity": ["ai", "ai", "ai", "music"],
        "post_uri": ["p1", "p2", "p3", "p4"],
        "did": ["A", "B", "C", "D"],
        "event_time": pd.to_datetime([
            "2026-12-15 16:01",
            "2026-12-15 16:06",
            "2026-12-15 16:08",
            "2026-12-15 16:09"
        ], utc=True)
    })

    result = trend_growth(
        data,
        item_col="entity",
        window_minutes=5,
        reference_time=pd.Timestamp(
            "2026-12-15 16:10", tz="UTC"
        )
    ).set_index("entity")

    assert result.loc["ai", "current_posts"] == 2
    assert result.loc["ai", "previous_posts"] == 1
    assert result.loc["ai", "growth_pct"] == 100
    assert result.loc["music", "is_emerging"]

def test_rank_trends():
    from src.analytics.trends import rank_trends

    data = pd.DataFrame({
        "entity": ["ai", "music", "noise"],
        "current_posts": [50, 20, 1],
        "previous_posts": [40, 10, 0],
        "unique_authors": [45, 18, 1],
        "engagement_score": [100, 30, 0]
    })

    result = rank_trends(data)

    assert len(result) == 2
    assert result.iloc[0]["entity"] == "ai"
    assert result["trend_score"].between(0, 100).all()