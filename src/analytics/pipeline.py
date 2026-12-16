import pandas as pd
from src.analytics.bigquery_loader import load_bigquery_data

from src.analytics.data_loader import (
    load_data, clean_posts, clean_engagement
)
from src.analytics.activity import (
    author_activity, high_activity_accounts,
    filter_accounts
)
from src.analytics.engagement import (
    matching_coverage, engagement_per_post,
    engagement_score
)
from src.analytics.topics import (
    trending_hashtags, trending_keywords,
    filter_language
)
from src.analytics.entities import (
    extract_entities, normalize_entities,
    trending_entities
)
from src.analytics.trends import (
    trend_growth, attach_engagement, rank_trends
)


def run_analytics(
    data_dir="data_fresh",
    window_minutes=2,
    exclude_historical=True,
    exclude_high_activity=True,
    activity_threshold=100,
    language="en",
    source="local",
    start_time=None,
    end_time=None
):
    # 1. Load and clean
    if source == "local":
        raw_posts, raw_engagement = load_data(data_dir)

    elif source == "bigquery":
        if start_time is None or end_time is None:
            raise ValueError(
                "BigQuery requires start_time and end_time"
            )

        raw_posts, raw_engagement = load_bigquery_data(
            start_time, end_time
        )

    else:
        raise ValueError(f"Unknown data source: {source}")

    posts = clean_posts(raw_posts)
    engagement = clean_engagement(raw_engagement)

    # 2. Account activity
    activity = author_activity(posts)

    flagged = high_activity_accounts(
        activity, threshold=activity_threshold
    )

    # 3. Engagement coverage
    coverage = matching_coverage(posts, engagement)

    # 4. Filter posts
    filtered = posts.copy()

    if exclude_historical:
        filtered = filtered[~filtered["is_historical"]]

    if exclude_high_activity:
        filtered = filter_accounts(
            filtered, flagged["did"]
        )

    english_posts = filter_language(
        filtered, language
    )

    # 5. Time windows
    reference = posts["event_time"].max()
    window = pd.Timedelta(minutes=window_minutes)

    current_posts = filtered[
        (filtered["event_time"] > reference - window) &
        (filtered["event_time"] <= reference)
    ]

    current_language_posts = filter_language(
        current_posts, language
    )

    window_engagement = engagement[
        (engagement["event_time"] > reference - window) &
        (engagement["event_time"] <= reference)
    ]

    # 6. Engagement rankings
    ranked_posts = engagement_score(
        engagement_per_post(filtered, window_engagement)
    )

    # 7. NLP analytics
    hashtags = trending_hashtags(current_posts)
    keywords = trending_keywords(current_language_posts)

    entities = normalize_entities(
        extract_entities(english_posts)
    )

    entity_events = entities.merge(
        english_posts[["post_uri", "event_time"]],
        on="post_uri",
        how="inner"
    )

    # 8. Trend detection
    trends = trend_growth(
        entity_events,
        item_col="entity",
        window_minutes=window_minutes,
        reference_time=reference
    )

    combined = attach_engagement(
        entity_events,
        ranked_posts,
        trends,
        window_minutes=window_minutes,
        reference_time=reference
    )

    final_trends = rank_trends(combined)

    # 9. Dashboard-ready results
    return {
        "posts": posts,
        "engagement": engagement,
        "activity": activity,
        "flagged_accounts": flagged,
        "coverage": coverage,
        "filtered_posts": filtered,
        "ranked_posts": ranked_posts,
        "hashtags": hashtags,
        "keywords": keywords,
        "entities": trending_entities(entities),
        "trends": final_trends,
        "reference_time": reference
    }

if __name__ == "__main__":
    results = run_analytics(
    source="bigquery",
    start_time="2026-12-15 00:00:00",
    end_time="2026-12-16 00:00:00"
)

    print("\nTrending entities:")
    print(results["trends"].head(10))

    print("\nTrending hashtags:")
    print(results["hashtags"].head(10))

    print("\nTrending keywords:")
    print(results["keywords"].head(10))

    print("\nEngagement coverage:")
    print(results["coverage"])

    print("\nReference time:")
    print(results["reference_time"])