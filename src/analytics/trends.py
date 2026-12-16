import pandas as pd
import numpy as np


def trend_growth(
    data,
    item_col,
    window_minutes=5,
    reference_time=None
):
    data = data.copy()

    if reference_time is None:
        reference_time = data["event_time"].max()

    window = pd.Timedelta(minutes=window_minutes)

    current = data[
        (data["event_time"] > reference_time - window) &
        (data["event_time"] <= reference_time)
    ]

    previous = data[
        (data["event_time"] > reference_time - 2 * window) &
        (data["event_time"] <= reference_time - window)
    ]

    current_stats = current.groupby(item_col).agg(
        current_posts=("post_uri", "nunique"),
        unique_authors=("did", "nunique")
    )

    previous_stats = previous.groupby(item_col).agg(
        previous_posts=("post_uri", "nunique")
    )

    result = current_stats.join(
        previous_stats, how="outer"
    ).fillna(0)

    result["growth_pct"] = (
        (result["current_posts"] - result["previous_posts"])
        / result["previous_posts"].replace(0, np.nan)
        * 100
    )

    result["is_emerging"] = (
        (result["previous_posts"] == 0) &
        (result["current_posts"] > 0)
    )

    return result.reset_index().sort_values(
        "unique_authors", ascending=False
    )

def rank_trends(trends, min_authors=5):
    result = trends.copy()

    result = result[
        result["unique_authors"] >= min_authors
    ].copy()

    def normalize(series):
        maximum = series.max()

        if pd.isna(maximum) or maximum <= 0:
            return series * 0

        return series / maximum

    # Limit extreme growth from small baselines
    growth = (
        (result["current_posts"] - result["previous_posts"])
        / (result["previous_posts"] + 5)
    ).clip(lower=0, upper=2)

    result["trend_score"] = 100 * (
        0.40 * normalize(result["unique_authors"])
        + 0.30 * normalize(result["engagement_score"])
        + 0.20 * (growth / 2)
        + 0.10 * normalize(result["current_posts"])
    )

    return result.sort_values(
        "trend_score", ascending=False
    ).reset_index(drop=True)

def attach_engagement(
    entity_events,
    post_engagement,
    trends,
    item_col="entity",
    window_minutes=5,
    reference_time=None
):
    if reference_time is None:
        reference_time = entity_events["event_time"].max()

    window = pd.Timedelta(minutes=window_minutes)

    current = entity_events[
        (entity_events["event_time"] > reference_time - window)
        & (entity_events["event_time"] <= reference_time)
    ]

    current = current.drop_duplicates(
        [item_col, "post_uri"]
    )

    joined = current.merge(
        post_engagement[[
            "post_uri",
            "like",
            "repost",
            "reply",
            "engagement_score"
        ]],
        on="post_uri",
        how="left"
    )

    columns = [
        "like", "repost", "reply", "engagement_score"
    ]

    totals = joined.groupby(item_col)[columns].sum()

    result = trends.merge(
        totals,
        on=item_col,
        how="left"
    )

    result[columns] = result[columns].fillna(0)

    return result