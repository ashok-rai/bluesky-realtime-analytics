import pandas as pd


def author_activity(posts):
    activity = (
        posts.groupby("did")
        .agg(
            total_posts=("post_uri", "nunique"),
            unique_texts=("text", "nunique"),
            historical_posts=("is_historical", "sum"),
            first_event=("event_time", "min"),
            last_event=("event_time", "max")
        )
    )

    activity["repetition_rate"] = (
        1 - activity["unique_texts"]
        / activity["total_posts"]
    )

    activity["historical_ratio"] = (
        activity["historical_posts"]
        / activity["total_posts"]
    )

    activity["contribution_pct"] = (
        activity["total_posts"]
        / activity["total_posts"].sum() * 100
    )

    return activity.sort_values(
        "total_posts", ascending=False
    ).reset_index()


def author_concentration(activity, top_n=10):
    return float(
        activity.nlargest(top_n, "total_posts")
        ["contribution_pct"].sum()
    )


def high_activity_accounts(activity, threshold=100):
    return activity[
        activity["total_posts"] >= threshold
    ].copy()


def filter_accounts(posts, excluded_dids):
    return posts[
        ~posts["did"].isin(excluded_dids)
    ].copy()