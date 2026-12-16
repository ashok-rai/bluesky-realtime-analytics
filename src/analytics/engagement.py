import pandas as pd


def matching_coverage(posts, engagement):
    eligible = engagement[
        (engagement["operation"] == "create") &
        (engagement["subject_post_uri"].notna())
    ].copy()

    eligible["matched"] = eligible[
        "subject_post_uri"
    ].isin(posts["post_uri"])

    return (
        eligible.groupby("engagement_type")
        .agg(
            total_events=("matched", "size"),
            matched_events=("matched", "sum"),
            coverage=("matched", "mean")
        )
        .assign(coverage_pct=lambda x: x["coverage"] * 100)
        .drop(columns="coverage")
        .reset_index()
    )


def resolve_engagement(engagement):
    events = engagement.copy()

    events = events.sort_values(
        ["event_time", "seq"]
    )

    # Keep the latest observed state of each record
    events = events.drop_duplicates(
        subset="record_uri",
        keep="last"
    )

    # Exclude deleted engagement records
    events = events[
        events["operation"] != "delete"
    ]

    return events.dropna(
        subset=["subject_post_uri"]
    ).copy()


def engagement_per_post(posts, engagement):
    active = resolve_engagement(engagement)

    counts = (
        active.groupby(
            ["subject_post_uri", "engagement_type"]
        )
        .size()
        .unstack(fill_value=0)
        .reindex(
            columns=["like", "repost", "reply"],
            fill_value=0
        )
        .reset_index()
    )

    result = posts.merge(
        counts,
        left_on="post_uri",
        right_on="subject_post_uri",
        how="left"
    )

    columns = ["like", "repost", "reply"]

    result[columns] = (
        result[columns].fillna(0).astype(int)
    )

    result["total_engagement"] = (
        result[columns].sum(axis=1)
    )

    return result.drop(columns="subject_post_uri")


def engagement_score(posts):
    result = posts.copy()

    result["engagement_score"] = (
        result["like"] +
        2 * result["repost"] +
        1.5 * result["reply"]
    )

    return result.sort_values(
        "engagement_score", ascending=False
    )