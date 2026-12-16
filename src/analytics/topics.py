import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
import re
from sklearn.feature_extraction.text import (
    ENGLISH_STOP_WORDS
)

CUSTOM_STOP_WORDS = list(
    ENGLISH_STOP_WORDS.union({
        "like", "just", "good", "thank", "thanks",
        "think", "know", "yes", "want", "oh",
        "really", "love", "time", "don", "ve",
        "com", "www", "bsky", "http", "https",
        "amp", "got", "going", "thing", "things",
        "did", "does", "today", "lol"
    })
)


def preprocess_text(text):
    text = text.lower()

    # Remove URLs
    text = re.sub(r"https?://\S+|www\.\S+", "", text)

    # Remove account mentions
    text = re.sub(r"@\S+", "", text)

    # Remove contractions
    text = re.sub(r"\b\w+['’](?:t|ve|re|ll|d|s|m)\b", "", text)

    # Remove punctuation and numbers
    text = re.sub(r"[^a-z\s]", " ", text)

    # Normalize whitespace
    text = re.sub(r"\s+", " ", text).strip()

    return text


def trending_hashtags(posts, top_n=20):
    tags = posts[["post_uri", "did", "hashtags"]].explode(
        "hashtags"
    )

    tags = tags.dropna(subset=["hashtags"])
    tags["hashtags"] = tags["hashtags"].str.lower().str.strip()
    tags = tags[tags["hashtags"] != ""]

    return (
        tags.groupby("hashtags")
        .agg(
            post_count=("post_uri", "nunique"),
            unique_authors=("did", "nunique")
        )
        .sort_values(
            ["unique_authors", "post_count"],
            ascending=False
        )
        .head(top_n)
        .reset_index()
    )


# def filter_language(posts, language="en"):
#     return posts[
#         posts["langs"].apply(
#             lambda langs: any(
#                 lang.lower().split("-")[0] == language
#                 for lang in langs
#             ) if langs is not None else False
#         )
#     ].copy()


def filter_language(posts, language="en"):
    if posts.empty:
        return posts.copy()
    mask = posts["langs"].apply(
        lambda langs: any(
            lang.lower().split("-")[0] == language
            for lang in langs
        ) if langs is not None else False
    ).astype(bool)
    return posts.loc[mask].copy()


def trending_keywords(posts, top_n=20, min_df=3):
    data = posts[["text", "did"]].dropna().copy()

    data["clean_text"] = data["text"].apply(
        preprocess_text
    )

    data = data[data["clean_text"] != ""]

    # Remove repeated content from the same author
    data = data.drop_duplicates(
        ["did", "clean_text"]
    )

    columns = [
        "keyword", "score", "post_count",
        "unique_authors"
    ]

    if len(data) < min_df:
        return pd.DataFrame(columns=columns)

    vectorizer = TfidfVectorizer(
        stop_words=CUSTOM_STOP_WORDS,
        ngram_range=(1, 3),
        min_df=min_df,
        max_df=0.85,
        max_features=10000
    )

    try:
        matrix = vectorizer.fit_transform(
            data["clean_text"]
        )
    except ValueError:
        return pd.DataFrame(columns=columns)

    scores = matrix.mean(axis=0).A1
    features = vectorizer.get_feature_names_out()
    matrix = matrix.tocsc()

    results = []

    for i, keyword in enumerate(features):
        indices = matrix[:, i].nonzero()[0]

        results.append({
            "keyword": keyword,
            "score": scores[i],
            "post_count": len(indices),
            "unique_authors": (
                data.iloc[indices]["did"].nunique()
            )
        })

    return (
        pd.DataFrame(results)
        .sort_values(
            ["unique_authors", "score"],
            ascending=False
        )
        .head(top_n)
        .reset_index(drop=True)
    )