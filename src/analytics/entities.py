import pandas as pd
import spacy
from functools import lru_cache
import re

ENTITY_ALIASES = {
    "donald trump": "trump",
    "vladimir putin": "putin",
    "united states": "us",
    "usa": "us",
    "united kingdom": "uk",
    "artificial intelligence": "ai"
}

ENTITY_TYPE_OVERRIDES = {
    "trump": "PERSON",
    "putin": "PERSON",
    "ai": "CONCEPT",
    "us": "GPE",
    "uk": "GPE"
}

ENTITY_TYPE_OVERRIDES.update({
    "bluesky": "ORG",
    "twitter": "ORG",
    "g20": "ORG"
})

INVALID_ENTITIES = {
    "idk", "yay", "lol", "omg", "lmao"
}


def normalize_entities(entities):
    if entities.empty or "entity" not in entities.columns:
        return pd.DataFrame(columns=["post_uri", "did", "entity", "entity_type"])
    result = entities.copy()

    result["entity"] = result["entity"].apply(
        lambda x: re.sub(r"\s+", " ", x.strip().casefold())
    )

    # Remove entities without alphabetic characters
    result = result[
        result["entity"].apply(
            lambda x: any(c.isalpha() for c in x)
        )
    ].copy()

    # Normalize aliases
    result["entity"] = result["entity"].replace(
        ENTITY_ALIASES
    )

    # Correct known classification errors
    result["entity_type"] = [
        ENTITY_TYPE_OVERRIDES.get(entity, label)
        for entity, label in zip(
            result["entity"],
            result["entity_type"]
        )
    ]

    result = result[
    ~result["entity"].isin(INVALID_ENTITIES)
    ]

    return result.drop_duplicates().reset_index(drop=True)


ENTITY_TYPES = {
    "PERSON",
    "ORG",
    "GPE",
    "LOC",
    "PRODUCT",
    "EVENT"
}


@lru_cache(maxsize=1)
def load_model():
    return spacy.load("en_core_web_sm")


def extract_entities(posts, nlp=None):
    if nlp is None:
        nlp = load_model()

    data = posts[
        ["post_uri", "did", "text"]
    ].dropna()

    results = []

    for row, doc in zip(
        data.itertuples(index=False),
        nlp.pipe(data["text"], batch_size=128)
    ):
        for entity in doc.ents:
            if entity.label_ in ENTITY_TYPES:
                results.append({
                    "post_uri": row.post_uri,
                    "did": row.did,
                    "entity": entity.text.strip().casefold(),
                    "entity_type": entity.label_
                })

    # return pd.DataFrame(
    #     results,
    #     columns=[
    #         "post_uri", "did", "entity", "entity_type"
    #     ]
    # ).drop_duplicates()
    out = pd.DataFrame(results, columns=["post_uri", "did", "entity", "entity_type"])
    if out.empty:
        out = out.astype({"post_uri": "str", "did": "str", "entity": "str", "entity_type": "str"})
    return out.drop_duplicates()


def trending_entities(entities, top_n=20, entity_type=None):
    if entity_type is not None:
        entities = entities[
            entities["entity_type"] == entity_type
        ]

    return (
        entities.groupby(["entity", "entity_type"])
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