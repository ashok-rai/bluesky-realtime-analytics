import pandas as pd
import pytest
import spacy

from src.analytics.entities import (
    extract_entities,
    trending_entities
)


@pytest.fixture
def sample_posts():
    return pd.DataFrame({
        "post_uri": ["p1", "p2", "p3"],
        "did": ["A", "B", "A"],
        "text": [
            "Microsoft invests in AI.",
            "Microsoft announces a product.",
            "Donald Trump visits Germany."
        ]
    })


@pytest.fixture
def model():
    nlp = spacy.blank("en")
    ruler = nlp.add_pipe("entity_ruler")

    ruler.add_patterns([
        {"label": "ORG", "pattern": "Microsoft"},
        {"label": "PERSON", "pattern": "Donald Trump"},
        {"label": "GPE", "pattern": "Germany"}
    ])

    return nlp


def test_extract_entities(sample_posts, model):
    result = extract_entities(sample_posts, model)

    assert not result.empty
    assert "microsoft" in result["entity"].values
    assert "donald trump" in result["entity"].values


def test_trending_entities(sample_posts, model):
    entities = extract_entities(sample_posts, model)
    result = trending_entities(entities)

    assert result.iloc[0]["entity"] == "microsoft"
    assert result.iloc[0]["post_count"] == 2
    assert result.iloc[0]["unique_authors"] == 2


def test_filter_entities(sample_posts, model):
    entities = extract_entities(sample_posts, model)
    result = trending_entities(
        entities, entity_type="PERSON"
    )

    assert result["entity_type"].eq("PERSON").all()
    assert len(result) == 1


def test_empty_entities(sample_posts, model):
    result = extract_entities(
        sample_posts.iloc[:0], model
    )

    assert result.empty

def test_normalize_entities():
    from src.analytics.entities import normalize_entities

    data = pd.DataFrame({
        "post_uri": ["p1", "p1", "p2", "p3"],
        "did": ["A", "A", "B", "C"],
        "entity": ["donald trump", "trump", "ai", "🤔"],
        "entity_type": ["PERSON", "ORG", "GPE", "PERSON"]
    })

    result = normalize_entities(data)

    assert len(result) == 2

    assert result.loc[
        result["entity"] == "trump", "entity_type"
    ].eq("PERSON").all()

    assert result.loc[
        result["entity"] == "ai", "entity_type"
    ].eq("CONCEPT").all()