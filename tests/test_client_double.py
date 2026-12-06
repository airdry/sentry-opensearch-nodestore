# tests/test_client_double.py
"""Contract tests for the OpenSearch client double used as the primary test seam.

The double must reproduce the cluster behaviours that mask defects when they
are absent: multiple hits for one payload id, a missing alias, and refresh
visibility (refresh visibility is modelled by only returning documents from
refreshed indices; see FakeES.refresh).
"""

import pytest
from opensearchpy import exceptions

from tests.fake_opensearch import FakeES


def test_search_returns_one_hit_per_index_holding_the_id():
    es = FakeES()
    es.indices.alias_map["sentry"] = {"sentry-2024-01-01", "sentry-2024-01-02"}
    es.index(index="sentry-2024-01-01", id="doc1", body={"data": "old"})
    es.index(index="sentry-2024-01-02", id="doc1", body={"data": "new"})
    es.indices.refresh(index="sentry-2024-01-01")
    es.indices.refresh(index="sentry-2024-01-02")

    response = es.search(
        index="sentry",
        body={"query": {"term": {"_id": "doc1"}}},
    )

    hits = response["hits"]["hits"]
    assert response["hits"]["total"]["value"] == 2
    assert {h["_index"] for h in hits} == {"sentry-2024-01-01", "sentry-2024-01-02"}
    assert all(h["_id"] == "doc1" for h in hits)


def test_search_on_missing_alias_raises_not_found():
    es = FakeES()

    with pytest.raises(exceptions.NotFoundError):
        es.search(index="sentry", body={"query": {"term": {"_id": "doc1"}}})


def test_get_alias_on_missing_alias_raises_not_found():
    es = FakeES()

    with pytest.raises(exceptions.NotFoundError):
        es.indices.get_alias(name="sentry")


def test_search_only_returns_refreshed_documents_by_default():
    es = FakeES()
    es.indices.alias_map["sentry"] = {"sentry-2024-01-01"}
    es.index(index="sentry-2024-01-01", id="doc1", body={"data": "x"})

    # Not refreshed yet: a search must not see the document.
    response = es.search(index="sentry", body={"query": {"term": {"_id": "doc1"}}})
    assert response["hits"]["total"]["value"] == 0

    # After refresh the document becomes visible.
    es.indices.refresh(index="sentry-2024-01-01")
    response = es.search(index="sentry", body={"query": {"term": {"_id": "doc1"}}})
    assert response["hits"]["total"]["value"] == 1
