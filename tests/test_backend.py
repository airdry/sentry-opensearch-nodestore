# tests/test_backend.py
from datetime import datetime, timedelta, timezone

import pytest

from sentry_opensearch_nodestore.backend import OpenSearchNodeStorage
from tests.fake_opensearch import FakeES

# Fixed UTC clock for deterministic tests
FIXED_DT = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


@pytest.fixture
def es():
    return FakeES()


@pytest.fixture
def fixed_clock():
    """A fixed UTC clock injected at the constructor seam."""
    return lambda: FIXED_DT


def clear_env(monkeypatch):
    keys = [
        "SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS",
        "SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA",
        "SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN",
        "SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC",
        "SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX",
    ]
    for k in keys:
        monkeypatch.delenv(k, raising=False)


# -------- Init/index prefix tests --------


def test_index_default_without_prefix(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es, clock=fixed_clock)  # default constructor
    # The documented default resolves to a date-only daily index, named in UTC.
    assert storage._get_write_index() == "sentry-2024-01-02"


def test_index_with_prefix_env(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "prod")
    storage = OpenSearchNodeStorage(es=es, clock=fixed_clock)  # default constructor
    # With prefix set, the daily index carries it.
    assert storage._get_write_index() == "sentry-prod-2024-01-02"


def test_index_with_prefix_env_trim(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "  foo  ")
    storage = OpenSearchNodeStorage(es=es, clock=fixed_clock)
    assert storage._get_write_index() == "sentry-foo-2024-01-02"


def test_index_with_empty_prefix_behaves_as_default(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "")
    storage = OpenSearchNodeStorage(es=es, clock=fixed_clock)
    assert storage._get_write_index() == "sentry-2024-01-02"


def test_custom_index_option_without_prefix_placeholder(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es, index="events-{date}", clock=fixed_clock)
    assert storage._get_write_index() == "events-2024-01-02"


def test_custom_index_option_with_prefix_placeholder(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "dev")
    storage = OpenSearchNodeStorage(
        es=es, index="events-{prefix}-{date}", clock=fixed_clock
    )
    assert storage._get_write_index() == "events-dev-2024-01-02"


def test_unsupported_placeholder_rejected_at_construction(monkeypatch, es):
    clear_env(monkeypatch)
    with pytest.raises(ValueError, match=r"\{shard\}.*\{date\}.*\{prefix\}"):
        OpenSearchNodeStorage(es=es, index="sentry-{shard}-{date}")


# -------- Env parsing and codec tests --------


def test_env_defaults(monkeypatch, es, caplog):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es)
    assert storage.config.number_of_shards == 3
    assert storage.config.number_of_replicas == 1
    assert storage.config.index_patterns == ["sentry-*"]
    assert storage.config.index_codec == "zstd"
    assert storage.config.index_prefix is None
    assert not any(
        "index_pattern.missing_wildcard" in r.message for r in caplog.records
    )


def test_env_valid_values(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", "5")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA", "2")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN", "my-sentry-*")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC", "best_compression")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "prod")

    storage = OpenSearchNodeStorage(es=es)
    assert storage.config.number_of_shards == 5
    assert storage.config.number_of_replicas == 2
    assert storage.config.index_patterns == ["my-sentry-*"]
    assert storage.config.index_codec == "best_compression"
    assert storage.config.index_prefix == "prod"


def test_env_invalid_shards_raises(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", "abc")
    with pytest.raises(ValueError, match="NUMBER_OF_SHARDS"):
        OpenSearchNodeStorage(es=es)


def test_env_invalid_replicas_raises(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA", "xyz")
    with pytest.raises(ValueError, match="NUMBER_OF_REPLICA"):
        OpenSearchNodeStorage(es=es)


@pytest.mark.parametrize("value", ['["s1","s2"]', "s1,s2"])
def test_env_index_pattern_multiple_raises(monkeypatch, es, value):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN", value)
    with pytest.raises(ValueError, match="exactly one pattern"):
        OpenSearchNodeStorage(es=es)


def test_env_index_pattern_no_wildcard_logs_warning(monkeypatch, es, caplog):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN", "sentry")  # no '*'
    storage = OpenSearchNodeStorage(es=es)
    assert storage.config.index_patterns == ["sentry"]
    assert any(r.message == "index_pattern.missing_wildcard" for r in caplog.records)


# -------- Bootstrap, set/get, delete, cleanup --------


def test_bootstrap_creates_template_with_expected_body(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", "7")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA", "4")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN", "only-one-*")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC", "best_compression")

    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()

    assert es.indices.put_calls, "Expected put_index_template to be called"
    name, body, create = es.indices.put_calls[-1]
    assert name == storage.template_name
    assert create is True

    assert body["index_patterns"] == ["only-one-*"]
    tpl = body["template"]
    idx_settings = tpl["settings"]["index"]
    assert idx_settings["number_of_shards"] == 7
    assert idx_settings["number_of_replicas"] == 4
    assert idx_settings["codec"] == "best_compression"

    assert tpl["mappings"]["_source"]["enabled"] is False
    assert tpl["mappings"]["dynamic"] is False
    assert "data" in tpl["mappings"]["properties"]
    assert tpl["mappings"]["properties"]["data"]["type"] in ("keyword",)
    assert tpl["mappings"]["properties"]["data"]["index"] is False
    assert tpl["mappings"]["properties"]["data"]["doc_values"] is False
    assert tpl["aliases"].get(storage.alias_name) == {}


def test_bootstrap_noop_when_template_matches(es):
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()
    storage.bootstrap()
    assert len(es.indices.put_calls) == 1, "second bootstrap should not update"


def test_bootstrap_reconciles_changed_settings(monkeypatch, es):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()
    assert len(es.indices.put_calls) == 1

    # Reconfiguration: a new process starts with changed environment settings.
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", "7")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC", "best_compression")
    restorage = OpenSearchNodeStorage(es=es)
    restorage.bootstrap()

    assert len(es.indices.put_calls) == 2, "changed settings must reach the template"
    name, body, create = es.indices.put_calls[-1]
    assert create is False
    assert body["template"]["settings"]["index"]["number_of_shards"] == 7
    assert body["template"]["settings"]["index"]["codec"] == "best_compression"


def test_bootstrap_reconciles_drifted_mappings_and_aliases(es):
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()

    # A hand-edited template drifted from the configuration.
    es.indices.templates["sentry"]["template"]["mappings"] = {"dynamic": True}
    es.indices.templates["sentry"]["template"]["aliases"] = {}

    storage.bootstrap()

    assert len(es.indices.put_calls) == 2
    _, body, create = es.indices.put_calls[-1]
    assert create is False
    assert body["template"]["mappings"]["dynamic"] is False
    assert body["template"]["aliases"] == {"sentry": {}}


def test_bootstrap_survives_concurrent_creation(es):
    # Another process creates the template between the existence check and
    # the create; bootstrap must not fail or duplicate it.
    es.indices.lose_create_race = True
    storage = OpenSearchNodeStorage(es=es)

    storage.bootstrap()

    # The template exists exactly once (created by the winning process).
    assert "sentry" in es.indices.templates


def test_template_mapping_has_no_dead_fields(es):
    """
    The mapping carries only fields with behaviour: the stored payload.
    The timestamp field was indexed but never read; it is gone.
    """
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()

    assert es.indices.put_calls, "Expected put_index_template to be called"
    _, body, _ = es.indices.put_calls[-1]

    properties = body["template"]["mappings"]["properties"]
    assert set(properties) == {"data"}
    assert properties["data"]["store"] is True


def test_set_and_get_bytes_roundtrip(es, fixed_clock):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=fixed_clock)
    write_index = storage._get_write_index()
    es.indices.alias_map.setdefault("sentry", set()).add(write_index)

    payload = b'{"message": "hello"}'
    doc_id = "abc123"

    # The real write path runs; the document carries only the payload.
    storage._set_bytes(doc_id, payload)
    assert es.storage[write_index][doc_id] == {"data": storage._compress(payload)}

    # The double only exposes indexed documents to search after a refresh,
    # mirroring the real cluster.
    es.indices.refresh(index=write_index)

    out = storage._get_bytes(doc_id)
    assert out == payload


def test_set_bytes_accepts_and_ignores_ttl(es, fixed_clock):
    """The ttl parameter exists for NodeStorage interface compatibility;
    retention is per daily index via cleanup, so ttl has no effect."""
    from datetime import timedelta

    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=fixed_clock)
    write_index = storage._get_write_index()
    es.indices.alias_map.setdefault("sentry", set()).add(write_index)

    storage._set_bytes("doc1", b"payload", ttl=timedelta(hours=1))
    es.indices.refresh(index=write_index)

    assert storage._get_bytes("doc1") == b"payload"


def test_delete_queries(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    storage.delete("id1")
    storage.delete_multi(["a", "b"])

    assert len(es.delete_by_query_calls) == 2

    idx1, q1 = es.delete_by_query_calls[0]
    assert idx1 == "sentry"
    assert q1 == {"query": {"term": {"_id": "id1"}}}

    idx2, q2 = es.delete_by_query_calls[1]
    assert idx2 == "sentry"
    assert q2 == {"query": {"ids": {"values": ["a", "b"]}}}


def test_delete_of_missing_document_is_non_fatal(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map.setdefault("sentry", set()).add("sentry-2024-01-02")

    # Missing documents and empty results must not raise.
    storage.delete("missing-doc")
    storage.delete_multi(["missing-1", "missing-2"])


def test_delete_with_missing_alias_is_non_fatal(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    # A fresh cluster without the alias must not raise.
    storage.delete("doc1")
    storage.delete_multi(["doc2", "doc3"])


# -------- Deterministic reads across daily indices --------


def test_read_resolves_multi_hit_to_the_newest_daily_index(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map["sentry"] = {"sentry-2024-01-01", "sentry-2024-01-02"}
    es.index(
        index="sentry-2024-01-01", id="doc1", body={"data": storage._compress(b"old")}
    )
    es.index(
        index="sentry-2024-01-02", id="doc1", body={"data": storage._compress(b"new")}
    )
    es.indices.refresh(index="sentry-2024-01-01")
    es.indices.refresh(index="sentry-2024-01-02")

    # The same id exists in two daily indices (a rewrite); the read must
    # return the payload from the newest one instead of reporting it missing.
    assert storage._get_bytes("doc1") == b"new"


def test_read_resolves_multi_hit_with_prefix_to_the_newest_daily_index(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map["sentry"] = {
        "sentry-prod-2024-01-01",
        "sentry-prod-2024-01-02",
    }
    es.index(
        index="sentry-prod-2024-01-01",
        id="doc1",
        body={"data": storage._compress(b"old")},
    )
    es.index(
        index="sentry-prod-2024-01-02",
        id="doc1",
        body={"data": storage._compress(b"new")},
    )
    es.indices.refresh(index="sentry-prod-2024-01-01")
    es.indices.refresh(index="sentry-prod-2024-01-02")

    assert storage._get_bytes("doc1") == b"new"


def test_read_of_missing_document_returns_none(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map.setdefault("sentry", set()).add("sentry-2024-01-02")

    assert storage._get_bytes("missing-doc") is None


# -------- Batch reads through the alias --------


def test_get_bytes_multi_returns_entry_for_every_requested_id(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map.setdefault("sentry", set()).add("sentry-2024-01-02")
    es.index(
        index="sentry-2024-01-02", id="doc1", body={"data": storage._compress(b"one")}
    )
    es.index(
        index="sentry-2024-01-02", id="doc2", body={"data": storage._compress(b"two")}
    )
    es.indices.refresh(index="sentry-2024-01-02")

    result = storage._get_bytes_multi(["doc1", "doc2", "missing"])

    assert result == {"doc1": b"one", "doc2": b"two", "missing": None}


def test_get_bytes_multi_serves_the_batch_in_one_request(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map.setdefault("sentry", set()).add("sentry-2024-01-02")
    es.index(
        index="sentry-2024-01-02", id="doc1", body={"data": storage._compress(b"one")}
    )
    es.indices.refresh(index="sentry-2024-01-02")

    storage._get_bytes_multi(["doc1", "doc2", "doc3"])

    # One batched search against the alias; no per-id search/get loop.
    assert len(es.search_calls) == 1
    assert es.get_calls == []
    index, body = es.search_calls[0]
    assert index == "sentry"
    assert body["query"] == {"ids": {"values": ["doc1", "doc2", "doc3"]}}
    assert body["stored_fields"] == ["data"]


def test_get_bytes_multi_resolves_multi_hit_to_the_newest_index(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map["sentry"] = {"sentry-2024-01-01", "sentry-2024-01-02"}
    es.index(
        index="sentry-2024-01-01", id="doc1", body={"data": storage._compress(b"old")}
    )
    es.index(
        index="sentry-2024-01-02",
        id="doc1",
        body={"data": storage._compress(b"new")},
    )
    es.indices.refresh(index="sentry-2024-01-01")
    es.indices.refresh(index="sentry-2024-01-02")

    # Same newest-index rule as single reads.
    assert storage._get_bytes_multi(["doc1"]) == {"doc1": b"new"}


def test_get_bytes_multi_survives_partial_shard_failure(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")
    es.indices.alias_map["sentry"] = {"sentry-2024-01-01", "sentry-2024-01-02"}
    es.index(
        index="sentry-2024-01-01", id="doc1", body={"data": storage._compress(b"one")}
    )
    es.index(
        index="sentry-2024-01-02", id="doc2", body={"data": storage._compress(b"two")}
    )
    es.indices.refresh(index="sentry-2024-01-01")
    es.indices.refresh(index="sentry-2024-01-02")
    es.shard_failures.add("sentry-2024-01-02")

    # The failing shard's ids come back as None; the rest of the batch
    # survives.
    assert storage._get_bytes_multi(["doc1", "doc2"]) == {
        "doc1": b"one",
        "doc2": None,
    }


def test_get_bytes_multi_with_empty_id_list_makes_no_request(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    assert storage._get_bytes_multi([]) == {}
    assert es.search_calls == []


def test_cleanup_deletes_old_indices(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    es.indices.alias_map["sentry"] = {
        "sentry-2022-12-29-fixed",
        "sentry-2022-12-30",
        "sentry-2023-01-01",
    }

    cutoff = datetime(2022, 12, 31, tzinfo=timezone.utc)
    storage.cleanup(cutoff)

    assert "sentry-2022-12-29-fixed" in es.indices.deleted_indices
    assert "sentry-2022-12-30" in es.indices.deleted_indices
    assert "sentry-2023-01-01" not in es.indices.deleted_indices


def test_cleanup_deletes_old_prefixed_indices(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    es.indices.alias_map["sentry"] = {
        "sentry-prod-2022-12-29",
        "sentry-prod-2022-12-29-fixed",
        "sentry-prod-2023-01-01",
    }

    cutoff = datetime(2022, 12, 31, tzinfo=timezone.utc)
    storage.cleanup(cutoff)

    assert "sentry-prod-2022-12-29" in es.indices.deleted_indices
    assert "sentry-prod-2022-12-29-fixed" in es.indices.deleted_indices
    assert "sentry-prod-2023-01-01" not in es.indices.deleted_indices


def test_cleanup_tolerates_missing_alias(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    # No alias exists on the cluster yet (fresh deployment).
    storage.cleanup(datetime(2022, 12, 31, tzinfo=timezone.utc))

    assert es.indices.deleted_indices == []


def test_cleanup_treats_naive_cutoff_as_utc(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=lambda: FIXED_DT)

    es.indices.alias_map["sentry"] = {"sentry-2022-12-30", "sentry-2023-01-01"}

    # A naive cutoff is interpreted as UTC, not as the process local time.
    storage.cleanup(datetime(2022, 12, 31))

    assert "sentry-2022-12-30" in es.indices.deleted_indices
    assert "sentry-2023-01-01" not in es.indices.deleted_indices


def test_cleanup_compares_cutoff_in_utc(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=lambda: FIXED_DT)

    es.indices.alias_map["sentry"] = {"sentry-2022-12-30", "sentry-2022-12-31"}

    # 2022-12-31 01:00 UTC+1 == 2022-12-31 00:00 UTC: the 2022-12-31 index
    # (UTC midnight) is not older than the cutoff and must survive.
    cutoff = datetime(2022, 12, 31, 1, 0, tzinfo=timezone(timedelta(hours=1)))
    storage.cleanup(cutoff)

    assert "sentry-2022-12-30" in es.indices.deleted_indices
    assert "sentry-2022-12-31" not in es.indices.deleted_indices


def test_cleanup_skips_unparseable_names(es):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry")

    es.indices.alias_map["sentry"] = {
        "sentry-2022-12-30",
        "sentry-reindex-staging-area",
    }

    storage.cleanup(datetime(2022, 12, 31, tzinfo=timezone.utc))

    # The unparseable index is skipped, the parseable old one is deleted.
    assert "sentry-reindex-staging-area" not in es.indices.deleted_indices
    assert "sentry-2022-12-30" in es.indices.deleted_indices


# -------- Documented index option, end to end --------


def _write_and_read_back(storage, es, doc_id, payload):
    """Exercise the real write and read paths through the client boundary."""
    write_index = storage._get_write_index()
    es.indices.alias_map.setdefault("sentry", set()).add(write_index)

    storage._set_bytes(doc_id, payload)
    # The daily index named by the documented index option actually holds the
    # document, and its date comes from the injected UTC clock.
    assert es.storage[write_index][doc_id]["data"]

    es.indices.refresh(index=write_index)
    return storage._get_bytes(doc_id)


def test_index_option_end_to_end_unprefixed(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=fixed_clock)

    payload = b'{"message": "hello"}'
    out = _write_and_read_back(storage, es, "doc1", payload)
    assert out == payload


def test_index_option_end_to_end_prefixed(monkeypatch, es, fixed_clock):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "prod")
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=fixed_clock)

    payload = b'{"message": "hello"}'
    out = _write_and_read_back(storage, es, "doc1", payload)
    assert out == payload
    # The prefixed deployment writes to the prefixed daily index.
    assert "sentry-prod-2024-01-02" in es.storage
