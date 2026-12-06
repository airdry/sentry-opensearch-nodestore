# tests/test_backend.py
from datetime import datetime, timezone

import pytest

from sentry_opensearch_nodestore.backend import OpenSearchNodeStorage
from tests.fake_opensearch import FakeES

# Fixed UTC clock for deterministic tests
FIXED_DT = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
FIXED_TS_ISO = FIXED_DT.isoformat()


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


def test_index_default_without_prefix(monkeypatch, es):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es)  # default constructor
    # When no prefix env is set, index should resolve to "sentry-{date}"
    assert storage.index == "sentry-{date}"
    # And _get_write_index should produce a date-only index
    today = datetime.today().strftime("%Y-%m-%d")
    assert storage._get_write_index() == f"sentry-{today}"


def test_index_with_prefix_env(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "prod")
    storage = OpenSearchNodeStorage(es=es)  # default constructor
    # With prefix set, index template should include it
    assert storage.index == "sentry-prod-{date}"
    today = datetime.today().strftime("%Y-%m-%d")
    assert storage._get_write_index() == f"sentry-prod-{today}"


def test_index_with_prefix_env_trim(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "  foo  ")
    storage = OpenSearchNodeStorage(es=es)
    assert storage.index == "sentry-foo-{date}"
    today = datetime.today().strftime("%Y-%m-%d")
    assert storage._get_write_index() == f"sentry-foo-{today}"


def test_index_with_empty_prefix_behaves_as_default(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "")
    storage = OpenSearchNodeStorage(es=es)
    assert storage.index == "sentry-{date}"


# -------- Env parsing and codec tests --------


def test_env_defaults(monkeypatch, es, caplog):
    clear_env(monkeypatch)
    storage = OpenSearchNodeStorage(es=es)
    assert storage.number_of_shards == 3
    assert storage.number_of_replicas == 1
    assert storage.index_patterns == ["sentry-*"]
    assert storage.index_codec == "zstd"
    assert not any(
        "index_pattern.missing_wildcard" in r.message for r in caplog.records
    )


def test_env_valid_values(monkeypatch, es):
    clear_env(monkeypatch)
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", "5")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA", "2")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN", "my-sentry-*")
    monkeypatch.setenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC", "best_compression")

    storage = OpenSearchNodeStorage(es=es)
    assert storage.number_of_shards == 5
    assert storage.number_of_replicas == 2
    assert storage.index_patterns == ["my-sentry-*"]
    assert storage.index_codec == "best_compression"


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
    assert storage.index_patterns == ["sentry"]
    assert any(r.message == "index_pattern.missing_wildcard" for r in caplog.records)


# -------- Bootstrap, set/get, delete, cleanup --------


def test_bootstrap_creates_template_with_expected_body(es):
    storage = OpenSearchNodeStorage(es=es)

    # Ensure config flows into template
    storage.number_of_shards = 7
    storage.number_of_replicas = 4
    storage.index_patterns = ["only-one-*"]
    storage.index_codec = "best_compression"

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


def test_bootstrap_noop_when_template_exists(es):
    es.indices.templates["sentry"] = {"index_patterns": ["sentry-*"], "template": {}}
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()
    assert not es.indices.put_calls, "put_index_template should not be called"


def test_timestamp_field_does_not_have_store_true(es):
    """
    Verify that the timestamp field does NOT have 'store': True in the mapping.
    This prevents duplicate timestamp values in OpenSearch responses.
    """
    storage = OpenSearchNodeStorage(es=es)
    storage.bootstrap()

    assert es.indices.put_calls, "Expected put_index_template to be called"
    _, body, _ = es.indices.put_calls[-1]

    timestamp_mapping = body["template"]["mappings"]["properties"]["timestamp"]

    # Timestamp should have type 'date'
    assert timestamp_mapping["type"] == "date"

    # Timestamp should NOT have 'store': True (this causes duplication)
    assert "store" not in timestamp_mapping or timestamp_mapping.get("store") is False

    # For comparison: data field should still have 'store': True
    data_mapping = body["template"]["mappings"]["properties"]["data"]
    assert data_mapping.get("store") is True


def test_set_and_get_bytes_roundtrip(es, fixed_clock):
    storage = OpenSearchNodeStorage(es=es, alias_name="sentry", clock=fixed_clock)
    write_index = storage._get_write_index()
    es.indices.alias_map.setdefault("sentry", set()).add(write_index)

    payload = b'{"message": "hello"}'
    doc_id = "abc123"

    # The real write path runs; the clock is the injected one.
    storage._set_bytes(doc_id, payload)
    assert es.storage[write_index][doc_id]["timestamp"] == FIXED_TS_ISO

    # The double only exposes indexed documents to search after a refresh,
    # mirroring the real cluster.
    es.indices.refresh(index=write_index)

    out = storage._get_bytes(doc_id)
    assert out == payload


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
