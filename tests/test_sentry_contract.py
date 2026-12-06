# tests/test_sentry_contract.py
"""Contract tests against the real Sentry NodeStorage base class.

One pinned release per supported Sentry line (24.12.2, 25.12.1, 26.11.0;
see tests/real_sentry_base.py). These tests exercise the backend through the
real base class public API — encoding, get/get_multi delegation, delete —
so the compatibility claim is verified, not assumed.
"""

import pytest

from tests.fake_opensearch import FakeES
from tests.real_sentry_base import SUPPORTED_SENTRY_LINES, install_sentry_fixtures

PAYLOAD = {"message": "hello contract"}


@pytest.fixture
def real_backend(request):
    version = request.param
    install, uninstall = install_sentry_fixtures(version)
    real_cls, backend_cls = install()
    es = FakeES()
    storage = backend_cls(es=es, alias_name="sentry")
    storage.bootstrap()
    write_index = storage._get_write_index()
    es.indices.alias_map.setdefault("sentry", set()).add(write_index)
    yield version, real_cls, storage, es
    uninstall()


@pytest.mark.parametrize("real_backend", SUPPORTED_SENTRY_LINES, indirect=True)
def test_backend_subclasses_the_real_node_storage(real_backend):
    version, real_cls, storage, _es = real_backend

    assert isinstance(storage, real_cls)


@pytest.mark.parametrize("real_backend", SUPPORTED_SENTRY_LINES, indirect=True)
def test_set_and_get_through_the_real_base_class(real_backend):
    version, real_cls, storage, es = real_backend

    storage.set("doc1", PAYLOAD)
    es.indices.refresh(index=storage._get_write_index())

    assert storage.get("doc1") == PAYLOAD
    assert storage.get("missing") is None


@pytest.mark.parametrize("real_backend", SUPPORTED_SENTRY_LINES, indirect=True)
def test_get_multi_returns_entry_for_every_requested_id(real_backend):
    _, real_cls, storage, es = real_backend

    storage.set("doc1", PAYLOAD)
    storage.set("doc2", {"message": "second"})
    es.indices.refresh(index=storage._get_write_index())

    result = storage.get_multi(["doc1", "doc2", "missing"])

    assert result == {
        "doc1": PAYLOAD,
        "doc2": {"message": "second"},
        "missing": None,
    }


@pytest.mark.parametrize("real_backend", SUPPORTED_SENTRY_LINES, indirect=True)
def test_get_multi_is_served_by_a_single_batched_request(real_backend):
    _, real_cls, storage, es = real_backend

    storage.set("doc1", PAYLOAD)
    storage.set("doc2", {"message": "second"})
    es.indices.refresh(index=storage._get_write_index())

    result = storage.get_multi(["doc1", "doc2", "missing"])

    assert result["doc1"] == PAYLOAD
    # One batched round-trip through the alias; no per-id search/get loop.
    assert len(es.search_calls) == 1
    assert es.get_calls == []


@pytest.mark.parametrize("real_backend", SUPPORTED_SENTRY_LINES, indirect=True)
def test_delete_through_the_real_base_class(real_backend):
    _, real_cls, storage, es = real_backend

    storage.set("doc1", PAYLOAD)
    es.indices.refresh(index=storage._get_write_index())
    assert storage.get("doc1") == PAYLOAD

    storage.delete("doc1")
    es.indices.refresh(index=storage._get_write_index())
    assert storage.get("doc1") is None
