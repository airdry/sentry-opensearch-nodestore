# sentry_opensearch_nodestore/backend.py

import base64
import logging
import zlib
from collections.abc import Callable
from datetime import datetime, timezone

from opensearchpy import exceptions
from sentry.nodestore.base import NodeStorage

from .config import OpenSearchConfig
from .naming import DailyIndexNaming, newest_index


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _flatten(mapping: dict, prefix: str = "") -> dict:
    """Flatten nested dicts into dotted keys, so stored settings that use
    either nested or dotted forms compare equal."""
    flat = {}
    for key, value in mapping.items():
        full_key = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            flat.update(_flatten(value, full_key))
        else:
            flat[full_key] = value
    return flat


class OpenSearchNodeStorage(NodeStorage):
    """
    A Sentry NodeStorage implementation backed by OpenSearch.

    All environment settings are read and validated once at construction into
    a single configuration object (see ``OpenSearchConfig.from_env``):

      - SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS (default: 3)
      - SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA (default: 1)
      - SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN (default: "sentry-*",
        must be single value)
      - SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC (default: "zstd")
      - SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX (optional)

    Index name behavior:

      - The ``index`` option is a daily index pattern. Supported placeholders
        are ``{date}`` (the UTC day of the write) and ``{prefix}`` (resolved
        from SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX; dropped, together with
        an adjacent hyphen, when no prefix is configured).
      - The default pattern is ``sentry-{prefix}-{date}``, resolving to
        ``sentry-<prefix>-<date>`` or ``sentry-<date>``.
      - An unsupported placeholder is rejected at construction with an
        actionable error instead of failing at first write.
    """

    logger = logging.getLogger("sentry.nodestore.opensearch")
    encoding = "utf-8"

    def __init__(
        self,
        es,
        index: str = "sentry-{prefix}-{date}",
        refresh: bool = False,
        template_name: str = "sentry",
        alias_name: str = "sentry",
        clock: Callable[[], datetime] | None = None,
    ):
        self.es = es
        self.refresh = refresh
        self.template_name = template_name
        self.alias_name = alias_name
        # UTC clock used for index dates; injectable for tests.
        self.clock = clock or _utc_now

        # One validated configuration object drives shards, replicas, codec,
        # index pattern and index prefix.
        self.config = OpenSearchConfig.from_env()

        # One authoritative naming component constructs and parses daily
        # index names in UTC.
        self.naming = DailyIndexNaming(index, self.config.index_prefix)

        if "*" not in self.config.index_patterns[0]:
            # Not required, but most patterns include a wildcard
            self.logger.warning(
                "index_pattern.missing_wildcard",
                extra={"pattern": self.config.index_patterns[0]},
            )

        super().__init__()

    def bootstrap(self):
        """
        Ensure that a composable index template exists for Sentry nodestore
        documents, and that it matches the current configuration.

        Bootstrap is safe to run on every start: a missing template is
        created (a concurrent creator winning the race is not an error), and
        an existing template that drifted from the configuration is
        reconciled with a warning naming the drifted parts.
        """
        try:
            existing = self._get_existing_template()
        except exceptions.NotFoundError:
            existing = None

        if existing is None:
            self.logger.info(
                "bootstrap.template.check",
                extra={"template": self.template_name, "status": "not found"},
            )
            self._create_template()
            return

        drift = self._template_drift(existing)
        if not drift:
            self.logger.info(
                "bootstrap.template.check",
                extra={"template": self.template_name, "status": "exists"},
            )
            return

        self.logger.warning(
            "bootstrap.template.drift",
            extra={"template": self.template_name, "drift": drift},
        )
        self.es.indices.put_index_template(
            name=self.template_name,
            body=self._template_body(),
            create=False,
        )
        self.logger.info(
            "bootstrap.template.reconcile",
            extra={"template": self.template_name, "drift": drift},
        )

    def _get_existing_template(self) -> dict:
        """Return the stored template body, raising NotFoundError when absent."""
        response = self.es.indices.get_index_template(name=self.template_name)
        return response["index_templates"][0]["index_template"]

    def _create_template(self):
        try:
            self.es.indices.put_index_template(
                name=self.template_name,
                body=self._template_body(),
                create=True,  # fail if it somehow races and already exists
            )
        except exceptions.ConflictError:
            # Another process created the template between the existence
            # check and the create; the outcome is the same template.
            self.logger.info(
                "bootstrap.template.race",
                extra={"template": self.template_name},
            )
            return

        self.logger.info(
            "bootstrap.template.create",
            extra={"template": self.template_name, "alias": self.alias_name},
        )

    def _template_body(self) -> dict:
        return {
            "index_patterns": self.config.index_patterns,  # exactly one, as a list
            "template": {
                "settings": {
                    "index": {
                        "codec": self.config.index_codec,
                        "number_of_shards": self.config.number_of_shards,
                        "number_of_replicas": self.config.number_of_replicas,
                    }
                },
                "mappings": {
                    "_source": {"enabled": False},
                    "dynamic": False,
                    "properties": {
                        "data": {
                            "type": "keyword",
                            "index": False,
                            "store": True,
                            "doc_values": False,
                        },
                    },
                },
                "aliases": {self.alias_name: {}},
            },
        }

    def _template_drift(self, existing: dict) -> list[str]:
        """Return the template sections that differ from the configuration."""
        desired = self._template_body()
        drift = []
        if existing.get("index_patterns") != desired["index_patterns"]:
            drift.append("index_patterns")
        existing_template = existing.get("template", {})
        desired_template = desired["template"]
        for section, compare in (
            ("settings", _flatten),
            ("mappings", _flatten),
            ("aliases", lambda value: value),
        ):
            if compare(existing_template.get(section, {})) != compare(
                desired_template.get(section, {})
            ):
                drift.append(section)
        return drift

    def _get_write_index(self) -> str:
        """
        Resolve the actual write index for the current UTC day, e.g.,
        "sentry-2025-08-28" or "sentry-prod-2025-08-28".
        """
        return self.naming.index_for(self.clock())

    def _get_read_index(self, id: str) -> str | None:
        """
        Locate the backing index for a given document ID by searching through the alias.
        When the id exists in more than one daily index (a rewrite), the most
        recent daily index wins deterministically. Returns the index name if
        found; otherwise None.
        """
        search = self.es.search(
            index=self.alias_name,
            body={
                "query": {
                    "term": {"_id": id},
                },
            },
        )
        hits = search["hits"]["hits"]
        if not hits:
            return None
        return newest_index(hit["_index"] for hit in hits)

    def _compress(self, data: bytes) -> str:
        """
        Compress arbitrary bytes with zlib and base64-encode to a UTF-8 string.
        """
        return base64.b64encode(zlib.compress(data)).decode(self.encoding)

    def _decompress(self, data: str) -> bytes:
        """
        Base64-decode and zlib-decompress into original bytes.
        """
        return zlib.decompress(base64.b64decode(data))

    def delete(self, id: str):
        """
        Delete a single node by id via alias.
        >>> nodestore.delete('key1')
        """
        try:
            response = self.es.delete_by_query(
                index=self.alias_name, body={"query": {"term": {"_id": id}}}
            )
        except exceptions.NotFoundError:
            return
        except exceptions.ConflictError:
            return
        # Logged only after a successful outcome, reporting the real result.
        self.logger.info(
            "document.delete.executed",
            extra={"doc_id": id, "docs_deleted": response.get("deleted", 0)},
        )

    def delete_multi(self, id_list: list[str]):
        """
        Delete multiple nodes.
        Note: This is not guaranteed to be atomic and may result in a partial delete.
        >>> nodestore.delete_multi(['key1', 'key2'])
        """
        try:
            response = self.es.delete_by_query(
                index=self.alias_name, body={"query": {"ids": {"values": id_list}}}
            )
            self.logger.info(
                "document.delete_multi.executed",
                extra={
                    "docs_to_delete": len(id_list),
                    "docs_deleted": response.get("deleted", 0),
                },
            )
        except exceptions.NotFoundError:
            pass
        except exceptions.ConflictError:
            pass

    def _get_bytes(self, id: str) -> bytes | None:
        """
        Fetch the stored 'data' field for a given id, returning bytes or None
        if not found.
        >>> nodestore._get_bytes('key1')
        b'{"message": "hello world"}'
        """
        index = self._get_read_index(id)

        if index is not None:
            try:
                response = self.es.get(id=id, index=index, stored_fields=["data"])
            except exceptions.NotFoundError:
                return None
            else:
                return self._decompress(
                    response["fields"]["data"][0].encode(self.encoding)
                )
        else:
            self.logger.warning(
                "document.get.warning",
                extra={"doc_id": id, "error": "index containing doc_id not found"},
            )
            return None

    def _get_bytes_multi(self, id_list: list[str]) -> dict[str, bytes | None]:
        """
        Fetch stored payloads for a batch of ids in one cluster round-trip
        through the alias, using stored fields (``data`` is stored and
        ``_source`` is disabled).

        Every requested id gets an entry; missing payloads are None. When an
        id exists in more than one daily index, the newest one wins with the
        same rule as single reads. Partial shard failures do not drop the
        batch: ids whose shards failed come back as None.
        """
        if not id_list:
            return {}

        response = self.es.search(
            index=self.alias_name,
            body={
                "query": {"ids": {"values": list(id_list)}},
                "stored_fields": ["data"],
            },
        )

        indices_by_id: dict[str, list[str]] = {}
        hit_by_id_and_index: dict[tuple[str, str], dict] = {}
        for hit in response["hits"]["hits"]:
            indices_by_id.setdefault(hit["_id"], []).append(hit["_index"])
            hit_by_id_and_index[(hit["_id"], hit["_index"])] = hit

        result: dict[str, bytes | None] = {}
        for id_ in id_list:
            hit = None
            indices = indices_by_id.get(id_)
            if indices:
                newest = newest_index(indices)
                if newest is not None:
                    hit = hit_by_id_and_index[(id_, newest)]
            stored = hit.get("fields", {}).get("data") if hit else None
            result[id_] = (
                self._decompress(stored[0].encode(self.encoding)) if stored else None
            )
        return result

    def _set_bytes(self, id: str, data: bytes, ttl=None):
        """
        Store bytes for a given id.

        The ``ttl`` parameter exists for NodeStorage interface compatibility
        and is ignored: payloads live in daily indices whose lifetime is
        governed by retention (``cleanup``), not per-document expiry.
        >>> nodestore.set('key1', b"{'foo': 'bar'}")
        """
        index = self._get_write_index()
        self.es.index(
            index=index,
            id=id,
            body={"data": self._compress(data)},
            refresh=self.refresh,
        )

    def cleanup(self, cutoff: datetime):
        """
        Delete old daily indices behind the alias if their date is older than
        the cutoff. Both sides of the comparison are UTC. Index names are
        parsed by the naming component, so prefixed names and reindex
        postfixes (e.g. '-fixed', '-reindex') are handled; names without a
        parseable date are skipped with a logged reason.

        On a cluster where the alias does not exist yet, cleanup completes
        without an error.
        """
        if cutoff.tzinfo is None:
            # A naive cutoff is interpreted as UTC, never as process local time.
            cutoff = cutoff.replace(tzinfo=timezone.utc)
        cutoff_utc = cutoff.astimezone(timezone.utc)

        try:
            indices = self.es.indices.get_alias(name=self.alias_name)
        except exceptions.NotFoundError:
            self.logger.info("cleanup.alias.missing", extra={"alias": self.alias_name})
            return

        for index in indices:
            index_date = self.naming.parse_date(index)
            if index_date is None:
                self.logger.info(
                    "index.delete.skip",
                    extra={
                        "index": index,
                        "reason": "unable to parse date",
                    },
                )
                continue

            if index_date < cutoff_utc:
                try:
                    self.es.indices.delete(index=index)
                except exceptions.NotFoundError:
                    self.logger.info(
                        "index.delete.error",
                        extra={"index": index, "error": "not found"},
                    )
                else:
                    self.logger.info(
                        "index.delete.executed",
                        extra={
                            "index": index,
                            "index_ts": index_date.timestamp(),
                            "cutoff_ts": cutoff_utc.timestamp(),
                            "status": "deleted",
                        },
                    )
