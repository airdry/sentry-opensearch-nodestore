# tests/fake_opensearch.py
"""OpenSearch client double: the single primary test seam.

It models the cluster behaviours that mask defects when a simpler double
hides them:

- multiple hits for one payload id (the same id indexed into several daily
  indices produces one hit per index, not a single hit),
- a missing alias raises ``NotFoundError`` instead of silently searching
  nothing,
- refresh visibility: documents are visible to ``search`` only after the
  holding index has been refreshed, while direct ``get`` stays realtime,
  mirroring the real cluster.
"""

from opensearchpy import exceptions


class FakeIndices:
    def __init__(self):
        self.templates = {}  # name -> body
        self.put_calls = []  # list of (name, body, create)
        self.deleted_indices = []
        # alias_name -> set(index_names)
        self.alias_map = {}
        # indices whose documents are visible to search (refresh semantics)
        self.refreshed = set()
        # When True, the next create loses a simulated race: another process
        # creates the template first and this call raises ConflictError.
        self.lose_create_race = False

    def get_index_template(self, name):
        if name in self.templates:
            return {
                "index_templates": [
                    {"name": name, "index_template": self.templates[name]}
                ]
            }
        raise exceptions.NotFoundError(
            404, "resource_not_found_exception", f"index template [{name}] not found"
        )

    def put_index_template(self, name, body, create=True):
        if create and self.lose_create_race:
            # Another process won the race: the template now exists and this
            # create is rejected, mirroring the real cluster.
            self.lose_create_race = False
            self.templates[name] = body
            raise exceptions.ConflictError(
                409,
                "resource_already_exists_exception",
                f"index template [{name}] exists",
            )
        if create and name in self.templates:
            raise exceptions.ConflictError(
                409,
                "resource_already_exists_exception",
                f"index template [{name}] exists",
            )
        self.templates[name] = body
        self.put_calls.append((name, body, create))
        return {"acknowledged": True}

    def get_alias(self, name):
        if name not in self.alias_map:
            raise exceptions.NotFoundError(
                404, "index_not_found_exception", f"alias [{name}] missing"
            )
        indices = self.alias_map[name]
        return {idx: {"aliases": {name: {}}} for idx in indices}

    def refresh(self, index):
        self.refreshed.add(index)
        return {"_shards": {"successful": 1, "failed": 0}}

    def delete(self, index):
        self.deleted_indices.append(index)
        self.refreshed.discard(index)
        for _, idxs in self.alias_map.items():
            idxs.discard(index)
        return {"acknowledged": True}


class FakeES:
    def __init__(self):
        self.indices = FakeIndices()
        # storage: index -> { id -> body }
        self.storage = {}
        self.delete_by_query_calls = []  # (index, body)
        self.search_calls = []  # (index, body)
        self.get_calls = []  # (id, index)
        # Index names whose shards fail during search; their hits are dropped
        # and the response reports the failure, mirroring partial shard
        # failures on a real cluster.
        self.shard_failures = set()

    def index(self, index, id, body, refresh=False):
        self.storage.setdefault(index, {})
        self.storage[index][id] = body
        if refresh:
            self.indices.refreshed.add(index)
        return {"_index": index, "_id": id, "result": "created"}

    def get(self, id, index, stored_fields=None):
        self.get_calls.append((id, index))
        try:
            payload = self.storage[index][id]
        except KeyError:
            raise exceptions.NotFoundError(
                404, "not_found", f"doc not found [{index}/{id}]"
            ) from None
        fields = {}
        stored_fields = stored_fields or []
        for f in stored_fields:
            if f in payload:
                fields[f] = [payload[f]]
        return {"_index": index, "_id": id, "fields": fields}

    def delete_by_query(self, index, body):
        self.delete_by_query_calls.append((index, body))
        ids = self._ids_from_query(body)
        if index in self.indices.alias_map:
            targets = list(self.indices.alias_map[index])
        elif index in self.storage:
            targets = [index]
        else:
            raise exceptions.NotFoundError(
                404, "index_not_found_exception", f"no such index [{index}]"
            )

        deleted = 0
        for idx in targets:
            bucket = self.storage.get(idx, {})
            for doc_id in ids:
                if doc_id in bucket:
                    del bucket[doc_id]
                    deleted += 1
        return {"deleted": deleted, "took": 1, "failures": []}

    @staticmethod
    def _ids_from_query(body):
        query = body.get("query", {})
        if "term" in query:
            return [query["term"].get("_id")]
        if "ids" in query:
            return list(query["ids"].get("values", []))
        raise ValueError(f"unsupported query: {body!r}")

    def search(self, index, body):
        self.search_calls.append((index, body))
        if index in self.indices.alias_map:
            indices = sorted(self.indices.alias_map[index])
        elif index in self.storage:
            indices = [index]
        else:
            raise exceptions.NotFoundError(
                404, "index_not_found_exception", f"no such index [{index}]"
            )

        query = body.get("query", {})
        term = query.get("term", {})
        doc_id = term.get("_id")
        wanted_ids = query.get("ids", {}).get("values")
        stored_fields = body.get("stored_fields") or []

        # Only refreshed indices expose their documents to search; indices
        # with failing shards contribute no hits but are reported.
        hits = []
        failed_shards = 0
        for idx in indices:
            if idx in self.shard_failures:
                failed_shards += 1
                continue
            if idx not in self.indices.refreshed:
                continue
            for candidate_id, payload in self.storage.get(idx, {}).items():
                if doc_id is not None and candidate_id != doc_id:
                    continue
                if wanted_ids is not None and candidate_id not in wanted_ids:
                    continue
                hit = {"_index": idx, "_id": candidate_id}
                if stored_fields:
                    hit["fields"] = {
                        f: [payload[f]] for f in stored_fields if f in payload
                    }
                hits.append(hit)

        return {
            "hits": {
                "total": {"value": len(hits), "relation": "eq"},
                "hits": hits,
            },
            "_shards": {
                "total": len(indices),
                "successful": len(indices) - failed_shards,
                "failed": failed_shards,
            },
        }
