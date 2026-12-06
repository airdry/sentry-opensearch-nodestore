# sentry-opensearch-nodestore

[![PyPI Version](https://img.shields.io/pypi/v/sentry-opensearch-nodestore.svg)](https://pypi.org/project/sentry-opensearch-nodestore/)
[![CI](https://github.com/airdry/sentry-opensearch-nodestore/actions/workflows/ci.yml/badge.svg)](https://github.com/airdry/sentry-opensearch-nodestore/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Sentry NodeStore backend powered by OpenSearch.

Supported Sentry 24.x / 25.x / 26.x and OpenSearch 2.x / 3.x (requires Python 3.10+; the offline suite is verified on the minimum and the current Python in CI, and the NodeStorage contract is tested against the real Sentry base class of each supported Sentry line).

Use an OpenSearch cluster to store Sentry NodeStore payloads for better scalability and simpler retention (delete old indices) compared to PostgreSQL.

- Stores payloads as compressed, non-indexed data
- Daily indices with optional prefix (e.g., `sentry-YYYY-MM-DD` or `sentry-<prefix>-YYYY-MM-DD`)
- Reads/deletes via alias (default: `sentry`)
- Composable index templates (`/_index_template`)

---

## Why OpenSearch for NodeStore

- Horizontal scalability by adding data nodes
- Sharding and replication for throughput and resilience
- Automatic rebalancing when cluster grows
- Cleanup is fast and reliable by dropping old daily indices (vs. large PostgreSQL tables)

---

## Installation

Install the package for your Sentry deployment.

### Option A: From PyPI

```sh
pip install sentry-opensearch-nodestore
```

### Option B: Rebuild Sentry image with this backend

```dockerfile
FROM getsentry/sentry:25.8.0
RUN pip install sentry-opensearch-nodestore

```
---
## Environment variables
| Variable | Default | Required | Notes |
|---|---:|:---:|---|
| `SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS` | `3` | No | Number of primary shards per daily index. Must be an integer. |
| `SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA` | `1` | No | Number of replicas per daily index. Must be an integer. |
| `SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN` | `sentry-*` | No | Must be a single value (one pattern). Accepts a plain string, a JSON array with exactly one item, or a comma-separated list that resolves to exactly one item. Used for the composable index template. |
| `SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC` | `zstd` | No | Index codec. Use `best_compression` if your cluster doesn’t support `zstd`. |
| `SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX` | — | No | Optional prefix for index names. If set (e.g., `dev`), indices become `sentry-<prefix>-YYYY-MM-DD` (e.g., `sentry-dev-2025-08-29`). If not set, indices are `sentry-YYYY-MM-DD`. |



## Configuration

Set the Sentry NodeStore backend and provide an OpenSearch client. The backend reads its settings from uppercase environment variables (see “Environment variables” below).

### Option A: Use method [self-hosted](https://github.com/getsentry/self-hosted/blob/master/sentry/sentry.conf.example.py)

```python
# sentry.conf.py
import os
from opensearchpy import OpenSearch

# Option 1 (preferred): set these in your process environment (Docker/Compose, systemd, shell)
# Option 2: set here before Sentry constructs the NodeStore:
os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX"] = "dev"          # optional
os.environ["SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS"] = "1"        # default: 3
os.environ["SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA"] = "0"       # default: 1
os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN"] = "sentry-dev-*"  # single value
# Optional (default: zstd). Use best_compression for broad compatibility across cluster versions:
os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC"] = "best_compression"

os_client = OpenSearch(
    ["https://admin:your-strong-password@opensearch:9200"],
    http_compress=True,
    verify_certs=False,   # demo TLS only; in production, verify with a real CA/fingerprint
    timeout=60,
    ssl_show_warn=False,
    # For production TLS, prefer certificate verification or fingerprint pinning:
    # ssl_assert_fingerprint="AA:BB:CC:...:ZZ"
)

SENTRY_NODESTORE = "sentry_opensearch_nodestore.backend.OpenSearchNodeStorage"
SENTRY_NODESTORE_OPTIONS = {
    "es": os_client,
    # Optional overrides:
    # "alias_name": "sentry",
    # "template_name": "sentry",
    # "index": "sentry-{prefix}-{date}",  # default; see "Index naming" below
    # "refresh": False,  # default; set True only if you require read-after-write in-line
}

# Keep Sentry defaults
from sentry.conf.server import *  # noqa

# Ensure the app is importable (if needed for Django discovery)
INSTALLED_APPS = list(INSTALLED_APPS)
INSTALLED_APPS.append("sentry_opensearch_nodestore")
INSTALLED_APPS = tuple(INSTALLED_APPS)

```

### Option B: Use helm chart [sentry](https://github.com/sentry-kubernetes/charts/blob/develop/charts/sentry/values.yaml#L2330)

```yaml
  sentryConfPy: |
    # No Python Extension Config Given
    from opensearchpy import OpenSearch
    os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX"] = "dev"
    os.environ["SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA"] = "0"
    os.environ["SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS"] = "1"
    os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN"] = "sentry-dev-*"
    # Optional (default is zstd):
    os.environ["SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC"] = "best_compression"
    os_client = OpenSearch(
          ['https://admin:your-strong-password@opensearch-host:9200'],
          http_compress=True,
          verify_certs=False,
          timeout=60,
          ssl_show_warn=False  
      )
    SENTRY_NODESTORE = 'sentry_opensearch_nodestore.OpenSearchNodeStorage'
    SENTRY_NODESTORE_OPTIONS = {
        'es': os_client,
        'refresh': False
    }

    INSTALLED_APPS = list(INSTALLED_APPS)
    INSTALLED_APPS.append('sentry_opensearch_nodestore')
    INSTALLED_APPS = tuple(INSTALLED_APPS)
```

## Deploying with the helm chart

When deploying Sentry with the [sentry-kubernetes/charts](https://github.com/sentry-kubernetes/charts/blob/develop/charts/sentry/templates/hooks/sentry-db-init.job.yaml) helm chart, the deployment order matters:

1. **OpenSearch must already be deployed and reachable** from the Sentry pods — the db-init job connects to it during the release.
2. **The composable index template must be created before Sentry connects to it.** The chart's `db-init` hook job runs `sentry upgrade --noinput` (`charts/sentry/templates/hooks/sentry-db-init.job.yaml`, line 81) — that runs the Django migrations but does **not** bootstrap the nodestore. To create the index template during the release, the job must run `sentry upgrade --noinput --with-nodestore` instead: the `--with-nodestore` flag calls `nodestore.backend.bootstrap()` (verified in the Sentry sources of 24.12.2, 25.8.0 and 26.11.0), which for this backend creates the index template from your environment settings. [This fork of the chart](https://github.com/airdry/charts/blob/v2/charts/sentry/templates/hooks/sentry-db-init.job.yaml#L85) shows the exact one-line change to the job command.
3. Only then do the Sentry web/worker pods start reading and writing through the alias.

For the bootstrap inside `db-init` to work, the backend must be installed in the Sentry image and the environment variables from the [configuration guide](#configuration) must be set for the job (the chart passes the release environment to hook jobs).

**What happens when the template is missing** (verified against OpenSearch 3.10.1): the first write still succeeds, but it creates the daily index with cluster defaults (1 shard, 1 replica, default codec) and **without the alias**. Reads and deletes through the alias then fail with `index_not_found_exception`. Creating the template afterwards only affects indices created from that point on — the already-created default index keeps its settings and must be reindexed into a properly templated index (or dropped, losing that day's payloads).

If you prefer not to patch the chart, bootstrap manually once before connecting Sentry — from any pod running the image you built with the backend installed (see installation Option B) and the OpenSearch connection configured:

```sh
kubectl run nodestore-bootstrap --rm -i --restart=Never \
  --image=<your-sentry-image-with-the-backend> -- \
  sentry upgrade --noinput --with-nodestore
```

or call the backend directly:

```sh
kubectl run nodestore-bootstrap --rm -i --restart=Never \
  --image=<your-sentry-image-with-the-backend> -- \
  python -c "
from sentry import nodestore
nodestore.backend.bootstrap()
"
```

## Index naming

The `index` option is a daily index pattern with placeholders:

- `{date}` — replaced with the UTC day of the write (`YYYY-MM-DD`). All index dates are in UTC.
- `{prefix}` — resolved from `SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX`. When no prefix is configured, the placeholder is dropped together with an adjacent hyphen.

The default pattern is `sentry-{prefix}-{date}`, resolving to `sentry-<prefix>-YYYY-MM-DD` (e.g. `sentry-dev-2025-08-29`) or `sentry-YYYY-MM-DD` (e.g. `sentry-2025-08-29`). A custom pattern such as `events-{prefix}-{date}` works the same way for both prefixed and unprefixed deployments.

Any other placeholder (e.g. `sentry-{shard}-{date}`) is rejected at construction with an error naming the supported placeholders — misconfiguration fails at startup, not at first write.

## Retention

`cleanup(cutoff)` deletes daily indices behind the alias whose date is older than the cutoff:

- The date component is parsed out of each index name by the same naming rules as writes, so retention works for prefixed deployments (`sentry-prod-2025-08-28`) and for manually reindexed indices with a postfix (`sentry-prod-2025-08-28-fixed`, `-reindex`).
- Both sides of the comparison are UTC; a naive cutoff is interpreted as UTC, never as the process local time.
- Index names without a parseable date are skipped with a logged reason instead of being deleted.
- On a cluster where the alias does not exist yet (fresh deployment), cleanup completes without an error.

The NodeStorage `ttl` parameter is accepted for interface compatibility and ignored: payloads live in daily indices whose lifetime is governed by retention, not per-document expiry.

## Batch reads

`get_multi` is served by a single cluster round-trip: one `ids` query against the alias retrieving the stored `data` field, instead of a search-plus-get pair per payload. The batch-read hook (`_get_bytes_multi`) follows the same override pattern as the Django and Bigtable backends, so Sentry's deduplication, caching, decoding and subkey handling stay in the base class.

- The result contains an entry for every requested id; missing payloads are `None`.
- When an id exists in more than one daily index, the newest one wins — the same rule as single reads.
- Partial shard failures do not drop the batch: ids whose shards failed come back as `None`.

## Release procedure

Releases are built and published by GitHub Actions (`/.github/workflows/release.yml`); no local build step exists.

1. Make sure the version in `pyproject.toml` (`[project] version`) is the one you want to release.
2. Tag the commit and push the tag:

```sh
git tag v1.2.1
git push origin v1.2.1
```

3. The workflow then runs the aggregate verification gate via the pinned toolchain (`mise install` + `mise run check`), refuses to publish when the tag does not match the declared package version, builds the distribution with the project's build backend (`poetry build`), retains `dist/` as a workflow artifact, and publishes to PyPI.

Publishing uses **PyPI trusted publishing (OIDC)** — no credentials are stored in the repository. One-time setup on PyPI: project → Settings → Publishing → *Add GitHub Trusted Publisher* with the repository owner, repository name, workflow name `release.yml` and the GitHub environment `pypi`. Republishing an already published version is rejected by PyPI, so a stale or repeated tag fails the release instead of overwriting it.

Fallback (if trusted publishing is unavailable): create a PyPI API token scoped to the project, store it as the GitHub secret `PYPI_API_TOKEN`, and add `username: __token__` / `password: ${{ secrets.PYPI_API_TOKEN }}` to the publish step. Credentials are never committed to the repository.

## Bootstrap semantics

`bootstrap()` is safe to run on every Sentry start:

- If the composable index template does not exist, it is created from the current configuration (index pattern, shards, replicas, codec, mappings, alias). Concurrent startup is safe: if another process creates the template first, the losing create is not an error.
- If the template already exists, it is compared against the current configuration. Changed shards, replicas, codec, index pattern, mappings or aliases are reconciled into the template, and a warning naming the drifted parts is logged — reconfiguration takes effect without deleting cluster state by hand, and drift is visible instead of silent.
- A matching template is left untouched (no update call).
