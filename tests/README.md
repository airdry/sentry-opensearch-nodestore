# Test Guide

All commands below are [mise](https://mise.jdx.dev/) tasks defined in `mise.toml`, which pins Python and every check tool. `mise install` followed by `mise run setup` reproduces the environment; nothing else needs to be installed by hand.

## Unit tests

- Fast and offline.
- No real OpenSearch required (tests use fakes).
- Sentry dependency is stubbed in `tests/conftest.py` so you don’t need to install the full Sentry package.

```sh
mise run test
```

## Integration tests

- Opt-in: tests are marked `integration` (registered in `tests/conftest.py`) and only run when the environment variable `RUN_INTEGRATION_TESTS` is set to `1` (also accepted: `true`, `yes`, `on`); otherwise they are deselected.
- Use the Docker Compose setup in `tests/docker-compose.yml` (OpenSearch 3.10.x):
  - HTTP (no auth) on `localhost:9200`
  - HTTPS (requires auth) on `localhost:9201`
- Credentials come from the environment, never from committed files:
  - `OPENSEARCH_TEST_ADMIN_USER` (default `admin`)
  - `OPENSEARCH_TEST_ADMIN_PASSWORD` (default `ChangeMe123!` — a throwaway placeholder for the local compose cluster only; override it and pass the same value to `mise run compose-up` and `mise run test-integration`)
- To override credentials without exporting anything, create a gitignored `.env` file in the repository root — mise loads it for every task, and docker compose picks the same values up:

```sh
printf 'OPENSEARCH_TEST_ADMIN_PASSWORD=Sup3r-Secret-Test-Pw!\n' > .env
mise run compose-up && mise run test-integration && mise run compose-down
```
- Verify connectivity and the backend’s basic read/write behavior against real OpenSearch.

```sh
mise run compose-up          # start the cluster and wait until healthy
mise run test-integration    # sets RUN_INTEGRATION_TESTS=1 and runs -m integration
mise run compose-down        # stop the cluster and drop its volumes
```

## Quality gates

One aggregate command runs every check; it is the same command CI calls (`.github/workflows/ci.yml` runs it on every push and pull request):

```sh
mise run check
```

| Task           | Check                                                     |
| -------------- | --------------------------------------------------------- |
| `lint`         | `ruff check .` (pycodestyle, pyflakes, isort, pyupgrade, bugbear) |
| `format-check` | `ruff format --check .`                                   |
| `deps`         | `deptry .` (unused, missing and transitive dependencies)   |
| `typecheck`    | `ty check` against the project `.venv`                    |
| `test`         | offline unit suite                                         |
| `compat-test`  | offline suite on a given Python version, e.g. `mise run compat-test 3.10` (CI runs it on the declared minimum and the current Python) |

Safe autofixes (import order, unused imports, formatting):

```sh
mise run fix
```

Rules are never disabled or narrowed to get a change through. Fix the finding, or record it as explained below.

### Tool choices

- **Ruff** is the single linter and formatter; it replaced the separate formatter (`black`) and the outdated linter pin.
- **deptry** checks dependency hygiene. `sentry` is ignored for the missing-dependency rule because it is the host application this backend plugs into, not a dependency of the package. `opensearch-py` is mapped to its import name `opensearchpy` because the distribution ships no top-level-module metadata.
- **ty** is the type checker: a native binary, configured in `pyproject.toml`, with a built-in diagnostic baseline. It was chosen over pyright after checking that both are current; ty needs no Node runtime and reads the poetry `.venv` directly.

### Type-check baseline

`ty-baseline.json` records the diagnostics that are known and accepted. It must not grow to silence a new finding. Current entries:

- `sentry_opensearch_nodestore/backend.py`: `sentry.nodestore.base` cannot be resolved because Sentry is not installed in the development environment.
- `tests/conftest.py`: attributes assigned dynamically on the stub `ModuleType` objects that replace Sentry and `opensearchpy` when they are absent.
- `tests/real_sentry_base.py`: the same dynamic-stub category — the loader builds stand-in `sentry_sdk`/`django`/`sentry` modules and assigns attributes on them at runtime, plus a few diagnostics from the module-registry snapshot logic in `install_sentry_fixtures`.
- `tests/test_integration_opensearch.py`: `pytest.skip(reason)` calls reported against the wrong overload of the decorator that pytest 8.4 wraps `skip` in; the calls are correct.

`tests/fixtures/sentry/` (verbatim Sentry release snapshots used by the contract tests) is excluded from ruff, deptry and ty: the snapshots reference django/sentry_sdk that only exist as runtime stubs.

Regenerate after a deliberate change to the accepted set:

```sh
ty check --baseline ty-baseline.json --update-baseline
```

### Skipped entries

- Django-specific rewrite rules: the package has no Django code or models.
- Security rules for model-loading code: the package loads no models or untrusted artifacts.
