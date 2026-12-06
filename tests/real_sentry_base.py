# tests/real_sentry_base.py
"""Load the real Sentry ``NodeStorage`` base class from pinned release snapshots.

The snapshots under ``tests/fixtures/sentry/<release>/`` are verbatim copies of
``src/sentry/nodestore/base.py`` (and, for 25.x/26.x where it became a shim,
``src/sentry/services/nodestore/base.py``) from tagged releases of
getsentry/sentry. Sentry itself is not pip-installable, so the loader stands
in small fakes for the dependencies the base class imports (sentry_sdk spans,
Django caches, Sentry metrics/options) and executes the real class source.
"""

import functools
import importlib
import importlib.util
import json
import sys
import types
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures" / "sentry"

# One pinned release per supported Sentry line (README claim: 24.x / 25.x / 26.x).
SUPPORTED_SENTRY_LINES = ("24.12.2", "25.12.1", "26.11.0")


class _FakeSpan:
    def set_tag(self, *args, **kwargs):
        pass

    set_attribute = set_tag

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


def _passthrough_decorator(func=None, **kwargs):
    """No-op decorator usable both bare (@trace) and parameterised (@trace(...))."""
    if func is None:
        return lambda f: f
    return func


def _make_sentry_sdk_stub():
    """sentry_sdk stand-in: spans and tracing decorators become no-ops."""
    sentry_sdk = types.ModuleType("sentry_sdk")
    sentry_sdk.start_span = lambda *a, **kw: _FakeSpan()

    tracing = types.ModuleType("sentry_sdk.tracing")
    tracing.trace = _passthrough_decorator
    sentry_sdk.tracing = tracing

    traces = types.ModuleType("sentry_sdk.traces")
    traces.start_span = lambda *a, **kw: _FakeSpan()
    traces.trace = _passthrough_decorator
    sentry_sdk.traces = traces
    return sentry_sdk


def _make_django_stub():
    """Django cache stand-ins: the nodestore cache stays disabled."""

    core_cache = types.ModuleType("django.core.cache")
    core_cache.BaseCache = type("BaseCache", (), {})
    core_cache.InvalidCacheBackendError = type(
        "InvalidCacheBackendError", (Exception,), {}
    )

    def _raise_invalid(self, key):
        raise core_cache.InvalidCacheBackendError("no cache in the contract test")

    def _raise_invalid(self, key):
        raise core_cache.InvalidCacheBackendError("no cache in the contract test")

    core_cache.caches = type("Caches", (), {"__getitem__": _raise_invalid})()

    utils_functional = types.ModuleType("django.utils.functional")
    utils_functional.cached_property = functools.cached_property

    django_core = types.ModuleType("django.core")
    django_core.cache = core_cache
    django_utils = types.ModuleType("django.utils")
    django_utils.functional = utils_functional
    django = types.ModuleType("django")
    django.__path__ = []  # mark as package so submodule imports resolve
    django.core = django_core
    django.utils = django_utils

    modules = {
        "django": django,
        "django.core": django_core,
        "django.core.cache": core_cache,
        "django.utils": django_utils,
        "django.utils.functional": utils_functional,
    }
    return modules


def _make_sentry_package_stub():
    """sentry package stand-ins: options, utils.json, utils.metrics, Service."""
    options = types.ModuleType("sentry.options")
    options.get = lambda *a, **kw: None

    utils_json = types.ModuleType("sentry.utils.json")

    class JSONEncoder(json.JSONEncoder):
        # Sentry's encoder accepts a legacy `encoding` kwarg (Python 2 compat).
        def __init__(self, *args, encoding=None, **kwargs):
            super().__init__(*args, **kwargs)

    utils_json.JSONEncoder = JSONEncoder
    utils_json.loads = json.loads

    utils_metrics = types.ModuleType("sentry.utils.metrics")
    utils_metrics.wraps = lambda *a, **kw: lambda f: f
    utils_metrics.incr = lambda *a, **kw: None
    utils_metrics.distribution = lambda *a, **kw: None

    utils_services = types.ModuleType("sentry.utils.services")
    utils_services.Service = type("Service", (), {})

    utils = types.ModuleType("sentry.utils")
    utils.json = utils_json
    utils.metrics = utils_metrics
    utils.services = utils_services

    sentry_pkg = types.ModuleType("sentry")
    sentry_pkg.options = options
    sentry_pkg.utils = utils

    modules = {
        "sentry": sentry_pkg,
        "sentry.options": options,
        "sentry.utils": utils,
        "sentry.utils.json": utils_json,
        "sentry.utils.metrics": utils_metrics,
        "sentry.utils.services": utils_services,
    }
    return modules


# Everything install_sentry_fixtures may replace or create.
_MANAGED_MODULES = [
    "sentry_sdk",
    "django",
    "sentry",
    "sentry.options",
    "sentry.utils",
    "sentry.utils.json",
    "sentry.utils.metrics",
    "sentry.utils.services",
    "sentry.services",
    "sentry.services.nodestore",
    "sentry.services.nodestore.base",
    "sentry.nodestore",
    "sentry.nodestore.base",
]


def _load_module_from_source(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_real_node_storage(version: str) -> type:
    """Register the real ``sentry.nodestore.base`` for a pinned release.

    Callers should go through :func:`install_sentry_fixtures`, which restores
    the modules this replaces.
    """
    root = FIXTURES / version
    stubs = {
        "sentry_sdk": _make_sentry_sdk_stub(),
        **_make_django_stub(),
        **_make_sentry_package_stub(),
    }
    for name, module in stubs.items():
        sys.modules[name] = module

    if version.startswith(("25.", "26.")):
        # The base module is a shim re-exporting sentry.services.nodestore.base.
        services_pkg = types.ModuleType("sentry.services")
        services_nodestore = types.ModuleType("sentry.services.nodestore")
        sys.modules["sentry.services"] = services_pkg
        sys.modules["sentry.services.nodestore"] = services_nodestore
        services_pkg.nodestore = services_nodestore
        _load_module_from_source(
            "sentry.services.nodestore.base",
            root / "sentry/services/nodestore/base.py",
        )
    nodestore_pkg = types.ModuleType("sentry.nodestore")
    sys.modules["sentry.nodestore"] = nodestore_pkg
    base = _load_module_from_source(
        "sentry.nodestore.base",
        root / "sentry/nodestore/base.py",
    )
    return base.NodeStorage


def install_sentry_fixtures(version: str):
    """Replace the conftest stub with the real base class for one release.

    Returns ``(install, uninstall)``; ``install()`` reloads the backend module
    against the real base and returns ``(RealNodeStorage, BackendClass)``,
    ``uninstall()`` restores the previous module state.
    """
    snapshot = {name: sys.modules.get(name) for name in _MANAGED_MODULES}

    def install():
        real = load_real_node_storage(version)
        backend = importlib.import_module("sentry_opensearch_nodestore.backend")
        importlib.reload(backend)
        return real, backend.OpenSearchNodeStorage

    def uninstall():
        for name, module in snapshot.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        importlib.reload(importlib.import_module("sentry_opensearch_nodestore.backend"))

    return install, uninstall
