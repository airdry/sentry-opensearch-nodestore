"""The single validated configuration object.

All environment settings are read and validated exactly once, at backend
construction. Nothing re-reads the environment afterwards.
"""

import json
import os
from dataclasses import dataclass


def _read_env_int(name: str, default: int) -> int:
    """
    Read an integer environment variable (uppercase only) with a fallback default.
    Raises ValueError if the variable is set but not an integer.
    """
    val = os.getenv(name)
    if val is None or val.strip() == "":
        return default
    try:
        return int(val)
    except ValueError as e:
        raise ValueError(f"{name} must be an integer, got: {val!r}") from e


def _parse_single_index_pattern_from_env() -> list[str]:
    """
    Read exactly one index pattern from SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN.
    Accepts:
      - A plain string like "sentry-*"
      - A JSON array with exactly one item
      - A comma-separated list that must resolve to exactly one item

    Returns a list with one string (OpenSearch expects a list of patterns).
    Raises ValueError if multiple or invalid values are provided.
    """
    env_name = "SENTRY_NODESTORE_OPENSEARCH_INDEX_PATTERN"
    raw = os.getenv(env_name)

    if raw is None or raw.strip() == "":
        return ["sentry-*"]

    raw = raw.strip()

    if raw.startswith("["):
        try:
            arr = json.loads(raw)
        except Exception as e:
            raise ValueError(
                f"{env_name} must be a single pattern string "
                "or a JSON array with one string"
            ) from e
        if not isinstance(arr, list) or not arr:
            raise ValueError(f"{env_name} must be a non-empty JSON array")
        if len(arr) != 1:
            raise ValueError(
                f"{env_name} must contain exactly one pattern; got {len(arr)}"
            )
        value = str(arr[0]).strip()
        if not value:
            raise ValueError(f"{env_name} contains an empty pattern")
        return [value]

    if "," in raw:
        parts = [p.strip() for p in raw.split(",") if p.strip()]
        if len(parts) != 1:
            raise ValueError(
                f"{env_name} must contain exactly one pattern (no multiple values)"
            )
        return [parts[0]]

    return [raw]


@dataclass(frozen=True)
class OpenSearchConfig:
    """Validated OpenSearch settings read once from the environment."""

    number_of_shards: int
    number_of_replicas: int
    index_patterns: list[str]
    index_codec: str
    index_prefix: str | None

    @classmethod
    def from_env(cls) -> "OpenSearchConfig":
        """Read and validate every supported environment variable."""
        codec = os.getenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_CODEC", "").strip()
        prefix = os.getenv("SENTRY_NODESTORE_OPENSEARCH_INDEX_PREFIX", "").strip()
        return cls(
            number_of_shards=_read_env_int(
                "SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_SHARDS", 3
            ),
            number_of_replicas=_read_env_int(
                "SENTRY_NODESTORE_OPENSEARCH_NUMBER_OF_REPLICA", 1
            ),
            index_patterns=_parse_single_index_pattern_from_env(),
            index_codec=codec or "zstd",
            index_prefix=prefix or None,
        )
