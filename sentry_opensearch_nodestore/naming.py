"""Authoritative daily index naming.

One component both constructs and parses daily index names in UTC. It
locates the date component by pattern, not by a fixed token position, so
names with an optional index prefix and reindex postfixes (``-fixed``,
``-reindex``) parse correctly.
"""

import re
from collections.abc import Iterable
from datetime import datetime, timezone

DATE_PLACEHOLDER = "{date}"
PREFIX_PLACEHOLDER = "{prefix}"
SUPPORTED_PLACEHOLDERS = ("date", "prefix")

# A calendar date surrounded by non-digits, e.g. 2024-01-02 inside
# "sentry-prod-2024-01-02-reindex".
_DATE_RE = re.compile(r"(?<!\d)\d{4}-\d{2}-\d{2}(?!\d)")
_PLACEHOLDER_RE = re.compile(r"\{(\w+)\}")


def _parse_date(index_name: str) -> datetime | None:
    match = _DATE_RE.search(index_name)
    if match is None:
        return None
    try:
        return datetime.strptime(match.group(0), "%Y-%m-%d").replace(
            tzinfo=timezone.utc
        )
    except ValueError:
        return None


def newest_index(names: Iterable[str]) -> str | None:
    """
    Return the most recent daily index among ``names``, deterministically.

    Names are compared by their parsed UTC date, so prefixed and postfixed
    names compete equally. Names without a parseable date lose to any
    parseable one; when no name parses, the lexicographically first name is
    returned so the choice stays deterministic. Returns None for an empty
    input.
    """
    names = list(names)
    dated = [(date, name) for name in names if (date := _parse_date(name)) is not None]
    if dated:
        return max(dated, key=lambda item: item[0])[1]
    return sorted(names)[0] if names else None


class DailyIndexNaming:
    """Constructs and parses daily index names in UTC.

    The pattern may contain a ``{date}`` placeholder, replaced with the UTC
    day of the write, and an optional ``{prefix}`` placeholder, resolved from
    the configured index prefix. When no prefix is configured, the
    ``{prefix}`` placeholder is dropped together with one adjacent hyphen.
    Any other placeholder is rejected at construction with an actionable
    error instead of failing at first write.
    """

    def __init__(self, pattern: str, prefix: str | None = None):
        found = set(_PLACEHOLDER_RE.findall(pattern))
        unknown = sorted(found - set(SUPPORTED_PLACEHOLDERS))
        if unknown:
            unknown_placeholders = ", ".join(f"{{{name}}}" for name in unknown)
            supported = ", ".join(f"{{{name}}}" for name in SUPPORTED_PLACEHOLDERS)
            raise ValueError(
                f"index pattern {pattern!r} uses unsupported placeholder(s) "
                f"{unknown_placeholders}; supported placeholders: {supported}"
            )

        if prefix:
            self.pattern = pattern.replace(PREFIX_PLACEHOLDER, prefix)
        else:
            self.pattern = pattern.replace(PREFIX_PLACEHOLDER, "").replace("--", "-")

        try:
            # Fail on malformed braces at construction, not at first write.
            self.pattern.format(date="")
        except (ValueError, KeyError) as e:
            raise ValueError(
                f"index pattern {pattern!r} is not a valid daily index pattern: {e}"
            ) from e

    def index_for(self, moment: datetime) -> str:
        """Return the daily index name holding documents written at ``moment``."""
        day = moment.astimezone(timezone.utc).strftime("%Y-%m-%d")
        return self.pattern.format(date=day)

    def parse_date(self, index_name: str) -> datetime | None:
        """
        Return the UTC midnight datetime of the date component in ``index_name``,
        or None when the name carries no parseable date.
        """
        return _parse_date(index_name)
