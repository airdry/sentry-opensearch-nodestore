"""Tests for the daily index naming component.

The component is the single authority on daily index names: it constructs
names in UTC from a pattern with placeholders and parses the date component
back out of any name that carries one (with or without a prefix, with or
without a reindex postfix).
"""

from datetime import datetime, timezone

import pytest

from sentry_opensearch_nodestore.naming import DailyIndexNaming, newest_index

DAY = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


def test_default_pattern_without_prefix_produces_date_only_name():
    naming = DailyIndexNaming("sentry-{prefix}-{date}", prefix=None)
    assert naming.index_for(DAY) == "sentry-2024-01-02"


def test_default_pattern_with_prefix_produces_prefixed_name():
    naming = DailyIndexNaming("sentry-{prefix}-{date}", prefix="prod")
    assert naming.index_for(DAY) == "sentry-prod-2024-01-02"


def test_custom_pattern_resolves_prefix_placeholder():
    naming = DailyIndexNaming("logs-{prefix}-{date}", prefix="team1")
    assert naming.index_for(DAY) == "logs-team1-2024-01-02"


def test_custom_pattern_without_prefix_drops_prefix_segment():
    naming = DailyIndexNaming("logs-{prefix}-{date}", prefix=None)
    assert naming.index_for(DAY) == "logs-2024-01-02"


def test_index_name_uses_utc_date_regardless_of_local_timezone():
    # 23:30 UTC on 2024-01-02 is already 2024-01-03 in UTC+1; the name must
    # carry the UTC date.
    late_evening_utc = datetime(2024, 1, 2, 23, 30, tzinfo=timezone.utc)
    naming = DailyIndexNaming("sentry-{date}")
    assert naming.index_for(late_evening_utc) == "sentry-2024-01-02"


def test_unsupported_placeholder_is_rejected_at_construction():
    with pytest.raises(ValueError, match=r"\{shard\}.*\{date\}.*\{prefix\}"):
        DailyIndexNaming("sentry-{shard}-{date}")


def test_malformed_braces_are_rejected_at_construction():
    with pytest.raises(ValueError, match=r"sentry-\{"):
        DailyIndexNaming("sentry-{")


def test_parse_date_roundtrip_without_prefix():
    naming = DailyIndexNaming("sentry-{date}")
    assert naming.parse_date("sentry-2024-01-02") == datetime(
        2024, 1, 2, tzinfo=timezone.utc
    )


def test_parse_date_with_prefix():
    naming = DailyIndexNaming("sentry-{prefix}-{date}", prefix="prod")
    assert naming.parse_date("sentry-prod-2024-01-02") == datetime(
        2024, 1, 2, tzinfo=timezone.utc
    )


def test_parse_date_with_reindex_postfix():
    naming = DailyIndexNaming("sentry-{date}")
    for name in ("sentry-2024-01-02-fixed", "sentry-prod-2024-01-02-reindex"):
        assert naming.parse_date(name) == datetime(2024, 1, 2, tzinfo=timezone.utc)


def test_parse_date_returns_none_for_name_without_date():
    naming = DailyIndexNaming("sentry-{date}")
    assert naming.parse_date("sentry-alias-target") is None


def test_parse_date_returns_none_for_invalid_calendar_date():
    naming = DailyIndexNaming("sentry-{date}")
    assert naming.parse_date("sentry-2024-13-45") is None


def test_newest_index_picks_the_most_recent_daily_index():
    names = ["sentry-2024-01-01", "sentry-2024-01-02", "sentry-2023-12-31"]
    assert newest_index(names) == "sentry-2024-01-02"


def test_newest_index_handles_prefixes_and_postfixes():
    names = ["sentry-prod-2024-01-01-reindex", "sentry-prod-2024-01-02"]
    assert newest_index(names) == "sentry-prod-2024-01-02"


def test_newest_index_prefers_parseable_names_over_unparseable():
    names = ["sentry-2024-01-01", "sentry-unknown-shape"]
    assert newest_index(names) == "sentry-2024-01-01"


def test_newest_index_is_deterministic_without_parseable_names():
    names = {"sentry-b", "sentry-a"}
    assert newest_index(names) == "sentry-a"


def test_newest_index_of_nothing_is_none():
    assert newest_index([]) is None
