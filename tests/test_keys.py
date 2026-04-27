"""Tests for ``cache_service.keys.make_cache_key``."""

from __future__ import annotations

import re

from cache_service.keys import make_cache_key

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


def test_deterministic_same_inputs() -> None:
    assert make_cache_key("clip_a", "v1") == make_cache_key("clip_a", "v1")


def test_version_change_busts_key() -> None:
    assert make_cache_key("clip_a", "v1") != make_cache_key("clip_a", "v2")


def test_different_clip_name_different_key() -> None:
    assert make_cache_key("clip_a", "v1") != make_cache_key("clip_b", "v1")


def test_output_is_64_char_lowercase_hex() -> None:
    key = make_cache_key("clip_a", "v1")
    assert _HEX64.match(key), f"expected 64-char lowercase hex, got {key!r}"


def test_accepts_str_inputs() -> None:
    # Basic type-safety smoke test: pure strings should not raise.
    assert isinstance(make_cache_key("clip", "v1"), str)


def test_empty_clip_name_is_valid() -> None:
    """Empty clip_name should still produce a valid key (no fail)."""
    key = make_cache_key("", "v1")
    assert _HEX64.match(key)
    # And it's different from a non-empty clip with the same version.
    assert key != make_cache_key("x", "v1")


def test_empty_version_is_valid() -> None:
    """Empty version should still produce a valid key (no fail)."""
    key = make_cache_key("clip_a", "")
    assert _HEX64.match(key)
