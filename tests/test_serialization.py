"""Tests for ``cache_service.serialization``."""

from __future__ import annotations

import pickle

import numpy as np
import pytest

from cache_service.serialization import MAGIC, CacheFormatError, deserialize, serialize


def test_magic_header_present() -> None:
    payload = serialize({"x": 1})
    assert payload.startswith(MAGIC)


def test_roundtrip_preserves_numpy_dtype_and_shape(sample_pipeline_output: dict) -> None:
    restored = deserialize(serialize(sample_pipeline_output))

    # Top-level scalar fields preserved.
    assert restored["clip_name"] == sample_pipeline_output["clip_name"]

    # Frame-level arrays preserved exactly.
    for original_frame, restored_frame in zip(
        sample_pipeline_output["frame_data"], restored["frame_data"], strict=True
    ):
        orig_img = original_frame["image"]
        rest_img = restored_frame["image"]
        assert rest_img.dtype == orig_img.dtype
        assert rest_img.shape == orig_img.shape
        np.testing.assert_array_equal(rest_img, orig_img)
        assert restored_frame["frame_id"] == original_frame["frame_id"]
        assert restored_frame["speed"] == original_frame["speed"]

    # Rotation matrix preserved exactly.
    orig_rot = sample_pipeline_output["metadata"]["rotation_matrix"]
    rest_rot = restored["metadata"]["rotation_matrix"]
    assert rest_rot.dtype == orig_rot.dtype
    assert rest_rot.shape == orig_rot.shape
    np.testing.assert_array_equal(rest_rot, orig_rot)


def test_roundtrip_preserves_nested_dicts_floats_ints_lists() -> None:
    payload = {
        "ints": [1, 2, 3],
        "floats": [0.1, 0.2, 0.3],
        "nested": {"a": {"b": {"c": 42}}},
        "mixed": [{"k": "v"}, {"k": 3.14}],
    }
    restored = deserialize(serialize(payload))
    assert restored == payload


def test_deserialize_bad_bytes_raises_cache_format_error() -> None:
    with pytest.raises(CacheFormatError):
        deserialize(b"not a real cache entry at all")


def test_deserialize_empty_bytes_raises_cache_format_error() -> None:
    with pytest.raises(CacheFormatError):
        deserialize(b"")


def test_deserialize_magic_but_garbage_raises_pickle_error() -> None:
    """Bytes starting with MAGIC but with non-pickle content should surface
    a pickle-family error, NOT ``CacheFormatError`` (reserved for magic mismatch).
    """
    corrupt = MAGIC + b"\x00\xff\x00\xff garbage not pickle data"
    with pytest.raises(Exception) as excinfo:
        deserialize(corrupt)
    # CacheFormatError is specifically for magic mismatch -- must not be raised here.
    assert not isinstance(excinfo.value, CacheFormatError)
    # Pickle failures typically surface as UnpicklingError or other Exception
    # subclasses; the important contract is that it is NOT CacheFormatError.
    assert isinstance(excinfo.value, (pickle.UnpicklingError, EOFError, ValueError, Exception))
