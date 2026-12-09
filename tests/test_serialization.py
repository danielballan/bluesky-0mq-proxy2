import json
from pathlib import Path

import numpy as np
import pytest

from bluesky_0mq_proxy2.serialization import safe_json_dump


def test_supported_types():
    doc = {
        "float64": np.float64(1.5),
        "int32": np.int32(3),
        "array": np.arange(4).reshape(2, 2),
        "float16": np.ones(2, dtype=np.float16),  # Not natively supported by orjson.
        "object": np.array([1, "a"], dtype=object),
        "bytes": b"\x00\x01",
        "path": Path("/tmp/x"),
    }
    assert json.loads(safe_json_dump(doc)) == {
        "float64": 1.5,
        "int32": 3,
        "array": [[0, 1], [2, 3]],
        "float16": [1.0, 1.0],
        "object": [1, "a"],
        "bytes": "data:application/octet-stream;base64,AAE=",
        "path": "/tmp/x",
    }


def test_nan_and_inf_become_null():
    # A known limitation of JSON (and orjson): NaN is indistinguishable from None.
    doc = {"nan": float("nan"), "inf": np.inf, "array": np.array([1.0, np.nan])}
    assert json.loads(safe_json_dump(doc)) == {"nan": None, "inf": None, "array": [1.0, None]}


def test_non_str_keys_raise():
    with pytest.raises(TypeError):
        safe_json_dump({1: "a"})
