"""Serialize documents to JSON.

Adapted from ``tiled.utils.safe_json_dump`` in https://github.com/bluesky/tiled
(BSD 3-Clause, Copyright (c) 2021, Brookhaven National Laboratory).
"""

import base64
import sys
from pathlib import Path

import orjson


def safe_json_dump(content):
    """Serialize ``content`` to JSON, handling numpy, bytes and paths.

    Numpy arrays and scalars are serialized natively by orjson. Arrays with
    dtypes orjson does not support fall back to (possibly nested) lists.

    Parameters
    ----------
    content : object
        Anything JSON-serializable, plus numpy arrays and scalars, bytes
        (encoded as a base64 data URI) and `pathlib.Path` (as a string).

    Returns
    -------
    bytes
        UTF-8 encoded JSON.
    """

    def default(content):
        if isinstance(content, bytes):
            return f"data:application/octet-stream;base64,{base64.b64encode(content).decode('utf-8')}"
        if isinstance(content, Path):
            return str(content)
        # No need to import numpy if it hasn't been used already.
        numpy = sys.modules.get("numpy", None)
        if numpy is not None and isinstance(content, numpy.ndarray):
            # OPT_SERIALIZE_NUMPY hit an edge case. Convert to a Python list;
            # orjson recurses on any items that still need help.
            return content.tolist()
        raise TypeError

    return orjson.dumps(content, option=orjson.OPT_SERIALIZE_NUMPY, default=default)
