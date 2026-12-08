"""Content addressed, typed input evidence. No pickle or live fallback on replay."""

from __future__ import annotations
import dataclasses
import datetime as dt
import decimal
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import pandas as pd


def encode(value):
    if dataclasses.is_dataclass(value):
        return encode(dataclasses.asdict(value))
    if isinstance(value, pd.DataFrame):
        return {
            "__type__": "frame",
            "columns": list(value.columns),
            "data": encode(value.values.tolist()),
            "dtypes": [str(x) for x in value.dtypes],
        }
    if isinstance(value, dict):
        return {str(k): encode(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [encode(v) for v in value]
    if isinstance(value, set):
        return sorted((encode(v) for v in value), key=lambda x: json.dumps(x, sort_keys=True))
    if isinstance(value, (dt.datetime, dt.date, decimal.Decimal)):
        return {"__type__": type(value).__name__, "value": str(value)}
    if value is pd.NA or value is pd.NaT:
        return None
    if hasattr(value, "item"):
        return encode(value.item())
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError(f"Unsupported input type: {type(value).__name__}")


def decode(value):
    if isinstance(value, list):
        return [decode(v) for v in value]
    if not isinstance(value, dict):
        return value
    kind = value.get("__type__")
    if kind == "frame":
        f = pd.DataFrame(decode(value["data"]), columns=value["columns"])
        for c, dtype in zip(f.columns, value["dtypes"]):
            if dtype != "object":
                f[c] = f[c].astype(dtype)
        return f
    if kind == "datetime":
        return dt.datetime.fromisoformat(value["value"])
    if kind == "date":
        return dt.date.fromisoformat(value["value"])
    if kind == "Decimal":
        return decimal.Decimal(value["value"])
    return {k: decode(v) for k, v in value.items()}


def canonical(value):
    return json.dumps(
        encode(value), sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


def content_hash(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def file_hash(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def atomic_write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    import tempfile

    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".review-")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
        fsync_dir(path.parent)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def fsync_dir(path):
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class EvidenceStore:
    def __init__(self, root):
        self.root = Path(root)

    def put(self, value):
        raw = canonical(value)
        sha = hashlib.sha256(raw).hexdigest()
        p = self.root / sha[:2] / (sha + ".json.gz")
        if not p.exists():
            atomic_write(p, gzip.compress(raw, mtime=0))
        elif hashlib.sha256(gzip.decompress(p.read_bytes())).hexdigest() != sha:
            raise ValueError("Corrupt input object: " + sha)
        return {"content_hash": sha, "immutable_uri": str(p.resolve())}

    @staticmethod
    def get(ref):
        raw = gzip.decompress(Path(ref["immutable_uri"]).read_bytes())
        if hashlib.sha256(raw).hexdigest() != ref["content_hash"]:
            raise ValueError("Input evidence hash mismatch")
        return decode(json.loads(raw))
