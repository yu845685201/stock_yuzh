"""One connection snapshot; captured query results replay without a database.

The transcript is an adapter at the database boundary, not a SQL interpreter:
only exactly captured reads are allowed. Each read is content addressed.
"""

from __future__ import annotations
import contextvars
import copy
import json
from contextlib import contextmanager
from pathlib import Path

_FILE_READER = contextvars.ContextVar("review_file_reader", default=None)


@contextmanager
def file_input_context(reader):
    token = _FILE_READER.set(reader)
    try:
        yield
    finally:
        _FILE_READER.reset(token)


def read_input_json(path):
    reader = _FILE_READER.get()
    if reader is not None:
        return reader.read_input_json(path)
    return json.loads(Path(path).read_text(encoding="utf-8"))


from .input_evidence import content_hash, EvidenceStore
from ..analysis.data_reader import DataReader


class CapturedReader(DataReader):
    def __init__(self, config_manager, store, conn=None):
        super().__init__(config_manager, conn)
        self.store = store
        self.records = {}
        self.external_inputs = []
        self.publication_mode = "versioned"

    def __enter__(self):
        self._file_token = _FILE_READER.set(self)
        return self

    def __exit__(self, *args):
        try:
            self.close()
        finally:
            _FILE_READER.reset(self._file_token)

    def read_input_json(self, path):
        key = content_hash(["file", Path(path).name, None])
        if key not in self.records:
            try:
                value = json.loads(Path(path).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                value = None
            self.records[key] = self.store.put(
                {"operation": "file", "path": Path(path).name, "result": value}
            )
        return copy.deepcopy(EvidenceStore.get(self.records[key])["result"])

    def begin_snapshot(self):
        self.conn.rollback()
        self.conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)

    def _capture(self, operation, sql, params, action):
        key = content_hash([operation, sql, params])
        with self.conn.cursor() as cur:
            cur.execute("SAVEPOINT review_input_read")
        try:
            result = action()
        except Exception as error:
            with self.conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT review_input_read")
                cur.execute("RELEASE SAVEPOINT review_input_read")
            # Preserve failure, not potentially sensitive server error text.
            self.records[key] = self.store.put(
                {
                    "operation": operation,
                    "sql": sql,
                    "params": params,
                    "error": {"type": type(error).__name__, "message": str(error)},
                }
            )
            raise
        else:
            with self.conn.cursor() as cur:
                cur.execute("RELEASE SAVEPOINT review_input_read")
            ref = self.store.put(
                {"operation": operation, "sql": sql, "params": params, "result": result}
            )
            if key in self.records and self.records[key] != ref:
                raise ValueError("Non deterministic read inside snapshot")
            self.records[key] = ref
            return result

    def _query(self, sql, params=None):
        return self._capture(
            "query", sql, params, lambda: super(CapturedReader, self)._query(sql, params)
        )

    def _copy(self, sql, params=()):
        return self._capture(
            "copy", sql, params, lambda: super(CapturedReader, self)._copy(sql, params)
        )

    def manifest(self, anchor_date, input_cutoff_at):
        return {
            "schema_version": "review-input-v1.2",
            "anchor_date": anchor_date,
            "input_cutoff_at": input_cutoff_at,
            "evidence_kind": "CAPTURED_AT_BUILD",
            "replay_capability": "REPLAYABLE",
            "reads": self.records,
            "datasets": list(self.records.values()) + self.external_inputs,
        }


class ReplayReader(DataReader):
    def __init__(self, manifest, config_manager=None):
        self.config_manager = config_manager
        self._conn = None
        self.records = manifest["reads"]
        self.publication_mode = "versioned"
        self.input_cutoff_at = manifest.get("input_cutoff_at")
        self.used = set()

    @property
    def conn(self):
        raise RuntimeError("Replay forbids database connections")

    def _read(self, kind, sql, params):
        key = content_hash([kind, sql, params])
        if key not in self.records:
            raise RuntimeError("Undeclared replay dependency: " + key)
        self.used.add(key)
        record = EvidenceStore.get(self.records[key])
        if "error" in record:
            import builtins
            import psycopg2.errors

            error = record["error"]
            cls = getattr(
                psycopg2.errors, error["type"], getattr(builtins, error["type"], RuntimeError)
            )
            raise cls(error["message"])
        return record["result"]

    def read_input_json(self, path):
        return copy.deepcopy(self._read("file", Path(path).name, None))

    def _query(self, sql, params=None):
        return self._read("query", sql, params)

    def _copy(self, sql, params=()):
        return self._read("copy", sql, params)
