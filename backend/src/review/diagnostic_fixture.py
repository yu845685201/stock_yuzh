"""Explicit research rebuild fixture; never creates or recovers original first identity."""

import json
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from .input_evidence import EvidenceStore, atomic_write, canonical, content_hash, decode
from .read_context import CapturedReader, ReplayReader
from .dependency_manifest import dependency_manifest, verify_dependencies
from .aggregator import ReviewAggregator
from .publication import _safe_config, FrozenConfig
from .readiness_gate import ReviewReadinessGate


def export_fixture(manager, as_of, directory):
    directory = Path(directory)
    if directory.exists():
        raise FileExistsError("Fixture destination must be new")
    directory.mkdir(parents=True)
    store = EvidenceStore(directory / "objects")
    config = _safe_config(manager.load_config())
    cutoff = datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
    with CapturedReader(manager, store) as reader:
        reader.begin_snapshot()
        reader.input_cutoff_at = cutoff
        as_of = reader.resolve_as_of(as_of)
        readiness = ReviewReadinessGate(reader, config).evaluate(as_of)
        agg = ReviewAggregator(reader, config).aggregate(as_of, use_cache=False)
        agg["readiness"] = readiness
        inputs = reader.manifest(as_of, cutoff)
        reader.conn.rollback()
    root = Path(__file__).resolve().parents[3]
    inputs.update(
        evidence_kind="RESEARCH_REBUILD",
        dependencies=dependency_manifest(root, store),
        config_ref=store.put(config),
    )
    fixture = {
        "schema_version": "review-fixture-v1.2",
        "evidence_kind": "RESEARCH_REBUILD",
        "input_manifest": inputs,
        "expected_aggregate": store.put(agg),
    }
    atomic_write(directory / "fixture.json", canonical(fixture))
    return {"fixture": str(directory / "fixture.json"), "evidence_kind": "RESEARCH_REBUILD"}


def replay_fixture(path):
    path = Path(path)
    if path.is_dir():
        path = path / "fixture.json"
    fixture = json.loads(path.read_text())

    # Resolve immutable objects by their content identity so exported fixtures can move.
    def relocate(v):
        if isinstance(v, list):
            return [relocate(x) for x in v]
        if isinstance(v, dict):
            v = {k: relocate(x) for k, x in v.items()}
            if "content_hash" in v and "immutable_uri" in v:
                sha = v["content_hash"]
                v["immutable_uri"] = str(path.parent / "objects" / sha[:2] / (sha + ".json.gz"))
            return v
        return v

    fixture = relocate(fixture)
    inputs = fixture["input_manifest"]
    verify_dependencies(inputs["dependencies"])
    current = dependency_manifest(
        Path(__file__).resolve().parents[3], EvidenceStore(path.parent / "objects")
    )
    if (current["code_hash"], current["environment_hash"]) != (
        inputs["dependencies"]["code_hash"],
        inputs["dependencies"]["environment_hash"],
    ):
        raise ValueError("Use recorded source/environment to replay this fixture")
    config = EvidenceStore.get(inputs["config_ref"])
    reader = ReplayReader(inputs, FrozenConfig(config))
    from .read_context import file_input_context

    with file_input_context(reader):
        readiness = ReviewReadinessGate(reader, config).evaluate(inputs["anchor_date"])
        agg = ReviewAggregator(reader, config).aggregate(inputs["anchor_date"], use_cache=False)
    agg["readiness"] = readiness
    if content_hash(agg) != content_hash(EvidenceStore.get(fixture["expected_aggregate"])):
        raise ValueError("Offline fixture output differs")
    return {
        "passed": True,
        "evidence_kind": fixture["evidence_kind"],
        "aggregate_hash": content_hash(agg),
    }
