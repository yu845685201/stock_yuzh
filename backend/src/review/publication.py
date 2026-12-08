"""V1.2 orchestration: capture inputs, seal quantitative evidence, append digest.

No production DDL is performed by report commands. Apply the reviewed migration
explicitly before enabling shadow/versioned mode.
"""

from __future__ import annotations
import copy
import json
import os
import shutil
import tempfile
import time
import uuid
from datetime import datetime, time as day_time
from pathlib import Path
from zoneinfo import ZoneInfo
from ..analysis.data_reader import DataReader
from ..database.connection import DatabaseConnection
from .input_evidence import (
    EvidenceStore,
    canonical,
    content_hash,
    file_hash,
    atomic_write,
    fsync_dir,
    encode,
    decode,
)
from .read_context import CapturedReader, ReplayReader
from .dependency_manifest import dependency_manifest, verify_dependencies
from .contracts import build_fact_bundle
from .semantic_checks import check_semantics
from .aggregator import ReviewAggregator
from .verifier import build_predictions
from .readiness_gate import ReviewReadinessGate


class FrozenConfig:
    def __init__(self, config):
        self.config = config

    def load_config(self):
        return self.config


def _safe_config(config):
    def clean(d):
        if not isinstance(d, dict):
            return d
        return {
            k: clean(v)
            for k, v in d.items()
            if not any(
                x in str(k).lower()
                for x in ("password", "secret", "token", "credential", "database", "api_key")
            )
        }

    return clean(config)


def _write(path, value):
    atomic_write(path, canonical(value))


def validate_artifacts(manifest):
    for name, ref in manifest["artifacts"].items():
        p = Path(ref["path"])
        if not p.is_file() or file_hash(p) != ref["sha256"]:
            raise ValueError("Artifact corrupt or missing: " + name)


def _seal(stage, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    fsync_dir(stage)
    os.rename(stage, destination)
    fsync_dir(destination.parent)


def _manifest(stage, destination, names, **meta):
    result = dict(meta, artifacts={})
    for name in names:
        p = Path(stage) / name
        if not p.is_file():
            raise ValueError("Missing artifact: " + name)
        with p.open("rb") as f:
            os.fsync(f.fileno())
        result["artifacts"][name] = {"path": str(Path(destination) / name), "sha256": file_hash(p)}
    return result


class ReviewPublicationService:
    def __init__(self, config_manager, output_dir=None):
        self.manager = config_manager
        self.config = config_manager.load_config()
        self.root = Path(__file__).resolve().parents[3]
        configured = (
            output_dir or (self.config.get("review") or {}).get("output_dir") or "doc/reports"
        )
        self.output = Path(configured) if Path(configured).is_absolute() else self.root / configured
        self.store = EvidenceStore(self.root / "data/review_inputs/sha256")
        self.db = DatabaseConnection(config_manager, use_pool=False)

    def reconcile(self, anchor_date):
        row = self.db.get_current_review_batch(anchor_date)
        if not row:
            return None
        a = row["artifact_manifest"] or {}
        quant = a.get("quant")
        if quant:
            validate_artifacts(quant)
        digest = a.get("digest")
        if digest:
            validate_artifacts(digest)
        pointer = {
            k: row.get(k)
            for k in (
                "batch_id",
                "anchor_date",
                "kind",
                "qualified_at",
                "quant_sealed_at",
                "digest_sealed_at",
                "quant_manifest_sha256",
                "digest_manifest_sha256",
            )
        }
        pointer.update(completeness=a.get("completeness"), quant=quant, digest=digest)
        _write(self.output / "current" / f"{anchor_date}.json", pointer)
        return row

    def generate(self, as_of=None, publication_mode="shadow", input_cutoff_at=None):
        from .generator import ReviewReportGenerator

        started = time.monotonic()
        try:
            self.db.execute_query(
                "SELECT qualified_at,quant_manifest_sha256,digest_key FROM review_batch LIMIT 0"
            )
        except Exception as error:
            raise ValueError(
                "V1.2 publication schema unavailable; apply the reviewed explicit migration before shadow/versioned use"
            ) from error
        generator = ReviewReportGenerator(self.manager)
        with DataReader(self.manager) as preliminary:
            as_of = preliminary.resolve_as_of(as_of)
            generator._ensure_derived_index(preliminary, as_of)
        input_cutoff = input_cutoff_at or datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
        with CapturedReader(self.manager, self.store) as reader:
            reader.begin_snapshot()
            reader.input_cutoff_at = input_cutoff
            as_of = reader.resolve_as_of(as_of)
            readiness = ReviewReadinessGate(reader, self.config).evaluate(as_of)
            if readiness.get("level") not in ("READY", "DEGRADED_NOTE"):
                raise ValueError("Quant publication blocked: " + str(readiness))
            agg = ReviewAggregator(reader, self.config).aggregate(as_of, use_cache=False)
            agg["readiness"] = readiness
            nxt = agg.get("next_trade_date")
            if not nxt:
                raise ValueError("Missing next A-share trading session")
            inputs = reader.manifest(as_of, input_cutoff)
            reader.conn.rollback()
        config = _safe_config(self.config)
        deps = dependency_manifest(self.root, self.store)
        config_ref = self.store.put(config)
        inputs.update(config_ref=config_ref, dependencies=deps)
        inputs["datasets"] += list(deps["files"].values()) + [config_ref]
        snapshot_id = content_hash(inputs)
        facts = build_fact_bundle(agg)
        predictions = build_predictions(agg, self.config.get("review") or {})
        # Every frozen candidate group retains its status; unavailable is not zero.
        predictions["candidate_groups"] = facts["candidate_groups"]
        gate = check_semantics("", facts, predictions=predictions)
        if not gate["passed"]:
            raise ValueError("Quant gate failed: " + str(gate["errors"]))
        key = content_hash(
            [
                publication_mode,
                as_of,
                input_cutoff,
                snapshot_id,
                deps["code_hash"],
                deps["environment_hash"],
                config,
            ]
        )
        cutoff = datetime.combine(
            datetime.strptime(nxt, "%Y%m%d").date(), day_time(9, 25), ZoneInfo("Asia/Shanghai")
        )
        candidate_id = str(uuid.uuid4())
        with self.db.get_connection() as conn:
            row = self.db.create_versioned_batch_tx(
                conn,
                candidate_id,
                as_of,
                batch_key=key,
                cutoff_at=cutoff,
                input_manifest=inputs,
                snapshot_id=snapshot_id,
                publication_mode=publication_mode,
                facts=encode(facts),
                candidates=encode(facts["candidate_groups"]),
                predictions=encode(predictions),
                config_hash=content_hash(config),
                code_hash=deps["code_hash"],
            )
            conn.commit()
        if row["status"] in ("QUANT_SEALED", "PUBLISHED"):
            return self._result(row, started)
        batch_id = row["batch_id"]
        dest = self.output / "batches" / as_of / batch_id / "quant"
        dest.parent.mkdir(parents=True, exist_ok=True)
        stage = Path(tempfile.mkdtemp(prefix=".quant-", dir=dest.parent))
        blocks = generator._render_blocks(agg, self.config.get("review") or {})
        from .renderer import blocks_to_markdown, blocks_to_html

        stem = "daily_review_" + as_of
        atomic_write(stage / (stem + ".md"), blocks_to_markdown(blocks).encode())
        atomic_write(stage / (stem + ".html"), blocks_to_html("每日复盘 " + as_of, blocks).encode())
        for name, value in {
            "facts.json": facts,
            "lexicon.json": facts["lexicon"],
            "candidates.json": facts["candidate_groups"],
            "predictions.json": predictions,
            "input_manifest.json": inputs,
            "aggregate.json": agg,
            "quant_validation.json": gate,
            stem
            + ".meta.json": {
                "batch_id": batch_id,
                "as_of": as_of,
                "snapshot_id": snapshot_id,
                "input_cutoff_at": input_cutoff,
                "evidence_quality": agg.get("evidence_quality"),
                "readiness": readiness,
            },
        }.items():
            _write(stage / name, value)
        names = [x.name for x in stage.iterdir()]
        manifest = _manifest(
            stage,
            dest,
            names,
            batch_id=batch_id,
            snapshot_id=snapshot_id,
            schema_version="review-quant-v1.2",
            comparison_status="NOT_AVAILABLE",
        )
        _write(stage / "quant_manifest.json", manifest)
        sha = file_hash(stage / "quant_manifest.json")
        _seal(stage, dest)
        validate_artifacts(manifest)
        verification = (agg.get("verification") or {}).get("data") or {}
        daily_payload = None
        if verification.get("prediction_batch_id"):
            daily_payload = encode(verification)
            daily_payload["input_manifest_ref"] = self.store.put(inputs)
        with self.db.get_connection() as conn:
            row = self.db.seal_quant_batch_tx(
                conn,
                batch_id,
                quant_manifest_sha256=sha,
                quant_manifest=manifest,
                quant_validation=gate,
            )
            if daily_payload is not None:
                self.db.insert_verification_version_tx(
                    conn,
                    str(uuid.uuid4()),
                    verification["prediction_batch_id"],
                    as_of,
                    scope="FIRST_PUBLISHED",
                    metric_id="daily_review",
                    horizon="1d",
                    result_snapshot_id=snapshot_id,
                    metric_version="v1.2",
                    payload=daily_payload,
                )
            conn.commit()
        self.reconcile(as_of)
        return self._result(row, started)

    def _result(self, row, started):
        a = row["artifact_manifest"]
        arts = (a.get("quant") or {}).get("artifacts") or {}
        stem = "daily_review_" + row["anchor_date"]
        return {
            "batch_id": row["batch_id"],
            "as_of": row["anchor_date"],
            "kind": row["kind"],
            "status": row["status"],
            "qualified_at": str(row.get("qualified_at")),
            "readiness": {"level": "READY"},
            "duration_seconds": round(time.monotonic() - started, 1),
            **{
                k: arts.get(stem + ext, {}).get("path")
                for k, ext in [
                    ("md_path", ".md"),
                    ("html_path", ".html"),
                    ("meta_path", ".meta.json"),
                ]
            },
        }

    def _quant(self, batch_id):
        row = self.db.get_review_batch(batch_id)
        if not row or row["status"] not in ("QUANT_SEALED", "PUBLISHED"):
            raise ValueError("Batch is not sealed")
        m = (row["artifact_manifest"] or {}).get("quant")
        if not m:
            raise ValueError("Legacy batch has no V1.2 quant manifest")
        path = Path(m["artifacts"]["facts.json"]["path"]).parent / "quant_manifest.json"
        if file_hash(path) != row["quant_manifest_sha256"]:
            raise ValueError("Quant manifest identity mismatch")
        validate_artifacts(m)
        return row, m

    def digest(self, batch_id, note_path):
        from .digest import build_digest
        from .check_digest import validate_digest_bundle

        started = time.monotonic()
        row, quant = self._quant(batch_id)
        note = Path(note_path).read_text()
        facts = json.loads(Path(quant["artifacts"]["facts.json"]["path"]).read_text())
        agg = decode(json.loads(Path(quant["artifacts"]["aggregate.json"]["path"]).read_text()))
        previous = (row.get("artifact_manifest") or {}).get("digest")
        if previous:
            old_note = previous["artifacts"].get(
                "daily_review_" + row["anchor_date"] + "_digest_note.md"
            )
            previous_deps = previous.get("dependencies") or {}
            live_deps = dependency_manifest(self.root, self.store, mode="digest")
            if (
                old_note
                and Path(old_note["path"]).read_text() == note
                and previous_deps.get("code_hash") == live_deps["code_hash"]
                and previous_deps.get("environment_hash") == live_deps["environment_hash"]
            ):
                validate_artifacts(previous)
                return {
                    "batch_id": row["batch_id"],
                    "as_of": row["anchor_date"],
                    "has_interpretation": True,
                    "duration_seconds": 0,
                    "html_path": previous["artifacts"][
                        "daily_review_" + row["anchor_date"] + "_digest.html"
                    ]["path"],
                }
        validation = check_semantics(note, facts, predictions=row["predictions"])
        if not validation["passed"]:
            raise ValueError(str(validation["errors"]))
        deps = dependency_manifest(self.root, self.store, mode="digest")
        key = content_hash(
            [
                batch_id,
                row["quant_manifest_sha256"],
                note,
                deps["code_hash"],
                deps["environment_hash"],
            ]
        )
        done = self.db.execute_query("SELECT * FROM review_batch WHERE digest_key=%s", (key,))
        if done:
            return {
                "batch_id": done[0]["batch_id"],
                "html_path": done[0]["artifact_manifest"]["digest"]["artifacts"][
                    "daily_review_" + row["anchor_date"] + "_digest.html"
                ]["path"],
                "duration_seconds": 0,
                "as_of": row["anchor_date"],
                "has_interpretation": True,
            }
        dest = self.output / "batches" / row["anchor_date"] / batch_id / "digests" / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        stage = Path(tempfile.mkdtemp(prefix=".digest-", dir=dest.parent))
        note_name = "daily_review_" + row["anchor_date"] + "_digest_note.md"
        atomic_write(stage / note_name, note.encode())
        result = build_digest(
            FrozenConfig(_safe_config(self.config)),
            as_of=row["anchor_date"],
            interpretation_path=str(stage / note_name),
            output_dir=str(stage),
            frozen_agg=agg,
            fact_bundle=facts,
        )
        # Retain existing structural checks as well as new semantic rules.
        import yaml

        atomic_write(
            stage / "render_config.yaml",
            yaml.safe_dump(_safe_config(self.config), allow_unicode=True).encode(),
        )
        structure = validate_digest_bundle(
            stage / note_name,
            digest_path=Path(result["html_path"]),
            report_path=Path(
                quant["artifacts"]["daily_review_" + row["anchor_date"] + ".md"]["path"]
            ),
            config_path=stage / "render_config.yaml",
            check_facts=False,
        )
        if not structure["ok"]:
            raise ValueError("Digest structural gate: " + str(structure["structural_failures"]))
        validation["structural_checks"] = structure
        _write(stage / "claim_bindings.json", validation)
        _write(stage / "digest_validation.json", validation)
        manifest = _manifest(
            stage,
            dest,
            [x.name for x in stage.iterdir()],
            quant_manifest_sha256=row["quant_manifest_sha256"],
            source_batch_id=batch_id,
            digest_key=key,
            dependencies=deps,
        )
        _write(stage / "digest_manifest.json", manifest)
        sha = file_hash(stage / "digest_manifest.json")
        if not dest.exists():
            _seal(stage, dest)
        else:
            # Successful file seal may have preceded a failed DB commit.
            if file_hash(dest / "digest_manifest.json") != sha:
                raise ValueError("Digest orphan content conflict")
            shutil.rmtree(stage)
        validate_artifacts(manifest)
        with self.db.get_connection() as conn:
            published = self.db.finalize_digest_batch_tx(
                conn,
                batch_id,
                digest_key=key,
                digest_manifest_sha256=sha,
                digest_manifest=manifest,
                digest_validation=validation,
            )
            conn.commit()
        self.reconcile(row["anchor_date"])
        return dict(
            result,
            batch_id=published["batch_id"],
            kind=published["kind"],
            html_path=manifest["artifacts"][Path(result["html_path"]).name]["path"],
        )

    def replay(self, batch_id):
        row, quant = self._quant(batch_id)
        inputs = row["input_manifest"]
        verify_dependencies(inputs["dependencies"])
        current = dependency_manifest(self.root, self.store)
        if (
            current["code_hash"] != inputs["dependencies"]["code_hash"]
            or current["environment_hash"] != inputs["dependencies"]["environment_hash"]
        ):
            raise ValueError(
                "Replay requires archived source and recorded environment; current implementation differs"
            )
        for ref in inputs["datasets"]:
            EvidenceStore.get(ref)
        config = EvidenceStore.get(inputs["config_ref"])
        reader = ReplayReader(inputs, FrozenConfig(config))
        # Consume captured readiness dependencies before aggregate.
        from .read_context import file_input_context

        with file_input_context(reader):
            readiness = ReviewReadinessGate(reader, config).evaluate(row["anchor_date"])
            agg = ReviewAggregator(reader, config).aggregate(row["anchor_date"], use_cache=False)
        agg["readiness"] = readiness
        archived = decode(
            json.loads(Path(quant["artifacts"]["aggregate.json"]["path"]).read_text())
        )
        if content_hash(agg) != content_hash(archived):
            raise ValueError("Replay aggregate differs from sealed business payload")
        facts = build_fact_bundle(agg)
        pred = build_predictions(agg, config.get("review") or {})
        pred["candidate_groups"] = facts["candidate_groups"]
        if content_hash(facts) != content_hash(row["facts"]) or content_hash(pred) != content_hash(
            row["predictions"]
        ):
            raise ValueError("Replay output differs")
        return {
            "batch_id": batch_id,
            "passed": True,
            "facts_hash": content_hash(facts),
            "predictions_hash": content_hash(pred),
        }

    def verify(self, through=None):
        """Batch-read all due frozen members, archive evaluation inputs, append versions."""
        from .horizon_evaluator import evaluate_horizons
        from .contracts import data

        started = time.monotonic()
        cutoff = datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
        with CapturedReader(self.manager, self.store) as reader:
            reader.begin_snapshot()
            reader.input_cutoff_at = cutoff
            through = reader.resolve_as_of(through)
            rows = reader._query(
                "SELECT batch_id,anchor_date,predictions FROM review_batch "
                "WHERE is_original_first=TRUE AND status IN ('QUANT_SEALED','PUBLISHED') "
                "AND qualified_at<=cutoff_at AND anchor_date<=%s "
                "AND artifact_manifest->>'publication_contract_version'='v1.2' "
                "AND input_manifest->>'replay_capability'='REPLAYABLE' ORDER BY anchor_date",
                (through,),
            )
            if not rows:
                return {"through": through, "evaluations": 0, "pending": 0}
            anchors = [str(r[1]) for r in rows]
            sessions = reader.trading_days(through, min(anchors))
            codes = sorted(
                {
                    str(x.get("ts_code") or x.get("code"))
                    for _, _, p in rows
                    for members in (p.get("candidates") or {}).values()
                    for x in members
                }
            )
            panel = (
                reader.load_kline(
                    ["open", "high", "low", "close", "raw_close", "volume"],
                    through,
                    start_date=min(anchors),
                    ts_codes=codes,
                )
                if codes
                else None
            )
            evidence = reader.manifest(through, cutoff)
            reader.conn.rollback()
        deps = dependency_manifest(self.root, self.store)
        evidence["dependencies"] = deps
        evidence["datasets"] += list(deps["files"].values())
        evidence_ref = self.store.put(evidence)
        snapshot = content_hash([evidence["reads"], deps["code_hash"], deps["environment_hash"]])
        bars = [] if panel is None else panel.to_dict("records")
        for bar in bars:
            close, raw = bar.get("close"), bar.get("raw_close")
            if close and raw and float(raw) > 0 and float(close) > 0:
                bar["adj_factor"] = float(close) / float(raw)
                for name in ("open", "high", "low", "close"):
                    if bar.get(name) is not None:
                        bar["raw_" + name] = float(bar[name]) / bar["adj_factor"]
            # The daily schema does not prove board/date price-limit parameters.
            # Preserve INSUFFICIENT_EXECUTION_DATA instead of fabricating execution.
        n = pending = 0
        for batch_id, anchor, prediction in rows:
            cohorts = {
                name: {
                    "anchor_date": anchor,
                    "ts_codes": [str(r.get("ts_code") or r.get("code")) for r in members],
                    "invalidation_raw": {
                        str(r.get("ts_code") or r.get("code")): r["invalidation_raw"]
                        for r in members
                        if r.get("invalidation_raw") is not None
                    },
                }
                for name, members in (prediction.get("candidates") or {}).items()
                if (prediction.get("candidate_groups") or {})
                .get(name, {})
                .get("publication_status")
                in ("PUBLISHED", "VALID_EMPTY")
            }
            for name, cohort in cohorts.items():
                horizons = (1, 5, 20, 60) if name == "CHAN" else (1, 5, 20)
                for result in evaluate_horizons(
                    {name: cohort}, bars, sessions, through, snapshot, horizons
                ):
                    if not result["evaluation_date"]:
                        pending += 1
                        continue
                    existing = self.db.execute_query(
                        "SELECT payload FROM review_verification_version WHERE prediction_batch_id=%s AND evaluation_date=%s AND scope='FIRST_PUBLISHED' AND metric_id=%s AND horizon=%s AND result_snapshot_id=%s AND metric_version='v1.2'",
                        (
                            batch_id,
                            result["evaluation_date"],
                            name + ".signal_observation",
                            result["horizon"],
                            snapshot,
                        ),
                    )
                    if existing:
                        before = dict(existing[0]["payload"])
                        before.pop("input_manifest_ref", None)
                        if content_hash(before) != content_hash(result):
                            raise ValueError("Verification key content conflict")
                        continue
                    result["input_manifest_ref"] = evidence_ref
                    with self.db.get_connection() as conn:
                        self.db.insert_verification_version_tx(
                            conn,
                            str(uuid.uuid4()),
                            batch_id,
                            result["evaluation_date"],
                            scope="FIRST_PUBLISHED",
                            metric_id=name + ".signal_observation",
                            horizon=result["horizon"],
                            result_snapshot_id=snapshot,
                            metric_version="v1.2",
                            payload=result,
                        )
                        conn.commit()
                    n += 1
        return {
            "through": through,
            "evaluations": n,
            "pending": pending,
            "duration_seconds": round(time.monotonic() - started, 1),
        }

    def resume_quant(self, batch_id):
        """Recover an orphan seal; eligibility is re-evaluated at the new commit."""
        row = self.db.get_review_batch(batch_id)
        if not row:
            raise ValueError("Unknown batch")
        quant_dir = self.output / "batches" / row["anchor_date"] / batch_id / "quant"
        manifest = json.loads((quant_dir / "quant_manifest.json").read_text())
        if (
            manifest.get("batch_id") != batch_id
            or manifest.get("snapshot_id") != row["snapshot_id"]
        ):
            raise ValueError("Recovery identity mismatch")
        validate_artifacts(manifest)
        for ref in row["input_manifest"]["datasets"]:
            EvidenceStore.get(ref)
        validation = json.loads((quant_dir / "quant_validation.json").read_text())
        with self.db.get_connection() as conn:
            result = self.db.seal_quant_batch_tx(
                conn,
                batch_id,
                quant_manifest_sha256=file_hash(quant_dir / "quant_manifest.json"),
                quant_manifest=manifest,
                quant_validation=validation,
            )
            conn.commit()
        self.reconcile(row["anchor_date"])
        return self._result(result, time.monotonic())

    def check_digest(self, batch_id):
        row, quant = self._quant(batch_id)
        digest = (row["artifact_manifest"] or {}).get("digest")
        if not digest:
            raise ValueError("No published digest for batch")
        parent = Path(next(iter(digest["artifacts"].values()))["path"]).parent
        if file_hash(parent / "digest_manifest.json") != row["digest_manifest_sha256"]:
            raise ValueError("Digest manifest identity mismatch")
        validate_artifacts(digest)
        note = Path(
            digest["artifacts"]["daily_review_" + row["anchor_date"] + "_digest_note.md"]["path"]
        ).read_text()
        facts = json.loads(Path(quant["artifacts"]["facts.json"]["path"]).read_text())
        return check_semantics(note, facts, predictions=row["predictions"])
