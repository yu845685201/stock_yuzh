"""Versioned publication transitions. Caller owns READ COMMITTED transaction."""

from __future__ import annotations
import copy
import hashlib
import uuid
from datetime import datetime
import psycopg2.extras


class PublicationStateError(RuntimeError):
    pass


def _json(v):
    return psycopg2.extras.Json(v)


def publication_eligibility(row):
    if (
        not row
        or not row.get("is_original_first")
        or row.get("status") not in ("QUANT_SEALED", "PUBLISHED")
    ):
        return "NOT_FORMAL"
    a = row.get("artifact_manifest") or {}
    m = row.get("input_manifest") or {}
    t, cutoff = row.get("qualified_at"), row.get("cutoff_at")
    if a.get("publication_contract_version") == "v1.2" and t and cutoff and t <= cutoff:
        if m.get("replay_capability") == "REPLAYABLE" and m.get("datasets"):
            return "VERSIONED_ELIGIBLE"
    return "LEGACY_UNVERIFIED_CUTOFF"


class V12PublicationMixin:
    @staticmethod
    def _locked(cur, anchor_date):
        if cur.connection.autocommit or cur.connection.isolation_level not in (None, 1):
            raise PublicationStateError("Publication requires a READ COMMITTED transaction")
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("review_pub:" + anchor_date,))

    @staticmethod
    def _row(cur, batch_id, lock=False):
        cur.execute(
            "SELECT * FROM review_batch WHERE batch_id=%s" + (" FOR UPDATE" if lock else ""),
            (batch_id,),
        )
        row = cur.fetchone()
        if not row:
            raise PublicationStateError("Batch not found: " + batch_id)
        return dict(row)

    def create_versioned_batch_tx(
        self,
        conn,
        batch_id,
        anchor_date,
        *,
        batch_key,
        cutoff_at,
        input_manifest,
        snapshot_id,
        publication_mode="versioned",
        facts=None,
        candidates=None,
        predictions=None,
        rules_hash=None,
        config_hash=None,
        code_hash=None,
        skill_hash=None,
    ):
        if publication_mode not in ("shadow", "versioned"):
            raise PublicationStateError("Invalid publication mode")
        if input_manifest.get("replay_capability") != "REPLAYABLE" or not input_manifest.get(
            "datasets"
        ):
            raise PublicationStateError("INPUT_EVIDENCE_INCOMPLETE")
        if not all(
            x.get("content_hash") and x.get("immutable_uri") for x in input_manifest["datasets"]
        ):
            raise PublicationStateError("Input objects must be recoverable")
        artifact = {"publication_contract_version": "v1.2", "mode": publication_mode}
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
            self._locked(c, anchor_date)
            c.execute("SELECT * FROM review_batch WHERE batch_key=%s", (batch_key,))
            old = c.fetchone()
            if old:
                if (
                    old["anchor_date"] != anchor_date
                    or old["snapshot_id"] != snapshot_id
                    or old["facts"] != facts
                    or old["predictions"] != predictions
                    or old["candidates"] != candidates
                    or old["config_hash"] != config_hash
                    or old["code_hash"] != code_hash
                ):
                    raise PublicationStateError("Idempotency key has different content")
                return dict(old)
            c.execute(
                """INSERT INTO review_batch
                (batch_id,anchor_date,kind,status,batch_key,cutoff_at,input_manifest,snapshot_id,
                 facts,candidates,predictions,rules_hash,config_hash,code_hash,skill_hash,artifact_manifest)
                VALUES (%s,%s,'RESEARCH','BUILDING',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (
                    batch_id,
                    anchor_date,
                    batch_key,
                    cutoff_at,
                    _json(input_manifest),
                    snapshot_id,
                    _json(facts),
                    _json(candidates),
                    _json(predictions),
                    rules_hash,
                    config_hash,
                    code_hash,
                    skill_hash,
                    _json(artifact),
                ),
            )
            return dict(c.fetchone())

    def _current_tx(self, c, row):
        if row["kind"] not in ("FIRST", "REVISION", "LEGACY") or row["status"] not in (
            "QUANT_SEALED",
            "PUBLISHED",
        ):
            raise PublicationStateError("Research/unsealed batch cannot become current")
        c.execute(
            "UPDATE review_batch SET is_current=FALSE WHERE anchor_date=%s AND is_current=TRUE",
            (row["anchor_date"],),
        )
        c.execute("UPDATE review_batch SET is_current=TRUE WHERE batch_id=%s", (row["batch_id"],))
        if c.rowcount != 1:
            raise PublicationStateError("Current target not updated")
        row["is_current"] = True

    def seal_quant_batch_tx(
        self,
        conn,
        batch_id,
        *,
        quant_manifest_sha256,
        quant_manifest,
        quant_validation,
        make_current=True,
    ):
        if not quant_validation.get("passed"):
            raise PublicationStateError("Quantitative gate failed")
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
            row = self._row(c, batch_id)
            self._locked(c, row["anchor_date"])
            row = self._row(c, batch_id, True)
            a = row["artifact_manifest"] or {}
            if row["status"] in ("QUANT_SEALED", "PUBLISHED"):
                if row["quant_manifest_sha256"] != quant_manifest_sha256:
                    raise PublicationStateError("Sealed quantitative content differs")
                return row
            if row["status"] != "BUILDING":
                raise PublicationStateError("Invalid quant transition")
            c.execute(
                "SELECT * FROM review_batch WHERE anchor_date=%s AND is_original_first=TRUE FOR UPDATE",
                (row["anchor_date"],),
            )
            first = c.fetchone()
            c.execute(
                "SELECT batch_id FROM review_batch WHERE anchor_date=%s AND is_current=TRUE FOR UPDATE",
                (row["anchor_date"],),
            )
            c.fetchall()
            c.execute("SELECT clock_timestamp() AS t")
            t = c.fetchone()["t"]
            input_time = datetime.fromisoformat(row["input_manifest"]["input_cutoff_at"])
            if input_time.tzinfo is None or input_time > t:
                raise PublicationStateError("Invalid input cutoff")
            formal = (
                a.get("mode") == "versioned"
                and not first
                and row["cutoff_at"]
                and t <= row["cutoff_at"]
            )
            kind = (
                "FIRST"
                if formal
                else ("REVISION" if first and a.get("mode") == "versioned" else "RESEARCH")
            )
            first_id = (
                batch_id
                if formal
                else (first["batch_id"] if first and kind == "REVISION" else None)
            )
            a.update(
                quant=quant_manifest, quant_validation=quant_validation, completeness="QUANT_ONLY"
            )
            c.execute(
                """UPDATE review_batch SET status='QUANT_SEALED',kind=%s,is_original_first=%s,
                first_batch_id=%s,revision_of=%s,qualified_at=%s,quant_sealed_at=%s,published_at=%s,
                quant_manifest_sha256=%s,artifact_manifest=%s WHERE batch_id=%s AND status='BUILDING' RETURNING *""",
                (
                    kind,
                    bool(formal),
                    first_id,
                    first_id if kind == "REVISION" else None,
                    t if formal else None,
                    t,
                    t,
                    quant_manifest_sha256,
                    _json(a),
                    batch_id,
                ),
            )
            row = dict(c.fetchone())
            if make_current and kind in ("FIRST", "REVISION"):
                self._current_tx(c, row)
            return row

    def finalize_digest_batch_tx(
        self,
        conn,
        batch_id,
        *,
        digest_key,
        digest_manifest_sha256,
        digest_manifest,
        digest_validation,
        revision_batch_id=None,
        make_current=True,
    ):
        if not digest_validation.get("passed"):
            raise PublicationStateError("Digest gate failed")
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
            source = self._row(c, batch_id)
            self._locked(c, source["anchor_date"])
            source = self._row(c, batch_id, True)
            c.execute("SELECT * FROM review_batch WHERE digest_key=%s", (digest_key,))
            done = c.fetchone()
            if done:
                if done["digest_manifest_sha256"] != digest_manifest_sha256:
                    raise PublicationStateError("Digest key content conflict")
                return dict(done)
            if source["status"] not in ("QUANT_SEALED", "PUBLISHED"):
                raise PublicationStateError("Quant batch is not sealed")
            if digest_manifest.get("quant_manifest_sha256") != source["quant_manifest_sha256"]:
                raise PublicationStateError("Digest refers to different quantitative evidence")
            c.execute(
                "SELECT * FROM review_batch WHERE anchor_date=%s AND is_original_first=TRUE FOR UPDATE",
                (source["anchor_date"],),
            )
            first = c.fetchone()
            c.execute(
                "SELECT batch_id FROM review_batch WHERE anchor_date=%s AND is_current=TRUE FOR UPDATE",
                (source["anchor_date"],),
            )
            current = c.fetchone()
            c.execute("SELECT clock_timestamp() AS t")
            t = c.fetchone()["t"]
            on_time = source["cutoff_at"] is not None and t <= source["cutoff_at"]
            research = (
                source["kind"] == "RESEARCH"
                or (source["artifact_manifest"] or {}).get("mode") == "shadow"
            )
            in_place = not source.get("digest_key") and (
                on_time or research or source["kind"] == "REVISION"
            )
            target = source
            if not in_place:
                target = copy.deepcopy(source)
                target.update(
                    batch_id=revision_batch_id or str(uuid.uuid4()),
                    batch_key=hashlib.sha256(("digest:" + digest_key).encode()).hexdigest(),
                    kind="RESEARCH" if research else "REVISION",
                    is_original_first=False,
                    is_current=False,
                    qualified_at=None,
                    digest_key=None,
                )
                if not research:
                    if not first or source["first_batch_id"] != first["batch_id"]:
                        raise PublicationStateError("Revision lacks original first batch")
                    target.update(first_batch_id=first["batch_id"], revision_of=first["batch_id"])
                cols = [k for k in target if k not in ("created_at", "updated_at")]
                c.execute(
                    "INSERT INTO review_batch ("
                    + ",".join(cols)
                    + ") VALUES ("
                    + ",".join(["%s"] * len(cols))
                    + ")",
                    tuple(
                        _json(target[k]) if isinstance(target[k], dict) else target[k] for k in cols
                    ),
                )
            a = copy.deepcopy(target["artifact_manifest"])
            a.update(
                digest=digest_manifest,
                digest_validation=digest_validation,
                completeness="FULL_WITH_DIGEST",
            )
            c.execute(
                """UPDATE review_batch SET status='PUBLISHED',digest_key=%s,digest_manifest_sha256=%s,
                digest_sealed_at=%s,artifact_manifest=%s WHERE batch_id=%s AND digest_key IS NULL RETURNING *""",
                (digest_key, digest_manifest_sha256, t, _json(a), target["batch_id"]),
            )
            result = c.fetchone()
            if not result:
                raise PublicationStateError("Digest transition failed")
            result = dict(result)
            if (
                make_current
                and not research
                and (not in_place or (current and current["batch_id"] == batch_id))
            ):
                self._current_tx(c, result)
            return result

    def set_current_batch_tx(self, conn, batch_id):
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
            row = self._row(c, batch_id)
            self._locked(c, row["anchor_date"])
            self._current_tx(c, self._row(c, batch_id, True))
            return True

    def get_original_first_batch(self, anchor_date):
        rows = self.execute_query(
            "SELECT * FROM review_batch WHERE anchor_date=%s AND is_original_first=TRUE AND status IN ('QUANT_SEALED','PUBLISHED')",
            (anchor_date,),
        )
        if not rows:
            return None
        row = dict(rows[0])
        row["publication_eligibility"] = publication_eligibility(row)
        return row

    def insert_verification_version_tx(
        self,
        conn,
        verification_id,
        prediction_batch_id,
        evaluation_date,
        scope="",
        metric_id="",
        horizon="",
        result_snapshot_id="",
        metric_version="v1",
        payload=None,
    ):
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
            c.execute(
                """INSERT INTO review_verification_version
                (verification_id,prediction_batch_id,evaluation_date,scope,metric_id,horizon,result_snapshot_id,metric_version,payload)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(prediction_batch_id,evaluation_date,scope,metric_id,horizon,result_snapshot_id,metric_version)
                DO NOTHING RETURNING *""",
                (
                    verification_id,
                    prediction_batch_id,
                    evaluation_date,
                    scope,
                    metric_id,
                    horizon,
                    result_snapshot_id,
                    metric_version,
                    _json(payload),
                ),
            )
            inserted = c.fetchone()
            if inserted:
                return dict(inserted)
            c.execute(
                """SELECT * FROM review_verification_version WHERE prediction_batch_id=%s AND evaluation_date=%s
                AND scope=%s AND metric_id=%s AND horizon=%s AND result_snapshot_id=%s AND metric_version=%s""",
                (
                    prediction_batch_id,
                    evaluation_date,
                    scope,
                    metric_id,
                    horizon,
                    result_snapshot_id,
                    metric_version,
                ),
            )
            existing = c.fetchone()
            if not existing or existing["payload"] != payload:
                raise PublicationStateError("Verification identity content conflict")
            return dict(existing)
