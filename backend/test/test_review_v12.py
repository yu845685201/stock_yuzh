"""V1.2 tests: production data is never touched; PG needs an explicit test DSN."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import os, threading, time, uuid
import pandas as pd
import pytest
from src.review.input_evidence import EvidenceStore, content_hash
from src.review.read_context import ReplayReader, CapturedReader
from src.review.semantic_checks import check_semantics, resolve_facts
from src.review.scenario import build_anchor_obs
from src.review.sector_persistence import freeze_sector_leaders, relative_persistence
from src.review.horizon_evaluator import evaluate_horizons
from src.review.evidence_quality import propagate
from src.database.dao_review_publication import ReviewPublicationDaoMixin, PublicationStateError
from src.database.dao_review_publication_v12 import publication_eligibility


def bundle():
    return {
        "facts": {"count": {"value": 0}},
        "current_scenario": "无新观测",
        "candidate_groups": {"R1": {"n_total": 0, "ts_codes": []}},
        "lexicon": {"sh.600809": {"name": "山西汾酒", "states": {"MACD": "零轴上多头"}}},
    }


def test_semantic_conflicts():
    for text in ["山西汾酒 MACD 金叉", "暂处 P2", "{{fact:missing}}"]:
        assert not check_semantics(text, bundle())["passed"]
    assert resolve_facts("{{fact:count}}", bundle()) == "0"


@pytest.mark.parametrize(
    "text",
    [
        "山西汾酒尚未 MACD 金叉",
        "若山西汾酒明日 MACD 金叉",
        "昨日山西汾酒 MACD 金叉",
        "该股可能金叉",
    ],
)
def test_prose_uncertainty(text):
    r = check_semantics(text, bundle())
    assert r["passed"] and not r["bindings"]
    assert r["conditional"] or r["unverified"]


def test_evidence_types_and_integrity(tmp_path):
    s = EvidenceStore(tmp_path)
    v = {
        "date": datetime.now(timezone.utc),
        "decimal": Decimal("1.123456789"),
        "frame": pd.DataFrame({"code": ["001"], "value": [1.5]}),
    }
    ref = s.put(v)
    back = s.get(ref)
    pd.testing.assert_frame_equal(v["frame"], back["frame"])
    assert v["decimal"] == back["decimal"]
    assert v["date"] == back["date"]
    assert s.put(v) == ref
    Path(ref["immutable_uri"]).write_bytes(b"broken")
    with pytest.raises(Exception):
        s.get(ref)


def test_replay_forbids_live_fallback(tmp_path):
    s = EvidenceStore(tmp_path)
    sql = "SELECT value WHERE d=%s"
    params = ("20261207",)
    r = ReplayReader(
        {"reads": {content_hash(["query", sql, params]): s.put({"result": [[Decimal("8.8")]]})}}
    )
    assert r._query(sql, params) == [[Decimal("8.8")]]
    with pytest.raises(RuntimeError):
        r._query("new")
    with pytest.raises(RuntimeError):
        r.conn


@pytest.mark.parametrize(
    "day,expected", [("20261204", False), ("20261207", False), ("20261208", True)]
)
def test_scenario_strict_day(day, expected):
    assert (
        build_anchor_obs("恒生", {"date": "20261207", "close": 100}, {"date": day, "close": 100})[
            "has_new"
        ]
        == expected
    )


def test_scenario_cutoff():
    assert not build_anchor_obs(
        "恒生",
        {"date": "20261207", "close": 100},
        {"date": "20261208", "close": 100, "first_seen": "2026-12-09T10:00:00+08:00"},
        input_cutoff_at="2026-12-09T09:15:00+08:00",
    )["has_new"]


@pytest.mark.parametrize("n,k", [(8, 0), (10, 2), (25, 5), (100, 5)])
def test_frozen_leaders(n, k):
    rows = [{"ts_code": str(i), "pct_chg": i, "amount": i} for i in range(n)]
    a = freeze_sector_leaders("20261207", rows, "s")
    assert a == freeze_sector_leaders("20261207", list(reversed(rows)), "s")
    assert len(a["leaders"]) == k


def test_persistence_gap():
    days = list("0123456789")
    r = relative_persistence({d: 1 for d in days if d != "8"}, {d: 0 for d in days}, days)
    assert (
        r["relative_return_5d"] is None
        and r["valid_days_10"] == 9
        and r["relative_lead_streak"] == 1
        and r["streak_capped_by_gap"]
    )


@pytest.mark.parametrize(
    "required,optional,result",
    [
        (["AVAILABLE"], [], "AVAILABLE"),
        (["AVAILABLE"], ["PENDING"], "LIMITED"),
        (["LIMITED"], [], "LIMITED"),
        (["NO_NEW_OBS"], [], "PENDING"),
        (["CONFLICT", "PENDING"], [], "UNAVAILABLE"),
        (["new"], [], "UNAVAILABLE"),
    ],
)
def test_evidence_precedence(required, optional, result):
    assert propagate(required, optional) == result


def test_horizon_conservation_and_adjustment():
    days = ["20261207", "20261208", "20261209"]
    bars = [
        dict(
            ts_code="a",
            trade_date=d,
            close=v,
            open=v,
            high=v,
            low=v,
            raw_close=raw,
            raw_open=raw,
            raw_high=raw,
            raw_low=raw,
            volume=1,
            adj_factor=v / raw,
            limit_rule_version="fixture",
            limit_up_price=raw * 1.1,
        )
        for d, v, raw in zip(days, [10, 10, 11], [20, 10, 11])
    ]
    out = evaluate_horizons(
        {"CHAN": {"anchor_date": days[0], "ts_codes": ["a", "missing"]}},
        bars,
        days,
        days[-1],
        "hash",
        horizons=(2, 20),
    )
    assert out[0]["samples"][0]["signal_cc"] == pytest.approx(10)
    assert sum(out[0]["counts"].values()) == 2
    assert out[1]["counts"]["NOT_MATURED"] == 2
    assert out[1]["signal_cc_median"] is None


@pytest.fixture
def pg():
    dsn = os.environ.get("REVIEW_V12_TEST_DSN")
    if not dsn:
        pytest.skip("Requires explicit isolated REVIEW_V12_TEST_DSN")
    import psycopg2

    schema = "review_test_" + uuid.uuid4().hex
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    with admin.cursor() as c:
        c.execute("CREATE SCHEMA " + schema)

    def connect():
        return psycopg2.connect(dsn, options="-c search_path=" + schema)

    conn = connect()
    dao = ReviewPublicationDaoMixin()
    with conn.cursor() as c:
        for sql in dao._PUBLICATION_TABLE_DDL.values():
            c.execute(sql)
        for sql in dao._PUBLICATION_INDEX_DDL:
            c.execute(sql)
        c.execute(
            (
                Path(__file__).resolve().parents[2]
                / "doc/migrations/20261208_review_publication_v1_2_up.sql"
            ).read_text()
        )
    conn.commit()
    yield dao, conn, connect
    conn.close()
    with admin.cursor() as c:
        c.execute("DROP SCHEMA " + schema + " CASCADE")
    admin.close()


def create(pg, mode="versioned", cutoff=None, anchor="20261207"):
    dao, conn, _ = pg
    row = dao.create_versioned_batch_tx(
        conn,
        str(uuid.uuid4()),
        anchor,
        batch_key=uuid.uuid4().hex,
        cutoff_at=cutoff or datetime.now(timezone.utc) + timedelta(hours=1),
        input_manifest={
            "input_cutoff_at": (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat(),
            "replay_capability": "REPLAYABLE",
            "datasets": [{"content_hash": "hash", "immutable_uri": "fixture"}],
        },
        snapshot_id="snapshot",
        publication_mode=mode,
        facts={"value": 1},
        candidates={},
        predictions={},
    )
    conn.commit()
    return row


def seal(pg, row):
    dao, conn, _ = pg
    r = dao.seal_quant_batch_tx(
        conn,
        row["batch_id"],
        quant_manifest_sha256="a" * 64,
        quant_manifest={"artifacts": {}},
        quant_validation={"passed": True},
    )
    conn.commit()
    return r


def digest(pg, row, key="d" * 64):
    dao, conn, _ = pg
    r = dao.finalize_digest_batch_tx(
        conn,
        row["batch_id"],
        digest_key=key,
        digest_manifest_sha256="b" * 64,
        digest_manifest={"quant_manifest_sha256": "a" * 64, "artifacts": {}},
        digest_validation={"passed": True},
    )
    conn.commit()
    return r


def test_pg_two_stages_and_retry(pg):
    a = seal(pg, create(pg))
    assert a["kind"] == "FIRST" and a["is_current"]
    assert publication_eligibility(a) == "VERSIONED_ELIGIBLE"
    b = digest(pg, a)
    assert b["status"] == "PUBLISHED" and b["batch_id"] == a["batch_id"]
    assert digest(pg, a)["batch_id"] == b["batch_id"]
    assert b["quant_manifest_sha256"] == a["quant_manifest_sha256"]


def test_pg_digest_failure_keeps_first(pg):
    a = seal(pg, create(pg))
    dao, conn, _ = pg
    with pytest.raises(PublicationStateError):
        dao.finalize_digest_batch_tx(
            conn,
            a["batch_id"],
            digest_key="x",
            digest_manifest_sha256="x",
            digest_manifest={},
            digest_validation={"passed": False},
        )
    conn.rollback()
    with conn.cursor() as c:
        c.execute(
            "SELECT status,is_original_first FROM review_batch WHERE batch_id=%s", (a["batch_id"],)
        )
        assert c.fetchone() == ("QUANT_SEALED", True)


def test_pg_late_and_shadow_stay_research(pg):
    a = seal(pg, create(pg, cutoff=datetime.now(timezone.utc) - timedelta(seconds=1)))
    assert a["kind"] == "RESEARCH" and not digest(pg, a)["is_current"]
    b = seal(pg, create(pg, mode="shadow", anchor="20261208"))
    assert b["kind"] == "RESEARCH" and not digest(pg, b, key="e" * 64)["is_current"]


def test_pg_frozen_first_and_current(pg):
    a = seal(pg, create(pg))
    b = seal(pg, create(pg))
    assert b["kind"] == "REVISION" and b["first_batch_id"] == a["batch_id"]
    _, conn, _ = pg
    for sql in [
        "UPDATE review_batch SET facts='{}' WHERE batch_id=%s",
        "UPDATE review_batch SET status='FAILED' WHERE batch_id=%s",
    ]:
        with pytest.raises(Exception):
            with conn.cursor() as c:
                c.execute(sql, (a["batch_id"],))
        conn.rollback()
    assert not seal(pg, a)["is_current"]


def test_pg_lock_crossing_cutoff(pg):
    dao, _, connect = pg
    a = create(pg, cutoff=datetime.now(timezone.utc) + timedelta(seconds=0.5))
    lock = connect()
    with lock.cursor() as c:
        c.execute("SELECT pg_advisory_xact_lock(hashtext('review_pub:20261207'))")
    out = []

    def worker():
        conn = connect()
        try:
            out.append(
                dao.seal_quant_batch_tx(
                    conn,
                    a["batch_id"],
                    quant_manifest_sha256="a" * 64,
                    quant_manifest={},
                    quant_validation={"passed": True},
                )
            )
            conn.commit()
        finally:
            conn.close()

    t = threading.Thread(target=worker)
    t.start()
    time.sleep(0.7)
    lock.commit()
    t.join(5)
    lock.close()
    assert not t.is_alive() and out[0]["kind"] == "RESEARCH"


def test_pg_consistent_snapshot_and_offline_replay(tmp_path, pg):
    _, conn, connect = pg
    with conn.cursor() as c:
        c.execute("CREATE TABLE prices(value int)")
        c.execute("INSERT INTO prices VALUES(1)")
    conn.commit()
    r = CapturedReader(None, EvidenceStore(tmp_path), conn=connect())
    r.begin_snapshot()
    assert r._query("SELECT value FROM prices") == [(1,)]
    other = connect()
    with other.cursor() as c:
        c.execute("UPDATE prices SET value=2")
    other.commit()
    other.close()
    assert r._query("SELECT value FROM prices") == [(1,)]
    m = r.manifest("20261207", datetime.now(timezone.utc).isoformat())
    r.close()
    assert ReplayReader(m)._query("SELECT value FROM prices") == [[1]]


def test_sealed_pipeline_uses_only_captured_input(tmp_path, pg, monkeypatch):
    """Exercise generate -> digest -> validate -> replay with a real isolated DAO."""
    from contextlib import contextmanager
    import src.review.publication as pub
    import src.review.check_digest as checks
    from src.review.generator import ReviewReportGenerator

    dao, conn, connect = pg
    previous = seal(pg, create(pg, anchor="20261204"))
    with conn.cursor() as c:
        c.execute("CREATE TABLE his_kline_day(trade_date text)")
        c.execute("INSERT INTO his_kline_day VALUES('20261207')")
    conn.commit()

    class DB:
        def __getattr__(self, k):
            return getattr(dao, k)

        @contextmanager
        def get_connection(self):
            c = connect()
            try:
                yield c
            finally:
                c.close()

        def execute_query(self, sql, params=None):
            import psycopg2.extras

            with self.get_connection() as c:
                with c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(sql, params)
                    return list(cur.fetchall())

        def get_review_batch(self, id):
            return self.execute_query("SELECT * FROM review_batch WHERE batch_id=%s", (id,))[0]

        def get_current_review_batch(self, d):
            rows = self.execute_query(
                "SELECT * FROM review_batch WHERE anchor_date=%s AND is_current=TRUE", (d,)
            )
            return rows[0] if rows else None

    class Config:
        def load_config(self):
            return {"review": {"output_dir": str(tmp_path / "reports")}}

    class Preliminary:
        def __init__(self, *a):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def resolve_as_of(self, d):
            return d or "20261207"

    class Gate:
        def __init__(self, *a):
            pass

        def evaluate(self, *a):
            return {"level": "READY"}

    class Aggregate:
        def __init__(self, reader, config):
            self.reader = reader

        def aggregate(self, as_of, use_cache=False):
            assert self.reader._query("SELECT 1") == [(1,)] or self.reader._query("SELECT 1") == [
                [1]
            ]
            return {
                "as_of": "20261207",
                "next_trade_date": "20991231",
                "prev_date": "20261204",
                **{
                    k: {"available": True, "data": {}}
                    for k in [
                        "market_env",
                        "sentiment",
                        "sector",
                        "money_effect",
                        "indicators",
                        "verification",
                    ]
                },
                "verification": {
                    "available": True,
                    "data": {"prediction_batch_id": previous["batch_id"], "prev_date": "20261204"},
                },
                "chan": {"available": False, "data": {}},
                "sparkline_series": [],
                "candidate_publication": {
                    "pools": {k: {"published": []} for k in ["R1", "R2", "R3", "R4"]},
                    "chan": {"published": []},
                },
            }

    service = pub.ReviewPublicationService.__new__(pub.ReviewPublicationService)
    service.manager = Config()
    service.config = Config().load_config()
    service.root = tmp_path
    service.output = tmp_path / "reports"
    service.store = EvidenceStore(tmp_path / "inputs")
    service.db = DB()
    monkeypatch.setattr(pub, "DataReader", Preliminary)
    original = CapturedReader
    monkeypatch.setattr(
        pub, "CapturedReader", lambda mgr, store: original(mgr, store, conn=connect())
    )
    monkeypatch.setattr(pub, "ReviewReadinessGate", Gate)
    monkeypatch.setattr(pub, "ReviewAggregator", Aggregate)
    monkeypatch.setattr(ReviewReportGenerator, "_ensure_derived_index", lambda *a: None)
    monkeypatch.setattr(
        ReviewReportGenerator,
        "_render_blocks",
        lambda *a: [{"type": "heading", "level": 1, "text": "fixture"}],
    )
    monkeypatch.setattr(
        checks, "validate_digest_bundle", lambda *a, **k: {"ok": True, "structural_failures": []}
    )
    result = service.generate("20261207", "versioned")
    assert result["status"] == "QUANT_SEALED"
    note = tmp_path / "note.md"
    note.write_text("若明日放量，继续观察。")
    full = service.digest(result["batch_id"], note)
    assert Path(full["html_path"]).is_file()
    assert service.check_digest(full["batch_id"])["passed"]
    assert service.digest(full["batch_id"], note)["batch_id"] == full["batch_id"]
    assert service.replay(result["batch_id"])["passed"]
    stored = service.db.execute_query(
        "SELECT payload FROM review_verification_version WHERE metric_id='daily_review'"
    )
    assert len(stored) == 1 and stored[0]["payload"]["prediction_batch_id"] == previous["batch_id"]


def test_multi_entity_conflict_and_missing_dictionary_state():
    b = bundle()
    b["lexicon"]["sh.605499"] = {"name": "东鹏饮料", "states": {"MACD": "金叉且柱放大"}}
    assert not check_semantics("山西汾酒、东鹏饮料均现 MACD 金叉", b)["passed"]
    b["lexicon"]["sh.600809"]["states"]["MACD"] = None
    r = check_semantics("山西汾酒 MACD 金叉", b)
    assert r["passed"] and r["unverified"] and not r["bindings"]


def test_content_identity_ignores_weak_summary(tmp_path):
    s = EvidenceStore(tmp_path)
    a = s.put({"row_count": 1, "max_date": "20261207", "value": 1})
    b = s.put({"row_count": 1, "max_date": "20261207", "value": 2})
    assert a["content_hash"] != b["content_hash"]


def test_dependency_closure_includes_reader_but_splits_digest(tmp_path):
    from src.review.dependency_manifest import dependency_manifest

    source = tmp_path / "backend/src"
    (source / "analysis").mkdir(parents=True)
    (source / "review").mkdir()
    reader = source / "analysis/data_reader.py"
    digest_file = source / "review/digest.py"
    reader.write_text("a=1")
    digest_file.write_text("b=1")
    s = EvidenceStore(tmp_path / "objects")
    a = dependency_manifest(tmp_path, s)
    digest_file.write_text("b=2")
    b = dependency_manifest(tmp_path, s)
    assert a["code_hash"] == b["code_hash"]
    assert dependency_manifest(tmp_path, s, mode="digest")["code_hash"] != a["code_hash"]
    reader.write_text("a=2")
    assert dependency_manifest(tmp_path, s)["code_hash"] != a["code_hash"]


@pytest.mark.parametrize(
    "bar,stop,status,reason",
    [
        (None, None, "INSUFFICIENT_EXECUTION_DATA", "MISSING_RAW_PRICE"),
        ({"volume": 0}, None, "NOT_TRADABLE", "NO_TRADE"),
        (
            {"volume": 1, "raw_open": 10, "raw_close": 10, "raw_high": 10, "raw_low": 10},
            None,
            "INSUFFICIENT_EXECUTION_DATA",
            "UNKNOWN_PRICE_LIMIT",
        ),
        (
            {
                "volume": 1,
                "raw_open": 10,
                "raw_close": 10,
                "raw_high": 10,
                "raw_low": 10,
                "limit_rule_version": "fixture",
                "limit_up_price": 10,
            },
            None,
            "NOT_TRADABLE",
            "ONE_PRICE_LIMIT_UP_CONSERVATIVE",
        ),
        (
            {"volume": 1, "raw_open": 10, "raw_close": 10, "raw_high": 10, "raw_low": 10},
            11,
            "NOT_TRADABLE",
            "GAP_BEYOND_INVALIDATION",
        ),
    ],
)
def test_daily_execution_evidence(bar, stop, status, reason):
    from src.review.execution_review import execution_status

    assert execution_status(bar, stop) == (status, reason)


def test_chan_calendar_never_backfills_missing_days():
    from src.chan.input_contract import prepare_chan_input

    days = [f"{x:08}" for x in range(1, 524)]
    df = pd.DataFrame({"trade_date": days[:-2], "close": 1})
    r = prepare_chan_input(df, days[-1], days)
    assert r.window_start == days[3] and r.expected_bars == 520 and len(r.frame) == 518
    with pytest.raises(ValueError):
        prepare_chan_input(pd.concat([df, df]), days[-1], days)


def test_event_deadline_and_negative_tags():
    from src.review.event_evidence import rank_event_evidence, classify_tag

    e = {
        "title": "notice",
        "published_at": "2026-12-08T00:00:00+08:00",
        "first_seen_at": "2026-12-08T08:00:00+08:00",
        "time_precision": "DATE_ONLY",
    }
    assert rank_event_evidence([e], "2026-12-08T09:25:00+08:00") == []
    assert not classify_tag("股权激励")["catalyst_eligible"]
    assert classify_tag("业绩预降")["polarity"] == "NEGATIVE"


def test_pg_late_digest_creates_only_one_reading_revision(pg):
    a = seal(pg, create(pg, cutoff=datetime.now(timezone.utc) + timedelta(seconds=0.4)))
    time.sleep(0.5)
    b = digest(pg, a)
    assert b["batch_id"] != a["batch_id"] and b["kind"] == "REVISION" and not b["is_original_first"]
    assert b["first_batch_id"] == a["batch_id"]
    assert digest(pg, a)["batch_id"] == b["batch_id"]
    _, conn, _ = pg
    with conn.cursor() as c:
        c.execute(
            "SELECT status,is_original_first FROM review_batch WHERE batch_id=%s", (a["batch_id"],)
        )
        assert c.fetchone() == ("QUANT_SEALED", True)


def test_pg_verification_same_identity_cannot_change_content(pg):
    dao, conn, _ = pg
    a = seal(pg, create(pg))
    kwargs = dict(
        prediction_batch_id=a["batch_id"],
        evaluation_date="20261208",
        scope="FIRST_PUBLISHED",
        metric_id="signal_cc",
        horizon="1d",
        result_snapshot_id="fixture",
        metric_version="v1.2",
        payload={"n_total": 1},
    )
    first = dao.insert_verification_version_tx(conn, str(uuid.uuid4()), **kwargs)
    conn.commit()
    assert (
        dao.insert_verification_version_tx(conn, str(uuid.uuid4()), **kwargs)["verification_id"]
        == first["verification_id"]
    )
    conn.commit()
    with pytest.raises(PublicationStateError):
        dao.insert_verification_version_tx(
            conn, str(uuid.uuid4()), **dict(kwargs, payload={"n_total": 2})
        )
    conn.rollback()
    with pytest.raises(Exception):
        with conn.cursor() as c:
            c.execute("UPDATE review_verification_version SET payload='{}'")
    conn.rollback()


def test_pg_failure_to_commit_never_publishes(pg):
    dao, conn, connect = pg
    a = create(pg)
    dao.seal_quant_batch_tx(
        conn,
        a["batch_id"],
        quant_manifest_sha256="a" * 64,
        quant_manifest={},
        quant_validation={"passed": True},
    )
    conn.rollback()
    with conn.cursor() as c:
        c.execute(
            "SELECT status,is_original_first FROM review_batch WHERE batch_id=%s", (a["batch_id"],)
        )
        assert c.fetchone() == ("BUILDING", False)


def test_files_are_frozen_with_the_same_batch(tmp_path):
    from src.review.read_context import file_input_context, read_input_json

    store = EvidenceStore(tmp_path / "objects")
    reader = CapturedReader(None, store)
    path = tmp_path / "kline_day_scope_20261207.json"
    path.write_text('{"count":1}')
    with file_input_context(reader):
        assert read_input_json(path) == {"count": 1}
        path.write_text('{"count":2}')
        assert read_input_json(path) == {"count": 1}
    replay = ReplayReader(reader.manifest("20261207", "2026-12-08T09:15:00+08:00"))
    path.unlink()
    with file_input_context(replay):
        assert read_input_json(path) == {"count": 1}


def test_flow_persistence_respects_calibration_boundary():
    from src.review.sector_persistence import flow_persistence

    days = ["20261201", "20261202", "20261203", "20261204", "20261207"]
    members = {d: {"a": "消费"} for d in days}
    rows = [(d, "a", 1, "分笔分桶:全市场") for d in days]
    assert flow_persistence(rows, members, days)["消费"]["flow_inflow_days_5"] == 5
    mixed = rows[:-1] + [(days[-1], "a", 1, "近似口径:分笔分桶")]
    assert flow_persistence(mixed, members, days)["消费"]["flow_inflow_days_5"] is None
    assert flow_persistence(rows[:-1], members, days)["消费"]["flow_inflow_days_5"] is None


def test_pg_versioned_rolling_counts_a_revised_result_only_once(tmp_path, pg):
    from src.review.verifier import rolling_stats

    dao, conn, connect = pg
    first = seal(pg, create(pg))
    payload = {"scenario": {"triggered": "P1", "fulfilled": "成立"}, "candidates": {"pools": {}}}
    for snapshot in ("before", "after"):
        dao.insert_verification_version_tx(
            conn,
            str(uuid.uuid4()),
            first["batch_id"],
            "20261208",
            scope="FIRST_PUBLISHED",
            metric_id="daily_review",
            horizon="1d",
            result_snapshot_id=snapshot,
            metric_version="v1.2",
            payload=payload,
        )
        conn.commit()
    reader = CapturedReader(None, EvidenceStore(tmp_path), conn=connect())
    reader.begin_snapshot()
    result = rolling_stats("20261209", payload, reader)
    reader.close()
    assert result["days"] == 2 and result["scenario"]["P1"]["n"] == 2
