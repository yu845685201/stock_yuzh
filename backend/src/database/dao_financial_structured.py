"""财报结构化五表 Append-Only DAO 与提交后确认正式发布协议（V1.3 §4.2 / §4.5 / E03 闭环）。

核心不变式：
1. financial_statement_version 与 financial_note_record 严格 Append-Only：
   禁止原位 UPDATE 业务数值、release_id、version_basis 或 quality_status；
   披露关联升级（SOURCE_OBSERVED -> DISCLOSURE_LINKED）或质量冲突改判（VALID -> CONFLICT）
   一律追加新 adjudication_seq 行并链接 supersedes_version_id，确保历史 input_manifest 永久稳定。
2. 两阶段提交后确认发布协议（E03.1）：
   - 事务内取 (dataset, partition_key) advisory lock → 写新版本行 → 写 dataset_revision
     (published_member_ids, publish_started_at=clock_timestamp(), effective_published_at=NULL)
     → 同事务调用 accept_partition_current_tx → COMMIT；
   - COMMIT 成功后立即写入 effective_published_at = clock_timestamp()；
   - system_observed_asof 严格过滤 effective_published_at <= cutoff_at，
     数学上保证 actual_commit <= effective_published_at <= cutoff_at，消除长事务跨 cutoff 泄漏。
3. 零 ::date 越界后门（E02）：
   - published_precision='timestamp' 时 available_from = published_at；
   - published_precision='date' 时 available_from 固定为次日 00:00:00+08；
   - 所有历史 as-of 查询统一比较 available_from <= cutoff_at。
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from ..financial.contracts import CORE_WIDE_COLUMNS

logger = logging.getLogger(__name__)

_TZ_SH = timezone(timedelta(hours=8))
_MIGRATION_SQL_PATH = (
    Path(__file__).resolve().parents[3]
    / 'doc' / 'migrations' / '20261207_financial_structured_v13_up.sql'
)


def _j(val: Any) -> str:
    return json.dumps(val, ensure_ascii=False, default=str)


def compute_available_from(published_at: datetime, published_precision: str) -> datetime:
    """E02 硬边界：timestamp 精确比较，date 保守取次日 00:00:00+08。"""
    dt = published_at if published_at.tzinfo else published_at.replace(tzinfo=_TZ_SH)
    dt_sh = dt.astimezone(_TZ_SH)
    if published_precision == 'timestamp':
        return dt_sh
    if published_precision == 'date':
        next_day = dt_sh.date() + timedelta(days=1)
        return datetime(next_day.year, next_day.month, next_day.day, 0, 0, 0, tzinfo=_TZ_SH)
    raise ValueError(f'非法 published_precision: {published_precision}')


class FinancialStructuredDaoMixin:
    """财报结构化五表 DAO、Append-Only 裁定演进与三模式精确选版。"""

    def ensure_financial_structured_tables(self) -> None:
        """幂等建表与扩展列迁移（复用 V1.3 UP 迁移脚本作为单一真源）。"""
        if hasattr(self, 'ensure_collection_tables'):
            self.ensure_collection_tables()
        if hasattr(self, 'ensure_review_tables'):
            self.ensure_review_tables()
        sql = _MIGRATION_SQL_PATH.read_text(encoding='utf-8')
        # 去掉独立事务包裹交由 psycopg2 连接显式控制
        clean_lines = [
            ln for ln in sql.splitlines()
            if ln.strip().upper() not in ('BEGIN;', 'COMMIT;')
        ]
        body = '\n'.join(clean_lines)
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(body)
            conn.commit()
        logger.info('财报结构化 V1.3 五表及扩展列 ensure 完成')

    # ---------- 1. 证券代码别名与重组截断 ----------

    def upsert_security_alias_tx(self, conn: Any, row: Dict[str, Any]) -> None:
        """事务内加锁校验同 alias_code 有效期不重叠后写入。"""
        alias_code = str(row['alias_code'])
        canonical_code = str(row['canonical_code'])
        valid_from = row.get('valid_from') or '1990-01-01'
        valid_to = row.get('valid_to')
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext('fin_alias'), hashtext(%s))",
                (alias_code,),
            )
            cursor.execute("""
                SELECT alias_id, canonical_code, valid_from, valid_to
                FROM financial_security_alias
                WHERE alias_code = %s
                  AND valid_from <> %s::date
                  AND COALESCE(valid_to, DATE '9999-12-31') > %s::date
                  AND valid_from < COALESCE(%s::date, DATE '9999-12-31')
            """, (alias_code, valid_from, valid_from, valid_to))
            overlap = cursor.fetchone()
            if overlap:
                raise ValueError(
                    f'证券别名区间重叠: alias={alias_code}, 新[{valid_from},{valid_to}) '
                    f'冲突已有 {overlap}'
                )
            cursor.execute("""
                INSERT INTO financial_security_alias
                (canonical_code, alias_code, valid_from, valid_to, relation_type,
                 restructure_break_date, evidence_note)
                VALUES (%s, %s, %s::date, %s::date, %s, %s::date, %s)
                ON CONFLICT (alias_code, valid_from)
                DO UPDATE SET
                    canonical_code = EXCLUDED.canonical_code,
                    valid_to = EXCLUDED.valid_to,
                    relation_type = EXCLUDED.relation_type,
                    restructure_break_date = COALESCE(
                        EXCLUDED.restructure_break_date,
                        financial_security_alias.restructure_break_date
                    ),
                    evidence_note = COALESCE(
                        EXCLUDED.evidence_note,
                        financial_security_alias.evidence_note
                    )
            """, (
                canonical_code, alias_code, valid_from, valid_to,
                row.get('relation_type') or 'SELF',
                row.get('restructure_break_date'),
                row.get('evidence_note'),
            ))

    def resolve_canonical_codes(self, codes: Sequence[str]) -> Dict[str, str]:
        """批量将输入证券代码（含北交所旧码 83/87/43）映射为当前 canonical_code。"""
        if not codes:
            return {}
        code_list = list(dict.fromkeys(str(c) for c in codes))
        rows = self.execute_query("""
            SELECT DISTINCT ON (alias_code) alias_code, canonical_code
            FROM financial_security_alias
            WHERE alias_code = ANY(%s)
            ORDER BY alias_code, valid_from DESC
        """, (code_list,))
        mapping = {c: c for c in code_list}
        for r in rows:
            mapping[str(r['alias_code'])] = str(r['canonical_code'])
        return mapping

    def fetch_restructure_break_dates(self, canonical_codes: Sequence[str]) -> Dict[str, str]:
        """查询借壳/重大资产置换截断基准日（YYYYMMDD）。"""
        if not canonical_codes:
            return {}
        rows = self.execute_query("""
            SELECT canonical_code, MAX(restructure_break_date) AS break_dt
            FROM financial_security_alias
            WHERE canonical_code = ANY(%s)
              AND restructure_break_date IS NOT NULL
            GROUP BY canonical_code
        """, (list(set(canonical_codes)),))
        return {
            str(r['canonical_code']): r['break_dt'].strftime('%Y%m%d')
            for r in rows if r.get('break_dt')
        }

    # ---------- 2. 披露版本与原件证据 ----------

    def upsert_disclosure_release_tx(self, conn: Any, row: Dict[str, Any]) -> str:
        """幂等写入披露版本，严格按 published_precision 计算 available_from，首次观测不可倒签。"""
        pub_at = row['published_at']
        if isinstance(pub_at, str):
            pub_at = datetime.fromisoformat(pub_at)
        prec = str(row['published_precision'])
        avail_from = row.get('available_from') or compute_available_from(pub_at, prec)
        obs_at = row.get('first_observed_at') or datetime.now(_TZ_SH)
        rel_id = str(row.get('release_id') or uuid.uuid4())

        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO financial_disclosure_release
                (release_id, canonical_code, raw_ts_code, report_period, doc_role,
                 revision_seq, supersedes_release_id, has_retrospective_restatement,
                 source, announcement_id, title, published_at, published_precision,
                 available_from, first_observed_at, availability_basis,
                 artifact_sha256, artifact_rel_path, file_bytes)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (
                    source, COALESCE(announcement_id, ''), canonical_code,
                    report_period, doc_role, COALESCE(artifact_sha256, '')
                )
                DO UPDATE SET
                    has_retrospective_restatement = COALESCE(
                        EXCLUDED.has_retrospective_restatement,
                        financial_disclosure_release.has_retrospective_restatement
                    ),
                    artifact_rel_path = COALESCE(
                        EXCLUDED.artifact_rel_path,
                        financial_disclosure_release.artifact_rel_path
                    ),
                    file_bytes = COALESCE(EXCLUDED.file_bytes, financial_disclosure_release.file_bytes),
                    first_observed_at = CASE
                        WHEN financial_disclosure_release.availability_basis = 'SYSTEM_OBSERVED'
                        THEN LEAST(financial_disclosure_release.first_observed_at, EXCLUDED.first_observed_at)
                        ELSE financial_disclosure_release.first_observed_at
                    END
                RETURNING release_id
            """, (
                rel_id, row['canonical_code'], row.get('raw_ts_code') or row['canonical_code'],
                row['report_period'], row['doc_role'],
                int(row.get('revision_seq') or 0), row.get('supersedes_release_id'),
                row.get('has_retrospective_restatement'),
                row['source'], row.get('announcement_id'), row['title'],
                pub_at, prec, avail_from, obs_at,
                row.get('availability_basis') or 'SYSTEM_OBSERVED',
                row.get('artifact_sha256'), row.get('artifact_rel_path'), row.get('file_bytes'),
            ))
            got = cursor.fetchone()
            return str(got[0]) if got else rel_id

    # ---------- 3. Append-Only 三表与附注版本写入 ----------

    def insert_statement_version_tx(self, conn: Any, row: Dict[str, Any]) -> str:
        """严格 Append-Only 插入三表版本行（禁止原位覆写旧裁定）。

        若同一 (canonical_code, report_period, fact_period, scope, source, source_version,
        taxonomy_version, parser_version) 已存在记录：
        - 若核心语义 (version_basis, release_id, quality_status, content_hash) 完全一致 → 幂等返回旧 ID；
        - 若发生披露关联升级或冲突重裁定 → 自动分配 adjudication_seq = max + 1 追加新不可变行！
        """
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT stmt_version_id, adjudication_seq, version_basis, release_id,
                       quality_status, content_hash
                FROM financial_statement_version
                WHERE canonical_code = %s AND report_period = %s AND fact_period = %s
                  AND scope = %s AND source = %s AND source_version = %s
                  AND taxonomy_version = %s AND parser_version = %s
                ORDER BY adjudication_seq DESC
                LIMIT 1
            """, (
                row['canonical_code'], row['report_period'], row['fact_period'],
                row.get('scope') or 'consolidated', row['source'], row['source_version'],
                row['taxonomy_version'], row['parser_version'],
            ))
            existing = cursor.fetchone()
            adj_seq = 0
            supersedes_id = row.get('supersedes_version_id')
            if existing is not None:
                ex_id, ex_seq, ex_basis, ex_rel, ex_qs, ex_ch = existing
                if (
                    ex_basis == row['version_basis']
                    and ex_rel == row.get('release_id')
                    and ex_qs == (row.get('quality_status') or 'VALID')
                    and ex_ch == row['content_hash']
                ):
                    return str(ex_id)
                adj_seq = int(ex_seq) + 1
                supersedes_id = str(ex_id)

            stmt_id = str(row.get('stmt_version_id') or uuid.uuid4())
            now_sh = datetime.now(_TZ_SH)
            base_cols = [
                'stmt_version_id', 'canonical_code', 'report_period', 'fact_period',
                'is_comparative', 'scope', 'industry_template', 'currency',
                'source', 'source_version', 'taxonomy_version', 'parser_version',
                'adjudication_seq', 'supersedes_version_id', 'release_id',
                'version_basis', 'precision_class', 'is_full_statement',
                'artifact_sha256', 'artifact_rel_path',
                'first_observed_at', 'parsed_at', 'accepted_at', 'quality_status',
            ]
            tail_cols = ['items', 'item_statuses', 'unmapped_extras', 'provenance', 'content_hash']
            all_cols = base_cols + CORE_WIDE_COLUMNS + tail_cols
            placeholders = ', '.join(['%s'] * len(all_cols))

            items = row.get('items') or {}
            values: List[Any] = [
                stmt_id, row['canonical_code'], row['report_period'], row['fact_period'],
                bool(row.get('is_comparative', False)),
                row.get('scope') or 'consolidated',
                row.get('industry_template') or 'general',
                row.get('currency') or 'CNY',
                row['source'], row['source_version'],
                row['taxonomy_version'], row['parser_version'],
                adj_seq, supersedes_id, row.get('release_id'),
                row['version_basis'], row['precision_class'],
                bool(row.get('is_full_statement', False)),
                row.get('artifact_sha256'), row.get('artifact_rel_path'),
                row.get('first_observed_at') or now_sh,
                row.get('parsed_at') or now_sh,
                row.get('accepted_at'),
                row.get('quality_status') or 'VALID',
            ]
            for c in CORE_WIDE_COLUMNS:
                val = row.get(c)
                if val is None and c in items:
                    val = items[c]
                values.append(val)
            values.extend([
                _j(items),
                _j(row.get('item_statuses') or {}),
                _j(row.get('unmapped_extras') or []),
                _j(row.get('provenance') or {}),
                row['content_hash'],
            ])
            cursor.execute(
                f"INSERT INTO financial_statement_version ({', '.join(all_cols)}) VALUES ({placeholders})",
                tuple(values),
            )
            return stmt_id

    def insert_note_record_tx(self, conn: Any, row: Dict[str, Any]) -> str:
        """严格 Append-Only 插入结构化附注记录（自动管理 adjudication_seq）。"""
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT note_id, adjudication_seq, version_basis, release_id,
                       quality_status, anchor_check_status, payload
                FROM financial_note_record
                WHERE canonical_code = %s AND report_period = %s AND fact_period = %s
                  AND scope = %s AND topic = %s AND axis = %s AND item_key = %s
                  AND source = %s AND source_version = %s
                  AND taxonomy_version = %s AND parser_version = %s
                ORDER BY adjudication_seq DESC
                LIMIT 1
            """, (
                row['canonical_code'], row['report_period'], row['fact_period'],
                row.get('scope') or 'consolidated', row['topic'],
                row.get('axis') or 'default', row['item_key'],
                row['source'], row['source_version'],
                row['taxonomy_version'], row['parser_version'],
            ))
            existing = cursor.fetchone()
            adj_seq = 0
            supersedes_id = row.get('supersedes_note_id')
            payload_json = _j(row.get('payload') or {})
            if existing is not None:
                ex_id, ex_seq, ex_basis, ex_rel, ex_qs, ex_anc, ex_payload = existing
                if (
                    ex_basis == row['version_basis']
                    and ex_rel == row.get('release_id')
                    and ex_qs == (row.get('quality_status') or 'VALID')
                    and ex_anc == row['anchor_check_status']
                    and _j(ex_payload) == payload_json
                ):
                    return str(ex_id)
                adj_seq = int(ex_seq) + 1
                supersedes_id = str(ex_id)

            note_id = str(row.get('note_id') or uuid.uuid4())
            now_sh = datetime.now(_TZ_SH)
            cursor.execute("""
                INSERT INTO financial_note_record
                (note_id, canonical_code, report_period, fact_period, scope,
                 topic, axis, item_key, source, source_version, taxonomy_version,
                 parser_version, adjudication_seq, supersedes_note_id, release_id,
                 version_basis, artifact_sha256, artifact_rel_path,
                 first_observed_at, parsed_at, accepted_at, quality_status,
                 validation_profile, anchor_check_status, payload, evidence_ref)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                note_id, row['canonical_code'], row['report_period'], row['fact_period'],
                row.get('scope') or 'consolidated', row['topic'],
                row.get('axis') or 'default', row['item_key'],
                row['source'], row['source_version'], row['taxonomy_version'],
                row['parser_version'], adj_seq, supersedes_id, row.get('release_id'),
                row['version_basis'], row['artifact_sha256'], row['artifact_rel_path'],
                row.get('first_observed_at') or now_sh,
                row.get('parsed_at') or now_sh,
                row.get('accepted_at'),
                row.get('quality_status') or 'VALID',
                row['validation_profile'], row['anchor_check_status'],
                payload_json, _j(row.get('evidence_ref') or {}),
            ))
            return note_id

    def insert_quality_issues_tx(self, conn: Any, issues: Sequence[Dict[str, Any]]) -> int:
        if not issues:
            return 0
        with conn.cursor() as cursor:
            for item in issues:
                cursor.execute("""
                    INSERT INTO financial_quality_issue
                    (issue_id, canonical_code, report_period, scope, rule_code, severity,
                     stmt_version_id, note_id, release_id, detail, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    str(item.get('issue_id') or uuid.uuid4()),
                    item['canonical_code'], item['report_period'],
                    item.get('scope') or 'consolidated',
                    item['rule_code'], item['severity'],
                    item.get('stmt_version_id'), item.get('note_id'), item.get('release_id'),
                    _j(item.get('detail') or {}),
                    item.get('status') or 'OPEN',
                ))
        return len(issues)

    # ---------- 4. 两阶段提交后确认正式发布协议（V1.3 §4.5.1 / E03.1） ----------

    def publish_financial_partition(
        self,
        *,
        dataset: str,
        partition_key: str,
        business_date: str,
        job_id: str,
        source: str,
        statement_rows: Sequence[Dict[str, Any]] = (),
        note_rows: Sequence[Dict[str, Any]] = (),
        release_rows: Sequence[Dict[str, Any]] = (),
        quality_issues: Sequence[Dict[str, Any]] = (),
        content_hash: str,
        quality_hash: str,
        snapshot_uri: Optional[str] = None,
        schema_version: str = 'fin_v1.3',
        recompute_tasks: Optional[List[Dict[str, Any]]] = None,
        ack_post_commit: bool = True,
        fail_before_commit_hook: Optional[Callable[[], None]] = None,
    ) -> Dict[str, Any]:
        """两阶段不可变正式发布协议（杜绝未发布修订泄漏与长事务跨 cutoff 边界）。

        阶段 1（短事务内）：
          1. pg_advisory_xact_lock(dataset, partition_key)；
          2. 写入 release / Append-Only statement & note 版本行与 quality_issues；
          3. 写 sync_partition + dataset_revision(published_member_ids, publish_started_at=clock_timestamp(), effective_published_at=NULL)；
          4. 同事务调用 accept_partition_current_tx 更新当前正式发布指针；
          5. COMMIT（失败整体回滚，无部分生效）。
        阶段 2（COMMIT 成功返回后）：
          6. 立即用独立短语句补写 effective_published_at = clock_timestamp()（严格满足 actual_commit <= effective_published_at）。
        """
        rev_id: Optional[str] = None
        member_ids: Dict[str, List[str]] = {'stmt_version_ids': [], 'note_ids': [], 'release_ids': []}
        unchanged = False

        with self.get_connection() as conn:
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                        (dataset, partition_key),
                    )
                parent = self.latest_revision_tx(conn, dataset, partition_key)

                # 先写入披露证据，供版本行 release_id 外键引用
                for rel in release_rows:
                    rid = self.upsert_disclosure_release_tx(conn, rel)
                    member_ids['release_ids'].append(rid)

                for sr in statement_rows:
                    sid = self.insert_statement_version_tx(conn, sr)
                    member_ids['stmt_version_ids'].append(sid)

                for nr in note_rows:
                    nid = self.insert_note_record_tx(conn, nr)
                    member_ids['note_ids'].append(nid)

                if quality_issues:
                    self.insert_quality_issues_tx(conn, quality_issues)

                if (
                    parent is not None
                    and parent.get('content_hash') == content_hash
                    and parent.get('quality_hash') == quality_hash
                ):
                    unchanged = True
                    rev_id = str(parent['revision_id'])
                else:
                    rev_id = str(uuid.uuid4())
                    with conn.cursor() as cursor:
                        cursor.execute("""
                            INSERT INTO dataset_revision
                            (revision_id, dataset, partition_key, parent_revision_id, job_id,
                             content_hash, quality_hash, schema_version, snapshot_uri,
                             published_member_ids, publish_started_at, effective_published_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp(), NULL)
                        """, (
                            rev_id, dataset, partition_key,
                            (parent or {}).get('revision_id'), job_id,
                            content_hash, quality_hash, schema_version, snapshot_uri,
                            _j(member_ids),
                        ))
                    self.upsert_partition_tx(conn, {
                        'partition_id': str(uuid.uuid4()),
                        'job_id': job_id, 'dataset': dataset, 'source': source,
                        'market': 'CN', 'partition_key': partition_key,
                        'expected_date': business_date, 'source_business_date': business_date,
                        'status': 'COMPLETE', 'revision_id': rev_id,
                    })
                    self.accept_partition_current_tx(
                        conn, dataset=dataset, partition_key=partition_key,
                        business_date=business_date, job_id=job_id,
                        status='COMPLETE', source=source, revision_id=rev_id,
                        contract_version=schema_version,
                    )
                    if recompute_tasks:
                        self.insert_recompute_tasks_tx(conn, recompute_tasks)

                if fail_before_commit_hook is not None:
                    fail_before_commit_hook()

                conn.commit()
            except Exception:
                conn.rollback()
                raise

        effective_published_at: Optional[datetime] = None
        if not unchanged and rev_id and ack_post_commit:
            effective_published_at = self.ack_published_revision(rev_id)

        return {
            'committed': True,
            'unchanged': unchanged,
            'revision_id': rev_id,
            'member_ids': member_ids,
            'effective_published_at': effective_published_at,
        }

    def ack_published_revision(self, revision_id: str) -> Optional[datetime]:
        """阶段 2：事务 COMMIT 返回后记录保守生效上界墙钟戳（strictly >= actual_commit）。"""
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE dataset_revision
                    SET effective_published_at = clock_timestamp()
                    WHERE revision_id = %s
                      AND effective_published_at IS NULL
                    RETURNING effective_published_at
                """, (revision_id,))
                row = cursor.fetchone()
            conn.commit()
        return row[0] if row else None

    def recover_unacked_published_revisions(self) -> int:
        """崩溃补偿：若进程在 COMMIT 后、写 effective_published_at 前退出，
        对已被 sync_partition_current 指向但尚未打确认戳的修订以当前墙钟补戳（宁晚勿早）。"""
        return self.execute_update("""
            UPDATE dataset_revision dr
            SET effective_published_at = clock_timestamp()
            FROM sync_partition_current spc
            WHERE spc.accepted_revision_id = dr.revision_id
              AND dr.effective_published_at IS NULL
        """)

    def publish_financial_period_batch(
        self,
        *,
        dataset: str,
        partition_key: str,
        business_date: str,
        job_id: str,
        source: str,
        statement_rows: Sequence[Dict[str, Any]],
        quality_issues: Sequence[Dict[str, Any]] = (),
        content_hash: str,
        quality_hash: str,
        snapshot_uri: Optional[str] = None,
        schema_version: str = 'fin_v1.3',
    ) -> Dict[str, Any]:
        """全市场报告期批量两阶段发布（execute_values 向量化入库 + 保持 Append-Only 与提交后确认戳）。"""
        import psycopg2.extras

        if not statement_rows:
            return {'committed': True, 'unchanged': True, 'revision_id': None, 'inserted': 0, 'reused': 0}

        rev_id: Optional[str] = None
        unchanged = False
        inserted = 0
        reused = 0
        now_sh = datetime.now(_TZ_SH)

        with self.get_connection() as conn:
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                        (dataset, partition_key),
                    )
                parent = self.latest_revision_tx(conn, dataset, partition_key)
                if (
                    parent is not None
                    and parent.get('content_hash') == content_hash
                    and parent.get('quality_hash') == quality_hash
                ):
                    conn.commit()
                    return {
                        'committed': True, 'unchanged': True,
                        'revision_id': str(parent['revision_id']), 'inserted': 0, 'reused': len(statement_rows),
                    }

                # 1. 一次批量查询已有最新 adjudication_seq，实现零逐行往返的 Append-Only 去重/演进
                sample = statement_rows[0]
                with conn.cursor() as cursor:
                    cursor.execute("""
                        SELECT DISTINCT ON (canonical_code, report_period, fact_period, scope)
                            canonical_code, report_period, fact_period, scope,
                            stmt_version_id, adjudication_seq, version_basis,
                            release_id, quality_status, content_hash
                        FROM financial_statement_version
                        WHERE source = %s AND source_version = %s
                          AND taxonomy_version = %s AND parser_version = %s
                        ORDER BY canonical_code, report_period, fact_period, scope, adjudication_seq DESC
                    """, (
                        sample['source'], sample['source_version'],
                        sample['taxonomy_version'], sample['parser_version'],
                    ))
                    existing_map = {
                        (r[0], r[1], r[2], r[3]): r[4:]
                        for r in cursor.fetchall()
                    }

                base_cols = [
                    'stmt_version_id', 'canonical_code', 'report_period', 'fact_period',
                    'is_comparative', 'scope', 'industry_template', 'currency',
                    'source', 'source_version', 'taxonomy_version', 'parser_version',
                    'adjudication_seq', 'supersedes_version_id', 'release_id',
                    'version_basis', 'precision_class', 'is_full_statement',
                    'artifact_sha256', 'artifact_rel_path',
                    'first_observed_at', 'parsed_at', 'accepted_at', 'quality_status',
                ]
                tail_cols = ['items', 'item_statuses', 'unmapped_extras', 'provenance', 'content_hash']
                all_cols = base_cols + CORE_WIDE_COLUMNS + tail_cols

                to_insert: List[Tuple[Any, ...]] = []
                member_stmt_ids: List[str] = []

                for row in statement_rows:
                    key = (row['canonical_code'], row['report_period'], row['fact_period'], row.get('scope') or 'consolidated')
                    ex = existing_map.get(key)
                    adj_seq = 0
                    supersedes_id = row.get('supersedes_version_id')
                    if ex is not None:
                        ex_id, ex_seq, ex_basis, ex_rel, ex_qs, ex_ch = ex
                        if (
                            ex_basis == row['version_basis']
                            and ex_rel == row.get('release_id')
                            and ex_qs == (row.get('quality_status') or 'VALID')
                            and ex_ch == row['content_hash']
                        ):
                            member_stmt_ids.append(str(ex_id))
                            reused += 1
                            continue
                        adj_seq = int(ex_seq) + 1
                        supersedes_id = str(ex_id)

                    sid = str(row.get('stmt_version_id') or uuid.uuid4())
                    member_stmt_ids.append(sid)
                    items = row.get('items') or {}
                    vals: List[Any] = [
                        sid, row['canonical_code'], row['report_period'], row['fact_period'],
                        bool(row.get('is_comparative', False)),
                        row.get('scope') or 'consolidated',
                        row.get('industry_template') or 'general',
                        row.get('currency') or 'CNY',
                        row['source'], row['source_version'],
                        row['taxonomy_version'], row['parser_version'],
                        adj_seq, supersedes_id, row.get('release_id'),
                        row['version_basis'], row['precision_class'],
                        bool(row.get('is_full_statement', False)),
                        row.get('artifact_sha256'), row.get('artifact_rel_path'),
                        row.get('first_observed_at') or now_sh,
                        row.get('parsed_at') or now_sh,
                        row.get('accepted_at'),
                        row.get('quality_status') or 'VALID',
                    ]
                    for c in CORE_WIDE_COLUMNS:
                        v = row.get(c)
                        if v is None and c in items:
                            v = items[c]
                        vals.append(v)
                    vals.extend([
                        _j(items), _j(row.get('item_statuses') or {}),
                        _j(row.get('unmapped_extras') or []), _j(row.get('provenance') or {}),
                        row['content_hash'],
                    ])
                    to_insert.append(tuple(vals))

                if to_insert:
                    with conn.cursor() as cursor:
                        psycopg2.extras.execute_values(
                            cursor,
                            f"INSERT INTO financial_statement_version ({', '.join(all_cols)}) VALUES %s",
                            to_insert,
                            page_size=500,
                        )
                    inserted = len(to_insert)

                if quality_issues:
                    self.insert_quality_issues_tx(conn, quality_issues)

                rev_id = str(uuid.uuid4())
                member_ids = {'stmt_version_ids': member_stmt_ids, 'note_ids': [], 'release_ids': []}
                with conn.cursor() as cursor:
                    cursor.execute("""
                        INSERT INTO dataset_revision
                        (revision_id, dataset, partition_key, parent_revision_id, job_id,
                         content_hash, quality_hash, schema_version, snapshot_uri,
                         published_member_ids, publish_started_at, effective_published_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp(), NULL)
                    """, (
                        rev_id, dataset, partition_key,
                        (parent or {}).get('revision_id'), job_id,
                        content_hash, quality_hash, schema_version, snapshot_uri,
                        _j(member_ids),
                    ))
                self.upsert_partition_tx(conn, {
                    'partition_id': str(uuid.uuid4()),
                    'job_id': job_id, 'dataset': dataset, 'source': source,
                    'market': 'CN', 'partition_key': partition_key,
                    'expected_date': business_date, 'source_business_date': business_date,
                    'status': 'COMPLETE', 'revision_id': rev_id,
                })
                self.accept_partition_current_tx(
                    conn, dataset=dataset, partition_key=partition_key,
                    business_date=business_date, job_id=job_id,
                    status='COMPLETE', source=source, revision_id=rev_id,
                    contract_version=schema_version,
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

        eff_pub = self.ack_published_revision(rev_id) if rev_id else None
        return {
            'committed': True, 'unchanged': unchanged, 'revision_id': rev_id,
            'inserted': inserted, 'reused': reused, 'effective_published_at': eff_pub,
        }

    # ---------- 5. 三模式严格选版查询（零 ::date 越界后门） ----------

    def fetch_latest_revision_fingerprint(self, dataset: str = 'financial_statement') -> str:
        """极速计算当前正式发布分区的修订指纹（用于强一致进程级热缓存，新发布即刻失效）。"""
        import hashlib
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT spc.partition_key, spc.accepted_revision_id
                    FROM sync_partition_current spc
                    JOIN dataset_revision dr ON dr.revision_id = spc.accepted_revision_id
                    WHERE spc.dataset = %s
                      AND dr.effective_published_at IS NOT NULL
                    ORDER BY spc.partition_key
                """, (dataset,))
                rows = cursor.fetchall()
        raw = '|'.join(f'{k}:{v}' for k, v in rows)
        return hashlib.sha256(raw.encode('utf-8')).hexdigest()

    def fetch_published_statements_latest(
        self,
        canonical_codes: Optional[Sequence[str]] = None,
        scope: str = 'consolidated',
        include_comparative: bool = True,
        compact_wide: bool = False,
    ) -> List[Dict[str, Any]]:
        """latest 视图：直接读取 sync_partition_current 指向的最新正式发布成员（VALID）。

        compact_wide=True 时仅投影 41 个高频核心宽表列 + 关键五态，通过裸 tuple 游标规避
        全市场 44k 行巨大 JSONB 反序列化开销，将全市场冷加载压至 < 1.0s 且估值口径逐位一致。
        """
        cond_code = ''
        params: List[Any] = [scope]
        if canonical_codes:
            cond_code = 'AND sv.canonical_code = ANY(%s)'
            params.append(list(set(canonical_codes)))
        comp_cond = '' if include_comparative else 'AND sv.is_comparative IS FALSE'

        if compact_wide:
            wide_sql = ', '.join(f'sv.{c}' for c in CORE_WIDE_COLUMNS)
            meta_cols = (
                'stmt_version_id', 'canonical_code', 'report_period', 'fact_period',
                'is_comparative', 'scope', 'industry_template', 'currency',
                'source', 'source_version', 'taxonomy_version', 'parser_version',
                'adjudication_seq', 'release_id', 'version_basis', 'precision_class',
                'is_full_statement', 'first_observed_at', 'parsed_at', 'accepted_at',
                'quality_status', 'lineage_revision_id',
                'published_at', 'published_precision', 'available_from',
                'revision_seq', 'has_retrospective_restatement', 'release_availability_basis',
            )
            key_status_fields = (
                'other_equity_instruments', 'short_term_borrowings',
                'current_portion_noncurrent_debt', 'long_term_borrowings',
                'bonds_payable', 'lease_liabilities',
            )
            status_sql = ', '.join(
                f"sv.item_statuses->>'{k}'" for k in key_status_fields
            )
            sql = f"""
                WITH cur_members AS (
                    SELECT DISTINCT jsonb_array_elements_text(
                        COALESCE(dr.published_member_ids->'stmt_version_ids', '[]'::jsonb)
                    ) AS stmt_version_id,
                    dr.revision_id AS lineage_revision_id
                    FROM sync_partition_current spc
                    JOIN dataset_revision dr ON dr.revision_id = spc.accepted_revision_id
                    WHERE spc.dataset = 'financial_statement'
                      AND dr.effective_published_at IS NOT NULL
                )
                SELECT sv.stmt_version_id, sv.canonical_code, sv.report_period, sv.fact_period,
                       sv.is_comparative, sv.scope, sv.industry_template, sv.currency,
                       sv.source, sv.source_version, sv.taxonomy_version, sv.parser_version,
                       sv.adjudication_seq, sv.release_id, sv.version_basis, sv.precision_class,
                       sv.is_full_statement, sv.first_observed_at, sv.parsed_at, sv.accepted_at,
                       sv.quality_status, cm.lineage_revision_id,
                       rel.published_at, rel.published_precision, rel.available_from,
                       rel.revision_seq, rel.has_retrospective_restatement,
                       rel.availability_basis AS release_availability_basis,
                       {wide_sql},
                       {status_sql}
                FROM cur_members cm
                JOIN financial_statement_version sv ON sv.stmt_version_id = cm.stmt_version_id
                LEFT JOIN financial_disclosure_release rel ON rel.release_id = sv.release_id
                WHERE sv.scope = %s
                  AND sv.quality_status = 'VALID'
                  {comp_cond}
                  {cond_code}
                ORDER BY sv.canonical_code, sv.fact_period DESC, sv.report_period DESC,
                         CASE sv.precision_class
                             WHEN 'cent_exact' THEN 1
                             WHEN 'rounded_1e4' THEN 2
                             WHEN 'float32_7sig' THEN 3
                             ELSE 4 END ASC,
                         sv.adjudication_seq DESC
            """
            n_meta = len(meta_cols)
            n_wide = len(CORE_WIDE_COLUMNS)
            out: List[Dict[str, Any]] = []
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(sql, tuple(params))
                    for tup in cursor.fetchall():
                        rec = dict(zip(meta_cols, tup[:n_meta]))
                        items: Dict[str, Any] = {}
                        statuses: Dict[str, str] = {}
                        for idx, col in enumerate(CORE_WIDE_COLUMNS):
                            val = tup[n_meta + idx]
                            if val is not None:
                                items[col] = format(val.normalize(), 'f') if hasattr(val, 'normalize') else str(val)
                                statuses[col] = 'reported'
                        st_off = n_meta + n_wide
                        for idx, sk in enumerate(key_status_fields):
                            sv_st = tup[st_off + idx]
                            if sv_st is not None:
                                statuses[sk] = sv_st
                        rec['items'] = items
                        rec['item_statuses'] = statuses
                        out.append(rec)
            return out

        return self.execute_query(f"""
            WITH cur_members AS (
                SELECT DISTINCT jsonb_array_elements_text(
                    COALESCE(dr.published_member_ids->'stmt_version_ids', '[]'::jsonb)
                ) AS stmt_version_id,
                dr.revision_id AS lineage_revision_id
                FROM sync_partition_current spc
                JOIN dataset_revision dr ON dr.revision_id = spc.accepted_revision_id
                WHERE spc.dataset = 'financial_statement'
                  AND dr.effective_published_at IS NOT NULL
            )
            SELECT sv.stmt_version_id, sv.canonical_code, sv.report_period, sv.fact_period,
                   sv.is_comparative, sv.scope, sv.industry_template, sv.currency,
                   sv.source, sv.source_version, sv.taxonomy_version, sv.parser_version,
                   sv.adjudication_seq, sv.supersedes_version_id, sv.release_id,
                   sv.version_basis, sv.precision_class, sv.is_full_statement,
                   sv.artifact_sha256, sv.artifact_rel_path,
                   sv.first_observed_at, sv.parsed_at, sv.accepted_at, sv.quality_status,
                   sv.items, sv.item_statuses, sv.provenance, sv.content_hash,
                   cm.lineage_revision_id,
                   rel.published_at, rel.published_precision, rel.available_from,
                   rel.revision_seq, rel.has_retrospective_restatement,
                   rel.availability_basis AS release_availability_basis
            FROM cur_members cm
            JOIN financial_statement_version sv ON sv.stmt_version_id = cm.stmt_version_id
            LEFT JOIN financial_disclosure_release rel ON rel.release_id = sv.release_id
            WHERE sv.scope = %s
              AND sv.quality_status = 'VALID'
              {comp_cond}
              {cond_code}
            ORDER BY sv.canonical_code, sv.fact_period DESC, sv.report_period DESC,
                     CASE sv.precision_class
                         WHEN 'cent_exact' THEN 1
                         WHEN 'rounded_1e4' THEN 2
                         WHEN 'float32_7sig' THEN 3
                         ELSE 4 END ASC,
                     sv.adjudication_seq DESC
        """, tuple(params))

    def fetch_published_statements_disclosure_asof(
        self,
        cutoff_at: datetime,
        canonical_codes: Optional[Sequence[str]] = None,
        scope: str = 'consolidated',
        include_comparative: bool = True,
    ) -> List[Dict[str, Any]]:
        """disclosure_version_asof 视图（E02 零越界：统一严格比较 rel.available_from <= cutoff_at）。"""
        cond_code = ''
        params: List[Any] = [scope, cutoff_at]
        if canonical_codes:
            cond_code = 'AND sv.canonical_code = ANY(%s)'
            params.append(list(set(canonical_codes)))
        comp_cond = '' if include_comparative else 'AND sv.is_comparative IS FALSE'
        return self.execute_query(f"""
            WITH latest_adj AS (
                SELECT DISTINCT ON (
                    sv.canonical_code, sv.report_period, sv.fact_period, sv.scope,
                    sv.source, sv.source_version, sv.taxonomy_version, sv.parser_version
                )
                    sv.*
                FROM financial_statement_version sv
                ORDER BY sv.canonical_code, sv.report_period, sv.fact_period, sv.scope,
                         sv.source, sv.source_version, sv.taxonomy_version, sv.parser_version,
                         sv.adjudication_seq DESC
            )
            SELECT sv.*,
                   rel.published_at, rel.published_precision, rel.available_from,
                   rel.revision_seq, rel.has_retrospective_restatement,
                   rel.availability_basis AS release_availability_basis
            FROM latest_adj sv
            JOIN financial_disclosure_release rel ON rel.release_id = sv.release_id
            WHERE sv.scope = %s
              AND sv.quality_status = 'VALID'
              AND sv.version_basis = 'DISCLOSURE_LINKED'
              AND rel.available_from <= %s
              {comp_cond}
              {cond_code}
            ORDER BY sv.canonical_code, sv.fact_period DESC, rel.revision_seq DESC,
                     CASE sv.precision_class
                         WHEN 'cent_exact' THEN 1
                         WHEN 'rounded_1e4' THEN 2
                         WHEN 'float32_7sig' THEN 3
                         ELSE 4 END ASC,
                     sv.accepted_at DESC NULLS LAST
        """, tuple(params))

    def fetch_published_statements_system_observed_asof(
        self,
        cutoff_at: datetime,
        canonical_codes: Optional[Sequence[str]] = None,
        scope: str = 'consolidated',
        include_comparative: bool = True,
    ) -> List[Dict[str, Any]]:
        """system_observed_asof 视图（E03.1 + E03.2 严格系统回放）。

        只读取各逻辑分区在 cutoff_at 之前已完成正式提交确认（effective_published_at <= cutoff_at）
        的最新一条 dataset_revision 所冻结的成员，并验证四重时间戳（观测、解析、验收、公开可用）
        全部 <= cutoff_at 且非 LEGACY_UNKNOWN。后续新冲突裁定不会回溯篡改历史回放结果！
        """
        cond_code = ''
        params: List[Any] = [cutoff_at, scope, cutoff_at, cutoff_at, cutoff_at, cutoff_at]
        if canonical_codes:
            cond_code = 'AND sv.canonical_code = ANY(%s)'
            params.append(list(set(canonical_codes)))
        comp_cond = '' if include_comparative else 'AND sv.is_comparative IS FALSE'
        return self.execute_query(f"""
            WITH hist_pub AS (
                SELECT DISTINCT ON (dataset, partition_key)
                    revision_id, published_member_ids, effective_published_at
                FROM dataset_revision
                WHERE dataset = 'financial_statement'
                  AND effective_published_at IS NOT NULL
                  AND effective_published_at <= %s
                ORDER BY dataset, partition_key, effective_published_at DESC
            ),
            hist_members AS (
                SELECT DISTINCT jsonb_array_elements_text(
                    COALESCE(hp.published_member_ids->'stmt_version_ids', '[]'::jsonb)
                ) AS stmt_version_id,
                hp.revision_id AS lineage_revision_id,
                hp.effective_published_at
                FROM hist_pub hp
            )
            SELECT sv.*, hm.lineage_revision_id, hm.effective_published_at,
                   rel.published_at, rel.published_precision, rel.available_from,
                   rel.revision_seq, rel.has_retrospective_restatement,
                   rel.availability_basis AS release_availability_basis
            FROM hist_members hm
            JOIN financial_statement_version sv ON sv.stmt_version_id = hm.stmt_version_id
            JOIN financial_disclosure_release rel ON rel.release_id = sv.release_id
            WHERE sv.scope = %s
              AND sv.quality_status = 'VALID'
              AND sv.version_basis = 'DISCLOSURE_LINKED'
              AND rel.availability_basis = 'SYSTEM_OBSERVED'
              AND rel.available_from <= %s
              AND sv.first_observed_at <= %s
              AND sv.parsed_at <= %s
              AND sv.accepted_at IS NOT NULL AND sv.accepted_at <= %s
              {comp_cond}
              {cond_code}
            ORDER BY sv.canonical_code, sv.fact_period DESC, rel.revision_seq DESC,
                     sv.adjudication_seq DESC
        """, tuple(params))

    def fetch_statements_by_version_ids(self, stmt_version_ids: Sequence[str]) -> List[Dict[str, Any]]:
        """离线重放专用：按不可变主键精确取回历史清单锁定的三表版本行。"""
        if not stmt_version_ids:
            return []
        return self.execute_query("""
            SELECT sv.*,
                   rel.published_at, rel.published_precision, rel.available_from,
                   rel.revision_seq, rel.has_retrospective_restatement,
                   rel.availability_basis AS release_availability_basis
            FROM financial_statement_version sv
            LEFT JOIN financial_disclosure_release rel ON rel.release_id = sv.release_id
            WHERE sv.stmt_version_id = ANY(%s)
            ORDER BY sv.canonical_code, sv.fact_period DESC, sv.adjudication_seq DESC
        """, (list(set(stmt_version_ids)),))

    def fetch_notes_by_ids(self, note_ids: Sequence[str]) -> List[Dict[str, Any]]:
        if not note_ids:
            return []
        return self.execute_query("""
            SELECT * FROM financial_note_record
            WHERE note_id = ANY(%s)
            ORDER BY canonical_code, fact_period DESC, topic, axis, item_key
        """, (list(set(note_ids)),))

    def fetch_published_notes(
        self,
        *,
        visibility_mode: str,
        cutoff_at: Optional[datetime] = None,
        canonical_codes: Optional[Sequence[str]] = None,
        topics: Optional[Sequence[str]] = None,
        scope: str = 'consolidated',
    ) -> List[Dict[str, Any]]:
        """与三表完全对称的三模式附注查询（支持 system_observed_asof 正式发布时点门禁）。"""
        conds = ['nr.scope = %s', "nr.quality_status = 'VALID'"]
        params: List[Any] = []

        if visibility_mode == 'system_observed_asof':
            if cutoff_at is None:
                raise ValueError('system_observed_asof 必须传入 cutoff_at')
            base_cte = """
                WITH hist_pub AS (
                    SELECT DISTINCT ON (dataset, partition_key)
                        revision_id, published_member_ids, effective_published_at
                    FROM dataset_revision
                    WHERE dataset = 'financial_note'
                      AND effective_published_at IS NOT NULL
                      AND effective_published_at <= %s
                    ORDER BY dataset, partition_key, effective_published_at DESC
                ),
                members AS (
                    SELECT DISTINCT jsonb_array_elements_text(
                        COALESCE(hp.published_member_ids->'note_ids', '[]'::jsonb)
                    ) AS note_id
                    FROM hist_pub hp
                )
                SELECT nr.* FROM members m
                JOIN financial_note_record nr ON nr.note_id = m.note_id
                JOIN financial_disclosure_release rel ON rel.release_id = nr.release_id
            """
            params.append(cutoff_at)
            params.append(scope)
            conds.extend([
                "nr.version_basis = 'DISCLOSURE_LINKED'",
                "rel.availability_basis = 'SYSTEM_OBSERVED'",
                'rel.available_from <= %s',
                'nr.first_observed_at <= %s',
                'nr.parsed_at <= %s',
                'nr.accepted_at IS NOT NULL AND nr.accepted_at <= %s',
            ])
            params.extend([cutoff_at, cutoff_at, cutoff_at, cutoff_at])
        elif visibility_mode == 'disclosure_version_asof':
            if cutoff_at is None:
                raise ValueError('disclosure_version_asof 必须传入 cutoff_at')
            base_cte = """
                SELECT nr.* FROM financial_note_record nr
                JOIN financial_disclosure_release rel ON rel.release_id = nr.release_id
            """
            params.append(scope)
            conds.extend(["nr.version_basis = 'DISCLOSURE_LINKED'", 'rel.available_from <= %s'])
            params.append(cutoff_at)
        else:
            base_cte = """
                WITH cur_members AS (
                    SELECT DISTINCT jsonb_array_elements_text(
                        COALESCE(dr.published_member_ids->'note_ids', '[]'::jsonb)
                    ) AS note_id
                    FROM sync_partition_current spc
                    JOIN dataset_revision dr ON dr.revision_id = spc.accepted_revision_id
                    WHERE spc.dataset = 'financial_note'
                      AND dr.effective_published_at IS NOT NULL
                )
                SELECT nr.* FROM cur_members cm
                JOIN financial_note_record nr ON nr.note_id = cm.note_id
            """
            params.append(scope)

        if canonical_codes:
            conds.append('nr.canonical_code = ANY(%s)')
            params.append(list(set(canonical_codes)))
        if topics:
            conds.append('nr.topic = ANY(%s)')
            params.append(list(set(topics)))

        sql = f"{base_cte} WHERE {' AND '.join(conds)} ORDER BY nr.canonical_code, nr.fact_period DESC, nr.topic, nr.axis, nr.item_key, nr.adjudication_seq DESC"
        return self.execute_query(sql, tuple(params))
