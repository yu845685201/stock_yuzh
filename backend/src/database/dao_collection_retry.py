"""补采待办与域冷却 DAO（数据采集链路耗时优化技术方案 V1.1 §5，批次3）

两张控制表：

- ``sync_collection_retry``：持久化待补任务（按 数据集+源+业务分区 唯一）。主流程
  遇到风控急停/失败/数据滞后时**不再原地 sleep**，登记后释放工作线程；补采作业
  （sync-review-pending）按到期记录领取执行。
- ``sync_domain_cooldown``：按共享请求域/资源组保存 ``blocked_until``。主流程、
  手动入口及补采进程共用冷却，交易所域（disclosure/lhb/margin/etf_scale）串行。

与既有 DAO 的边界（同 dao_collection_lineage）：

- ``*_tx`` 方法只在调用者事务内执行、绝不 commit——登记分区结果与新待办用同一事务
  （§5.1"登记分区结果与新待办用同一事务"）；
- 领取用短事务 + FOR UPDATE SKIP LOCKED + 有时限租约 + lease_token；
  外部请求（runner）在事务外执行，确认完成前校验 token（§5.1）。
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import psycopg2.extras

logger = logging.getLogger(__name__)

# missing_scope 列表键并集上限（超出截断并记数，防极端场景 JSONB 膨胀）
_MISSING_SCOPE_LIST_MAX = 2000


def _j(value: Any) -> str:
    return json_dumps(value)


def json_dumps(value: Any) -> str:
    import json
    return json.dumps(value, ensure_ascii=False, default=str)


def _merge_missing_scope(existing: Any,
                         incoming: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """missing_scope 幂等合并（限流方案 §4.3：子项按稳定业务键合并）。

    标量键新值覆盖；列表键并集去重（原 SQL ``||`` 浅合并会让两批子项
    在同一字段下互相覆盖，如 {'detail':...} 与 {'seats':[...]} 之外的
    同键重复登记）。超上限截断并记数。
    """
    if incoming is None:
        return existing if isinstance(existing, dict) else None
    if not isinstance(existing, dict):
        return dict(incoming)
    merged = dict(existing)
    for key, value in incoming.items():
        if isinstance(value, list):
            old = merged.get(key)
            if isinstance(old, list):
                seen = {json_dumps(x) for x in old}
                for item in value:
                    sig = json_dumps(item)
                    if sig not in seen:
                        seen.add(sig)
                        old.append(item)
                if len(old) > _MISSING_SCOPE_LIST_MAX:
                    overflow = len(old) - _MISSING_SCOPE_LIST_MAX
                    merged[key] = old[:_MISSING_SCOPE_LIST_MAX] + [{'_truncated': overflow}]
                else:
                    merged[key] = old
            else:
                merged[key] = value
        else:
            merged[key] = value
    return merged


# 交易所域（共用同一出口 IP，2026-11-17 403 风控教训）：披露/龙虎榜/两融/ETF 份额/期权
# （限流方案 20261120 §3 P0：期权补入覆盖范围；新登记按主机级域（domain_gate），
#  此源级映射保留为兜底与旧记录兼容）
EXCHANGE_DOMAIN_SOURCES = {'disclosure', 'lhb', 'margin', 'etf_scale', 'option'}
DOMAIN_EXCHANGE = 'exchange'

# 结算类别（技术方案 v1.2 §4.1.3 四分法重试预算；与 collection_quality_policy
# 的 SettlementKind 对齐，此处用字符串避免 DAO 层反向依赖 sync 策略模块）
SETTLE_DONE = 'DONE'
SETTLE_PROGRESS = 'PROGRESS'
SETTLE_WAIT_PUBLICATION = 'WAIT_PUBLICATION'
SETTLE_DEGRADED_PROBE = 'DEGRADED_PROBE'
SETTLE_TRANSIENT_ERROR = 'TRANSIENT_ERROR'
SETTLE_NO_PROGRESS = 'NO_PROGRESS'
_SETTLE_KINDS = {SETTLE_DONE, SETTLE_PROGRESS, SETTLE_WAIT_PUBLICATION,
                 SETTLE_DEGRADED_PROBE, SETTLE_TRANSIENT_ERROR, SETTLE_NO_PROGRESS}


def build_retry_key(partition_key: str, action: str = 'SOURCE_RETRY',
                    scope_key: str = 'full') -> str:
    """统一补采键构造器（技术方案 v1.2 §4.1.3，闭合 F4）。

    ``partition_key`` 必须符合 5/6 段竖线规范
    （``日期|市场|交易所|数据集|子数据集[|代码]``，collection_contracts.
    build_partition_key 产物）。日期、市场、数据集必填；六段逐标的键还要求代码。
    交易所和子数据集可为空，以支持全市场非分交易所数据源；任意段仍禁止字面 ``None``。
    retry_key = ``{partition_key}|{action}|{scope_key}``——同一分区不同动作/范围
    的待办互不串键。
    """
    if not partition_key or not str(partition_key).strip():
        raise ValueError('build_retry_key: partition_key 不能为空（禁止 None|... 串键）')
    pk = str(partition_key).strip()
    parts = pk.split('|')
    required_indices = (0, 1, 3, 5) if len(parts) == 6 else (0, 1, 3)
    if (len(parts) not in (5, 6)
            or any(not parts[i].strip() for i in required_indices)
            or any(part.strip().lower() == 'none' for part in parts)):
        raise ValueError(
            f'build_retry_key: partition_key 不符合 5/6 段规范: {pk!r}')
    if not action or '|' in action or not scope_key or '|' in scope_key:
        raise ValueError(f'build_retry_key: action/scope_key 非法: {action!r}/{scope_key!r}')
    return f'{pk}|{action}|{scope_key}'


def domain_for_source(source: str) -> Optional[str]:
    """源 → 共享请求域；交易所系源归 exchange 域，其余各自独立（无共享域冷却）"""
    return DOMAIN_EXCHANGE if source in EXCHANGE_DOMAIN_SOURCES else None


class CollectionRetryDaoMixin:
    """补采待办（sync_collection_retry）与域冷却（sync_domain_cooldown）"""

    _RETRY_TABLE_DDL: Dict[str, str] = {
        'sync_collection_retry': """
            CREATE TABLE IF NOT EXISTS sync_collection_retry (
                retry_id VARCHAR(36) PRIMARY KEY,
                retry_key VARCHAR(300) NOT NULL,
                dataset VARCHAR(64) NOT NULL,
                source VARCHAR(64),
                target_date VARCHAR(8) NOT NULL,
                market VARCHAR(16) DEFAULT 'CN',
                partition_key VARCHAR(256),
                action VARCHAR(24) NOT NULL DEFAULT 'SOURCE_RETRY',
                reason VARCHAR(32),
                missing_scope JSONB,
                domain VARCHAR(32),
                retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                progress_rounds INTEGER NOT NULL DEFAULT 0,
                max_progress_rounds INTEGER NOT NULL DEFAULT 50,
                no_progress_attempts INTEGER NOT NULL DEFAULT 0,
                deadline_at TIMESTAMPTZ,
                status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                lease_token VARCHAR(36),
                lease_owner VARCHAR(128),
                lease_until TIMESTAMPTZ,
                parent_job_id VARCHAR(36),
                last_error TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """,
        'sync_domain_cooldown': """
            CREATE TABLE IF NOT EXISTS sync_domain_cooldown (
                domain VARCHAR(32) PRIMARY KEY,
                blocked_until TIMESTAMPTZ,
                reason TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """,
    }

    # 域门列（限流方案 20261120 §2：共享发送节拍 + 发送时隙；幂等补列）
    _GATE_ALTER_DDL: List[str] = [
        "ALTER TABLE sync_domain_cooldown ADD COLUMN IF NOT EXISTS next_send_at TIMESTAMPTZ",
        "ALTER TABLE sync_domain_cooldown ADD COLUMN IF NOT EXISTS slot_owner VARCHAR(128)",
        "ALTER TABLE sync_domain_cooldown ADD COLUMN IF NOT EXISTS slot_until TIMESTAMPTZ",
    ]

    # v1.2 四分法预算增量列（技术方案 §4.1.3；与迁移 SQL 20261209 同步，幂等补列）
    _V12_ALTER_DDL: List[str] = [
        "ALTER TABLE sync_collection_retry ADD COLUMN IF NOT EXISTS progress_rounds INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE sync_collection_retry ADD COLUMN IF NOT EXISTS max_progress_rounds INTEGER NOT NULL DEFAULT 50",
        "ALTER TABLE sync_collection_retry ADD COLUMN IF NOT EXISTS no_progress_attempts INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE sync_collection_retry ADD COLUMN IF NOT EXISTS deadline_at TIMESTAMPTZ",
    ]

    _RETRY_INDEX_DDL: List[str] = [
        "CREATE UNIQUE INDEX IF NOT EXISTS uk_sync_retry_key "
        "ON sync_collection_retry (retry_key)",
        # 到期任务索引（§5.1：对到期任务建索引）
        "CREATE INDEX IF NOT EXISTS idx_sync_retry_due "
        "ON sync_collection_retry (status, retry_at)",
        "CREATE INDEX IF NOT EXISTS idx_sync_retry_lease "
        "ON sync_collection_retry (status, lease_until)",
    ]

    def ensure_collection_retry_tables(self) -> None:
        """补采控制表 ensure 完成（幂等；DDL 同步维护在 doc/migrations/20261209_*.sql）"""
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                for ddl in self._RETRY_TABLE_DDL.values():
                    cursor.execute(ddl)
                for idx in self._RETRY_INDEX_DDL:
                    cursor.execute(idx)
                for ddl in self._GATE_ALTER_DDL:
                    cursor.execute(ddl)
                for ddl in self._V12_ALTER_DDL:
                    cursor.execute(ddl)
            conn.commit()
        logger.info('补采控制表 ensure 完成（sync_collection_retry/sync_domain_cooldown）')

    # ---------- 登记（*_tx：调用方事务内执行） ----------

    def register_retry_tx(self, conn: Any, *, dataset: str, target_date: str,
                          retry_id: Optional[str] = None, source: Optional[str] = None,
                          market: str = 'CN', partition_key: Optional[str] = None,
                          action: str = 'SOURCE_RETRY', reason: Optional[str] = None,
                          missing_scope: Optional[Dict[str, Any]] = None,
                          domain: Optional[str] = None,
                          retry_at: Optional[datetime] = None,
                          max_attempts: int = 3,
                          parent_job_id: Optional[str] = None,
                          last_error: Optional[str] = None,
                          sub_key: Optional[str] = None) -> None:
        """登记/合并补采任务（§5.1：同一缺口重复登记幂等合并，保留尚未处理的范围）。

        幂等合并语义：已存在同 retry_key 的 PENDING/LEASED 任务时——retry_at 取更早
        （尽快可试）、missing_scope 合并（标量覆盖/列表并集，防两批子项互覆）、
        attempts 不重置；DONE 的任务重新打开（新一轮缺口）。

        ``sub_key``：子分区键（附件/席位/年度窗等子项缺口，方案 §4.3）。

        retry_key 构造（技术方案 v1.2 §4.1.3 统一键）：
        - 传入 ``partition_key``（5/6 段）→ ``build_retry_key(partition_key, action,
          sub_key or 'full')``——同一分区的待办与 advisory lock 共享同一逻辑身份；
        - 未传 partition_key 的旧调用方 → 旧格式 ``{dataset}|{market}|{target_date}
          [|{sub_key}]``（存量兼容；dataset/target_date 为空直接拒绝，严禁 'None|...'）。
        """
        if partition_key:
            retry_key = build_retry_key(partition_key, action, sub_key or 'full')
        else:
            if not dataset or not target_date or not market:
                raise ValueError(
                    'register_retry_tx: dataset/target_date/market 均不得为空'
                    f'（dataset={dataset!r}, target_date={target_date!r}, market={market!r}）')
            retry_key = f'{dataset}|{market}|{target_date}'
            if sub_key:
                retry_key = f'{retry_key}|{sub_key}'
        with conn.cursor() as cursor:
            # 幂等合并：先锁行取已有 missing_scope，Python 合并后写回
            cursor.execute(
                "SELECT missing_scope FROM sync_collection_retry "
                "WHERE retry_key = %s FOR UPDATE", (retry_key,))
            row = cursor.fetchone()
            merged_scope = _merge_missing_scope(row[0] if row else None, missing_scope)
            cursor.execute("""
                INSERT INTO sync_collection_retry
                    (retry_id, retry_key, dataset, source, target_date, market,
                     partition_key, action, reason, missing_scope, domain,
                     retry_at, max_attempts, parent_job_id, last_error, status)
                VALUES (%(retry_id)s, %(retry_key)s, %(dataset)s, %(source)s,
                        %(target_date)s, %(market)s, %(partition_key)s, %(action)s,
                        %(reason)s, %(missing_scope)s, %(domain)s,
                        COALESCE(%(retry_at)s, NOW()), %(max_attempts)s,
                        %(parent_job_id)s, %(last_error)s, 'PENDING')
                ON CONFLICT (retry_key) DO UPDATE SET
                    target_date = EXCLUDED.target_date,
                    reason = EXCLUDED.reason,
                    domain = EXCLUDED.domain,
                    parent_job_id = EXCLUDED.parent_job_id,
                    last_error = EXCLUDED.last_error,
                    missing_scope = EXCLUDED.missing_scope,
                    retry_at = LEAST(sync_collection_retry.retry_at,
                                     COALESCE(EXCLUDED.retry_at, NOW())),
                    status = CASE WHEN sync_collection_retry.status = 'DONE'
                                  THEN 'PENDING' ELSE sync_collection_retry.status END,
                    updated_at = NOW()
            """, {
                'retry_id': retry_id or str(uuid.uuid4()),
                'retry_key': retry_key,
                'dataset': dataset, 'source': source, 'target_date': target_date,
                'market': market, 'partition_key': partition_key,
                'action': action,
                'reason': reason,
                'missing_scope': _j(merged_scope) if merged_scope is not None else None,
                'domain': domain, 'retry_at': retry_at,
                'max_attempts': max_attempts, 'parent_job_id': parent_job_id,
                'last_error': last_error,
            })

    def register_domain_cooldown_tx(self, conn: Any, domain: str,
                                    blocked_until: datetime,
                                    reason: Optional[str] = None) -> None:
        """登记/延长域冷却（blocked_until 取更晚；§5.1 域冷却记录）"""
        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO sync_domain_cooldown (domain, blocked_until, reason, updated_at)
                VALUES (%s, %s, %s, NOW())
                ON CONFLICT (domain) DO UPDATE SET
                    blocked_until = GREATEST(sync_domain_cooldown.blocked_until, EXCLUDED.blocked_until),
                    reason = EXCLUDED.reason,
                    updated_at = NOW()
            """, (domain, blocked_until, reason))

    # ---------- 独立短事务包装（管理器即时登记；方案 §2"真实拒绝一经确认即独立提交冷却"） ----------

    def register_retry(self, **kwargs: Any) -> None:
        """独立短事务登记补采任务/子项缺口（不等编排汇总；参数同 register_retry_tx）"""
        with self.get_connection() as conn:
            self.register_retry_tx(conn, **kwargs)
            conn.commit()

    def register_domain_cooldown(self, domain: str, blocked_until: datetime,
                                 reason: Optional[str] = None) -> None:
        """独立短事务登记/延长域冷却"""
        with self.get_connection() as conn:
            self.register_domain_cooldown_tx(conn, domain, blocked_until, reason=reason)
            conn.commit()

    def check_domain_cooldown(self, domain: Optional[str]) -> int:
        """域剩余冷却秒数（0=无冷却；兼容旧 exchange 域记录直到其过期）"""
        if not domain:
            return 0
        rows = self.execute_query(
            "SELECT MAX(blocked_until) AS mx FROM sync_domain_cooldown "
            "WHERE domain IN (%s, %s) AND blocked_until > NOW()",
            (domain, DOMAIN_EXCHANGE))
        mx = rows[0].get('mx') if rows else None
        if not mx:
            return 0
        return int((mx - datetime.now(timezone.utc)).total_seconds())

    # ---------- 子项缺口（SCOPE_RETRY）读取与就地结清（限流方案 §4.3） ----------

    @staticmethod
    def _scope_retry_keys(dataset: str, target_date: str, sub_key: str,
                          partition_key: Optional[str] = None) -> List[str]:
        """子项缺口候选键（新键优先，旧键兜底——迁移期两代键并存读取）"""
        keys: List[str] = []
        if partition_key:
            keys.append(build_retry_key(partition_key, 'SCOPE_RETRY', sub_key or 'full'))
        keys.append(f'{dataset}|CN|{target_date}|{sub_key}')
        return keys

    def pending_scope_retry(self, dataset: str, target_date: str,
                            sub_key: str,
                            partition_key: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """查询未结子项缺口任务（PENDING/LEASED；席位/增强口径等待办存在性判断）"""
        keys = self._scope_retry_keys(dataset, target_date, sub_key, partition_key)
        rows = self.execute_query(
            "SELECT retry_id, retry_key, dataset, target_date, action, missing_scope, "
            "attempts, max_attempts FROM sync_collection_retry "
            "WHERE retry_key IN %s AND status IN ('PENDING', 'LEASED') "
            "ORDER BY updated_at DESC LIMIT 1",
            (tuple(keys),))
        return rows[0] if rows else None

    def scope_retry_missing_scope(self, dataset: str, target_date: str,
                                  sub_key: str,
                                  partition_key: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """取未结子项缺口的 missing_scope（补采只处理缺失范围的依据）"""
        task = self.pending_scope_retry(dataset, target_date, sub_key,
                                        partition_key=partition_key)
        if not task:
            return None
        return task.get('missing_scope') or None

    def complete_scope_retry(self, dataset: str, target_date: str, sub_key: str,
                             partition_key: Optional[str] = None) -> bool:
        """子项缺口结清（就地 DONE；幂等，仅对未结任务生效）。

        注意：此方法仅供"无租约上下文"的旁路核对兜底使用；补采执行器的正常
        结清必须走 finalize_source_run → complete_retry_tx（技术方案 v1.2 §4.1.2，
        私自销账入口已收口）。"""
        keys = self._scope_retry_keys(dataset, target_date, sub_key, partition_key)
        rows = self.execute_query(
            "UPDATE sync_collection_retry SET status = 'DONE', lease_token = NULL, "
            "lease_owner = NULL, lease_until = NULL, updated_at = NOW() "
            "WHERE retry_key IN %s AND status IN ('PENDING', 'LEASED') "
            "RETURNING retry_id",
            (tuple(keys),))
        return bool(rows)

    # ---------- 领取与完成（短事务；§5.1 租约与 token） ----------

    def claim_pending_retry(self, lease_owner: str, lease_seconds: int = 900,
                            limit: int = 1) -> List[Dict[str, Any]]:
        """领取到期且域冷却已过的补采任务（短事务原子领取 + 有时限租约）。

        - 只领 PENDING（或租约过期的 LEASED——过期租约可重领，§5.1）
        - retry_at <= NOW() 且 domain 冷却已过（无域冷却记录视为无冷却）
        - FOR UPDATE SKIP LOCKED：多领取器并发不重复领取
        - v1.2 §4.1.3：领取**不再盲目 attempts + 1**（仅设置租约）——错误计数
          统一在 complete_retry_tx 按 settlement_kind 四分法结算，有进度追赶
          与等待发布不再消耗错误重试额度
        """
        lease_until = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
        rows: List[Dict[str, Any]] = []
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute("""
                    SELECT r.retry_id, r.retry_key, r.dataset, r.source, r.target_date,
                           r.market, r.partition_key, r.action, r.reason, r.missing_scope,
                           r.domain, r.attempts, r.max_attempts, r.parent_job_id, r.last_error,
                           r.progress_rounds, r.max_progress_rounds, r.no_progress_attempts,
                           r.deadline_at
                    FROM sync_collection_retry r
                    LEFT JOIN sync_domain_cooldown d ON d.domain = r.domain
                    WHERE (r.status = 'PENDING'
                           OR (r.status = 'LEASED' AND r.lease_until < NOW()))
                      AND r.retry_at <= NOW()
                      AND r.attempts < r.max_attempts
                      AND (r.domain IS NULL OR d.blocked_until IS NULL
                           OR d.blocked_until <= NOW())
                    ORDER BY r.retry_at ASC
                    LIMIT %s
                    FOR UPDATE OF r SKIP LOCKED
                """, (limit,))
                candidates = cursor.fetchall()
                token = str(uuid.uuid4())
                for c in candidates:
                    cursor.execute("""
                        UPDATE sync_collection_retry
                        SET status = 'LEASED', lease_token = %s, lease_owner = %s,
                            lease_until = %s, updated_at = NOW()
                        WHERE retry_id = %s
                          AND (status = 'PENDING'
                               OR (status = 'LEASED' AND lease_until < NOW()))
                        RETURNING retry_id
                    """, (token, lease_owner, lease_until, c['retry_id']))
                    if cursor.fetchone():
                        row = dict(c)
                        row['lease_token'] = token
                        row['lease_until'] = lease_until
                        rows.append(row)
            conn.commit()
        return rows

    # ---------- 事务内租约校验与四分法结算（技术方案 v1.2 §4.1.2，闭合 F2） ----------

    def verify_retry_lease_tx(self, conn: Any, retry_id: str,
                              lease_token: str) -> Optional[Dict[str, Any]]:
        """事务内锁行校验租约（finalize_source_run 第一步；内部不 commit）。

        ``FOR UPDATE`` 锁行 + 双重校验（状态 LEASED、token 匹配、租约未过期）。
        返回 None 表示租约已失效（被另一 worker 重领或已完成）——调用方必须
        立即回滚并丢弃内存暂存结果，确保过期 worker 绝不覆盖有效结果。
        """
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute("""
                SELECT retry_id, retry_key, partition_key, attempts, max_attempts,
                       progress_rounds, max_progress_rounds, no_progress_attempts,
                       deadline_at
                FROM sync_collection_retry
                WHERE retry_id = %s AND status = 'LEASED'
                  AND lease_token = %s AND lease_until >= NOW()
                FOR UPDATE
            """, (retry_id, lease_token))
            row = cursor.fetchone()
            return dict(row) if row else None

    def complete_retry_tx(self, conn: Any, retry_id: str, lease_token: str,
                          settlement_kind: str,
                          error: Optional[str] = None,
                          delay_seconds: Optional[int] = None,
                          updated_scope: Optional[Dict[str, Any]] = None) -> str:
        """事务内按结算类别收尾待办（四分法重试预算，§4.1.3；内部不 commit）。

        前置：本事务内已先调用 :meth:`verify_retry_lease_tx` 锁行验租约成功。

        Args:
            settlement_kind: DONE / PROGRESS / WAIT_PUBLICATION / DEGRADED_PROBE /
                TRANSIENT_ERROR / NO_PROGRESS（兼容旧 'REQUEUED'=TRANSIENT_ERROR）
            delay_seconds: 重排延迟（WAIT_PUBLICATION 由调用方按
                ``not_due_until + 5min - NOW()`` 折算传入；PROGRESS 默认 300s；
                TRANSIENT_ERROR/NO_PROGRESS 默认 1800s）
            updated_scope: 需合并回 missing_scope 的更新范围（可空）

        Returns:
            'DONE' | 'PROGRESS_REQUEUED' | 'PROGRESS_CAPPED' | 'WAIT_PUBLICATION'
            | 'DEGRADED_PROBE' | 'REQUEUED' | 'FAILED_MAX' | 'STALE'
        """
        kind = ('TRANSIENT_ERROR' if settlement_kind == 'REQUEUED'
                else str(settlement_kind).upper())
        if kind not in _SETTLE_KINDS:
            raise ValueError(f'complete_retry_tx: 非法结算类别 {settlement_kind!r}')
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT attempts, max_attempts, progress_rounds, max_progress_rounds, "
                "no_progress_attempts, missing_scope "
                "FROM sync_collection_retry "
                "WHERE retry_id = %s AND status = 'LEASED' AND lease_token = %s "
                "FOR UPDATE",
                (retry_id, lease_token))
            row = cursor.fetchone()
            if not row:
                return 'STALE'
            (attempts, max_attempts, progress_rounds, max_progress_rounds,
             no_progress_attempts, existing_scope) = row
            merged_scope = _merge_missing_scope(existing_scope, updated_scope)

            if kind == SETTLE_DONE:
                cursor.execute("""
                    UPDATE sync_collection_retry
                    SET status = 'DONE', lease_token = NULL, lease_owner = NULL,
                        lease_until = NULL, last_error = NULL, updated_at = NOW()
                    WHERE retry_id = %s
                """, (retry_id,))
                return 'DONE'

            if kind == SETTLE_PROGRESS:
                # 有实质推进：不扣 attempts，进度轮次 +1、停滞清零
                new_rounds = int(progress_rounds or 0) + 1
                if new_rounds >= int(max_progress_rounds or 50):
                    cursor.execute("""
                        UPDATE sync_collection_retry
                        SET status = 'FAILED', lease_token = NULL, lease_owner = NULL,
                            lease_until = NULL, progress_rounds = %s,
                            no_progress_attempts = 0, last_error = %s, updated_at = NOW()
                        WHERE retry_id = %s
                    """, (new_rounds,
                          error or '进度轮次封顶（max_progress_rounds），保留缺口人工处理',
                          retry_id))
                    return 'PROGRESS_CAPPED'
                delay = delay_seconds if delay_seconds is not None else 300
                cursor.execute("""
                    UPDATE sync_collection_retry
                    SET status = 'PENDING', lease_token = NULL, lease_owner = NULL,
                        lease_until = NULL, progress_rounds = %s,
                        no_progress_attempts = 0, missing_scope = %s,
                        retry_at = NOW() + (%s || ' seconds')::interval,
                        last_error = %s, updated_at = NOW()
                    WHERE retry_id = %s
                """, (new_rounds,
                      _j(merged_scope) if merged_scope is not None else None,
                      str(delay), error, retry_id))
                return 'PROGRESS_REQUEUED'

            if kind in (SETTLE_WAIT_PUBLICATION, SETTLE_DEGRADED_PROBE):
                # 等待发布 / 降级探活：不扣 attempts，按调用方折算的延迟重排
                delay = delay_seconds if delay_seconds is not None else 3600
                cursor.execute("""
                    UPDATE sync_collection_retry
                    SET status = 'PENDING', lease_token = NULL, lease_owner = NULL,
                        lease_until = NULL, missing_scope = %s,
                        retry_at = NOW() + (%s || ' seconds')::interval,
                        last_error = %s, updated_at = NOW()
                    WHERE retry_id = %s
                """, (_j(merged_scope) if merged_scope is not None else None,
                      str(delay), error, retry_id))
                return kind

            # TRANSIENT_ERROR / NO_PROGRESS：扣错误额度；NO_PROGRESS 记停滞
            attempts = int(attempts or 0) + 1
            no_progress = (int(no_progress_attempts or 0) + 1
                           if kind == SETTLE_NO_PROGRESS else no_progress_attempts)
            if attempts >= int(max_attempts or 3):
                cursor.execute("""
                    UPDATE sync_collection_retry
                    SET status = 'FAILED', lease_token = NULL, lease_owner = NULL,
                        lease_until = NULL, attempts = %s, no_progress_attempts = %s,
                        missing_scope = %s, last_error = %s, updated_at = NOW()
                    WHERE retry_id = %s
                """, (attempts, no_progress,
                      _j(merged_scope) if merged_scope is not None else None,
                      error, retry_id))
                return 'FAILED_MAX'
            delay = delay_seconds if delay_seconds is not None else 1800
            cursor.execute("""
                UPDATE sync_collection_retry
                SET status = 'PENDING', lease_token = NULL, lease_owner = NULL,
                    lease_until = NULL, attempts = %s, no_progress_attempts = %s,
                    missing_scope = %s,
                    retry_at = NOW() + (%s || ' seconds')::interval,
                    last_error = %s, updated_at = NOW()
                WHERE retry_id = %s
            """, (attempts, no_progress,
                  _j(merged_scope) if merged_scope is not None else None,
                  str(delay), error, retry_id))
            return 'REQUEUED'

    def complete_retry(self, retry_id: str, lease_token: str, success: bool,
                       error: Optional[str] = None,
                       requeue_delay_seconds: Optional[int] = None) -> str:
        """确认完成（旧接口薄包装：独立短事务；非 finalize 流程兼容用）。

        补采执行器的正常收尾必须走 finalize_source_run → verify_retry_lease_tx +
        complete_retry_tx（同一事务，闭合 F2），不得再用本方法销账。

        Returns:
            'DONE' | 'REQUEUED' | 'FAILED_MAX' | 'STALE'（token 失效或已非 LEASED）
        """
        outcome = 'STALE'
        with self.get_connection() as conn:
            try:
                if self.verify_retry_lease_tx(conn, retry_id, lease_token) is None:
                    conn.rollback()
                    return 'STALE'
                outcome = self.complete_retry_tx(
                    conn, retry_id, lease_token,
                    SETTLE_DONE if success else SETTLE_TRANSIENT_ERROR,
                    error=error, delay_seconds=requeue_delay_seconds)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return outcome

    def pending_retry_stats(self) -> Dict[str, Any]:
        """待办三组数量（§5.2：尚未到期、到期未齐、超过截止）"""
        rows = self.execute_query("""
            SELECT
                COUNT(*) FILTER (WHERE status IN ('PENDING','LEASED')
                                 AND retry_at > NOW()) AS not_due,
                COUNT(*) FILTER (WHERE status = 'PENDING' AND retry_at <= NOW()) AS due_waiting,
                COUNT(*) FILTER (WHERE status = 'LEASED') AS leased,
                COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_max,
                COUNT(*) FILTER (WHERE status = 'DONE') AS done
            FROM sync_collection_retry
        """)
        r = rows[0] if rows else {}
        return {k: int(r.get(k) or 0) for k in
                ('not_due', 'due_waiting', 'leased', 'failed_max', 'done')}

    def domain_cooldowns(self) -> List[Dict[str, Any]]:
        """当前域冷却状态（报告用）"""
        return self.execute_query(
            "SELECT domain, blocked_until, reason FROM sync_domain_cooldown "
            "WHERE blocked_until > NOW() ORDER BY domain")
