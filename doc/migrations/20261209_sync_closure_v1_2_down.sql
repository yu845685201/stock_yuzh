-- 20261209_sync_closure_v1_2_down.sql
-- 任务 RA-1209-0710 回滚脚本（技术方案 v1.2 §5 受控回滚规程 F13）
--
-- ⚠ 回滚兼容性红线（§5）：
-- 1. 若新 retry_key（9 段统一键）或 sync_news_gap 已写入线上数据，不能简单切回
--    只认旧键/旧短游标的旧版本二进制！紧急全量代码回退须先暂停
--    sync-review-pending 自动领取，将 PENDING 任务的 retry_key 按逆映射还原，
--    严禁在未对齐 writer 前直接混跑旧代码。
-- 2. 局部功能回滚优先：配置开关关闭资金流池复用（reuse_executor: false）或
--    暂停单个异常源的 pending 领取，保持新控制表/新键兼容读写层在线。
-- 3. 本脚本只回滚**结构与数据列**，宏观修订历史表保留（审计资产不删）。

SET lock_timeout = '3s';
SET statement_timeout = '30s';

-- ---------- M1：四分法增量列（有在途 PROGRESS 任务时禁止回滚） ----------
-- 执行前检查：SELECT count(*) FROM sync_collection_retry
--            WHERE progress_rounds > 0 AND status IN ('PENDING','LEASED');
-- 存量在途任务须先排空或人工处理，否则回滚会丢失追赶进度。
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
ALTER TABLE sync_collection_retry DROP COLUMN IF EXISTS deadline_at;
ALTER TABLE sync_collection_retry DROP COLUMN IF EXISTS no_progress_attempts;
ALTER TABLE sync_collection_retry DROP COLUMN IF EXISTS max_progress_rounds;
ALTER TABLE sync_collection_retry DROP COLUMN IF EXISTS progress_rounds;
COMMIT;

-- ---------- M2：断档表（先确认无 OPEN/RECOVERING 区间） ----------
-- 执行前检查：SELECT status, count(*) FROM sync_news_gap GROUP BY status;
-- 存在 OPEN/RECOVERING 区间时回滚将丢失断档台账——建议先导出存档再执行。
-- BEGIN;
-- SET LOCAL lock_timeout = '3s';
-- DROP TABLE IF EXISTS sync_news_gap;
-- COMMIT;

-- ---------- M5：宏观增量列（revision 历史表保留） ----------
-- stat_period 等列回滚会抹掉分源迁移成果；确认放弃迁移成果后再执行。
-- BEGIN;
-- SET LOCAL lock_timeout = '3s';
-- ALTER TABLE macro_indicator_daily
--     DROP COLUMN IF EXISTS availability_basis,
--     DROP COLUMN IF EXISTS last_revised_at,
--     DROP COLUMN IF EXISTS first_observed_at,
--     DROP COLUMN IF EXISTS published_at,
--     DROP COLUMN IF EXISTS stat_period;
-- COMMIT;
-- DROP TABLE IF EXISTS macro_indicator_revision;  -- 审计资产：默认保留，人工确认后删
