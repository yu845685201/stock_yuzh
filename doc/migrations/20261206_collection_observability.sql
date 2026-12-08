-- ============================================================================
-- Migration: 20261206_collection_observability.sql
-- Purpose:   T-08 / T-09 / T-14 数据采集可观测性、外围报价观测时间与复盘预测就绪度字段
-- Safety:    全部幂等 ADD COLUMN IF NOT EXISTS / CREATE INDEX IF NOT EXISTS，可重复执行
-- ============================================================================

-- 1) sync_job: 会话级串联与代码/配置基线追溯（T-09）
ALTER TABLE sync_job ADD COLUMN IF NOT EXISTS root_run_id VARCHAR(64);
ALTER TABLE sync_job ADD COLUMN IF NOT EXISTS git_commit VARCHAR(40);
ALTER TABLE sync_job ADD COLUMN IF NOT EXISTS git_dirty BOOLEAN;
ALTER TABLE sync_job ADD COLUMN IF NOT EXISTS git_diff_stat TEXT;
CREATE INDEX IF NOT EXISTS idx_sync_job_root_run_id ON sync_job (root_run_id);

-- 2) sync_partition: 统一四元组度量与新增/更新/排队耗时（T-09）
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS target_objects INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS exempt_objects INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS ok_objects INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS failed_objects INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS inserted_rows INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS updated_rows INTEGER;
ALTER TABLE sync_partition ADD COLUMN IF NOT EXISTS queue_wait_ms INTEGER;

-- 3) overseas_market_daily: 观测时间戳（区分抓取时间与市场真实报价日，T-08）
ALTER TABLE overseas_market_daily ADD COLUMN IF NOT EXISTS observed_at TIMESTAMPTZ;

-- 4) review_prediction_daily: 就绪等级与输入数据指纹（支持 PROVISIONAL→FINAL 升级，T-14）
ALTER TABLE review_prediction_daily ADD COLUMN IF NOT EXISTS readiness_level VARCHAR(24) DEFAULT 'READY';
ALTER TABLE review_prediction_daily ADD COLUMN IF NOT EXISTS data_fingerprint VARCHAR(32);
