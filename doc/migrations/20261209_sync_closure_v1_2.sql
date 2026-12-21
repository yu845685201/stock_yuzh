-- 20261209_sync_closure_v1_2.sql
-- 任务 RA-1209-0710｜2026-12-08 盘后数据采集优化（技术方案 v1.2）受控迁移
-- 覆盖：M1（sync_collection_retry 四分法增量列）、M2（sync_news_gap 建表）、
--       M5（macro_indicator_daily 增量列 + macro_indicator_revision 修订表 + 存量分源迁移）
-- 执行窗口：必须无活跃采集与巡检作业的维护窗口（F13）。
-- 每个短事务带锁等待/语句超时保护；超时安全放弃重试，绝不阻塞业务连接池。
-- 幂等性：DDL 全部 IF NOT EXISTS / 幂等写法，可重复执行。

-- ============================================================
-- 第 0 部分：会话级锁保护（F13 §5）
-- ============================================================
SET lock_timeout = '3s';
SET statement_timeout = '30s';

-- ============================================================
-- 第 1 部分：M1 —— sync_collection_retry 四分法重试预算增量列
-- （技术方案 v1.2 §4.1.3；领取不再盲目 attempts+1，计数在 complete_retry_tx 结算）
-- ============================================================
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';

ALTER TABLE sync_collection_retry
    ADD COLUMN IF NOT EXISTS progress_rounds      INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS max_progress_rounds  INTEGER NOT NULL DEFAULT 50,
    ADD COLUMN IF NOT EXISTS no_progress_attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS deadline_at          TIMESTAMPTZ;

COMMIT;

-- ============================================================
-- 第 2 部分：M2 —— sync_news_gap 断档独立留存表
-- （技术方案 v1.2 §4.2.1；废除 VARCHAR(200) 游标存储断档的裁剪缺陷）
-- ============================================================
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';

CREATE TABLE IF NOT EXISTS sync_news_gap (
    gap_id                    BIGSERIAL PRIMARY KEY,
    source_name               VARCHAR(50)  NOT NULL,
    from_exclusive            BIGINT       NOT NULL,
    to_exclusive              BIGINT       NOT NULL,
    current_upper_exclusive   BIGINT       NOT NULL,
    last_page_hint            INTEGER      NOT NULL DEFAULT 1,
    status                    VARCHAR(20)  NOT NULL DEFAULT 'OPEN',
    -- OPEN / RECOVERING / VERIFIED / UNRECOVERABLE
    recovered_rows            INTEGER      NOT NULL DEFAULT 0,
    no_progress_rounds        INTEGER      NOT NULL DEFAULT 0,
    retention_floor_seen      BIGINT,
    retention_confirm_count   INTEGER      NOT NULL DEFAULT 0,
    detected_job_id           VARCHAR(64),
    last_error                VARCHAR(500),
    detected_at               TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (source_name, from_exclusive, to_exclusive)
);

CREATE INDEX IF NOT EXISTS idx_sync_news_gap_status
    ON sync_news_gap (source_name, status, from_exclusive);

COMMIT;

-- ============================================================
-- 第 3 部分：M5 —— 宏观表增量列 + 轻量数值修订表（§4.5.2）
-- 保留既有 period VARCHAR(20)（频度 '日'/'月'）不改动
-- ============================================================
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';

ALTER TABLE macro_indicator_daily
    ADD COLUMN IF NOT EXISTS stat_period        VARCHAR(8),
    ADD COLUMN IF NOT EXISTS published_at       TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS first_observed_at  TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_revised_at    TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS availability_basis VARCHAR(32);

CREATE TABLE IF NOT EXISTS macro_indicator_revision (
    revision_id        BIGSERIAL PRIMARY KEY,
    indicator_code     VARCHAR(30)  NOT NULL,
    trade_date         VARCHAR(8)   NOT NULL,
    stat_period        VARCHAR(8),
    old_value          NUMERIC(24, 6),
    new_value          NUMERIC(24, 6),
    old_observed_at    TIMESTAMPTZ,
    revised_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    source             VARCHAR(30)
);

CREATE INDEX IF NOT EXISTS idx_macro_revision_lookup
    ON macro_indicator_revision (indicator_code, trade_date, revised_at);

COMMIT;

-- ============================================================
-- 第 4 部分：M5 —— 存量数据分源安全迁移（§4.5.3）
-- 严格按 (indicator_code, source, trade_date) 分支识别统计期，
-- 消除 LEFT(trade_date,6) 一刀切冲突（月中发布日截前 6 位会错标统计月）。
-- 幂等：仅回填 NULL 的 stat_period / availability_basis。
-- ============================================================
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';

-- 分支 1：日频 8 档 SHIBOR_* —— stat_period = trade_date 本身
UPDATE macro_indicator_daily
SET stat_period = trade_date,
    availability_basis = 'LEGACY_UNKNOWN'
WHERE indicator_code LIKE 'SHIBOR_%'
  AND stat_period IS NULL;

-- 分支 2：LPR —— 东财 TRADE_DATE 即报价发布日，统计期 = 月（YYYYMM）
UPDATE macro_indicator_daily
SET stat_period = LEFT(trade_date, 6),
    published_at = (to_date(trade_date, 'YYYYMMDD')
                    + time '23:59:59') AT TIME ZONE 'Asia/Shanghai',
    availability_basis = 'LEGACY_UNKNOWN'
WHERE indicator_code IN ('LPR_1Y', 'LPR_5Y')
  AND stat_period IS NULL;

-- 分支 3：东财统计月首日编码（RIGHT(trade_date,2)='01'）——统计期 = LEFT 6 位
UPDATE macro_indicator_daily
SET stat_period = LEFT(trade_date, 6),
    availability_basis = 'LEGACY_UNKNOWN'
WHERE indicator_code IN ('PMI_MFG', 'PMI_NONMFG', 'M1_YOY', 'SOCIAL_FINANCING', 'CPI_YOY')
  AND RIGHT(trade_date, 2) = '01'
  AND stat_period IS NULL;

-- 分支 4：统计局（nbs_hgyd）月末编码 —— 统计期 = LEFT 6 位
UPDATE macro_indicator_daily
SET stat_period = LEFT(trade_date, 6),
    availability_basis = 'LEGACY_UNKNOWN'
WHERE source = 'nbs_hgyd'
  AND stat_period IS NULL;

-- 分支 5：其余混合行（如 M2_YOY/PPI_YOY 且 source='eastmoney/jin10' 的月中发布日
-- 20250813——发布的是 2025-07 统计期，截前 6 位会错标 8 月！）
-- 禁止套用 LEFT(trade_date,6)：stat_period 置 NULL、availability_basis='LEGACY_UNKNOWN'，
-- 待新代码首次拉取时结合源原始字段精确回填或留空待核。
UPDATE macro_indicator_daily
SET availability_basis = 'LEGACY_UNKNOWN'
WHERE stat_period IS NULL
  AND availability_basis IS NULL;

COMMIT;

-- ============================================================
-- 执行校验（人工确认项，只读）
-- ============================================================
-- 1) 四分法列就位：
--    SELECT count(*) FROM information_schema.columns
--    WHERE table_name='sync_collection_retry'
--      AND column_name IN ('progress_rounds','max_progress_rounds',
--                          'no_progress_attempts','deadline_at');   -- 期望 4
-- 2) 断档表就位：
--    SELECT to_regclass('sync_news_gap');                            -- 期望非空
-- 3) 宏观增量列就位：
--    SELECT count(*) FROM information_schema.columns
--    WHERE table_name='macro_indicator_daily'
--      AND column_name IN ('stat_period','published_at','first_observed_at',
--                          'last_revised_at','availability_basis');  -- 期望 5
-- 4) 分支 5 混合行未被误截（M2_YOY 月中发布日 stat_period 必须仍为 NULL）：
--    SELECT trade_date, source, stat_period, availability_basis
--    FROM macro_indicator_daily
--    WHERE indicator_code IN ('M2_YOY','PPI_YOY')
--      AND source = 'eastmoney/jin10'
--      AND RIGHT(trade_date, 2) <> '01'
--    ORDER BY trade_date DESC LIMIT 5;
