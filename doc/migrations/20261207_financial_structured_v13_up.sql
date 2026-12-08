-- =====================================================================
-- 财报结构化数据优化 V1.3 迁移脚本（UP）
-- 日期：2026-12-07｜PG12+ 兼容（无 PG15 NULLS NOT DISTINCT 依赖）
-- 范围：
--   1. 五张核心不可变 Append-Only 业务表（含 adjudication_seq 演进与原件强绑定）
--   2. 既有 dataset_revision / stock_valuation_daily / base_financial_report 幂等扩展列
-- =====================================================================

BEGIN;

-- 1. 证券代码历史映射与重大重组截断表
CREATE TABLE IF NOT EXISTS financial_security_alias (
    alias_id               BIGSERIAL PRIMARY KEY,
    canonical_code         VARCHAR(16) NOT NULL,
    alias_code             VARCHAR(16) NOT NULL,
    valid_from             DATE NOT NULL DEFAULT DATE '1990-01-01',
    valid_to               DATE,
    relation_type          VARCHAR(32) NOT NULL,          -- SELF | CODE_MIGRATION | MERGER_SWAP
    restructure_break_date DATE,                          -- 借壳/重大资产置换跨期截断基准日
    evidence_note          TEXT,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (valid_to IS NULL OR valid_from < valid_to),
    UNIQUE (alias_code, valid_from)
);
CREATE INDEX IF NOT EXISTS idx_fin_alias_canonical
    ON financial_security_alias (canonical_code);

-- 2. 披露版本与原件证据表
CREATE TABLE IF NOT EXISTS financial_disclosure_release (
    release_id                    VARCHAR(36) PRIMARY KEY,
    canonical_code                VARCHAR(16) NOT NULL,
    raw_ts_code                   VARCHAR(16) NOT NULL,
    report_period                 CHAR(8) NOT NULL,
    doc_role                      VARCHAR(24) NOT NULL,   -- FULL_REPORT | SUMMARY | EXPRESS | FORECAST | CORRECTION_NOTICE | NON_REPORT
    revision_seq                  SMALLINT NOT NULL DEFAULT 0,
    supersedes_release_id         VARCHAR(36) REFERENCES financial_disclosure_release(release_id),
    has_retrospective_restatement BOOLEAN,                -- TRUE=有追溯重述, FALSE=已核实无, NULL=未核实
    source                        VARCHAR(32) NOT NULL,
    announcement_id               VARCHAR(64),
    title                         TEXT NOT NULL,
    published_at                  TIMESTAMPTZ NOT NULL,
    published_precision           VARCHAR(16) NOT NULL,   -- timestamp | date
    available_from                TIMESTAMPTZ NOT NULL,   -- timestamp取published_at; date固定次日00:00:00+08
    first_observed_at             TIMESTAMPTZ NOT NULL,
    availability_basis            VARCHAR(32) NOT NULL,   -- SYSTEM_OBSERVED | PUBLIC_RECONSTRUCTION | LEGACY_UNKNOWN
    artifact_sha256               CHAR(64),
    artifact_rel_path             TEXT,
    file_bytes                    BIGINT,
    created_at                    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (published_precision IN ('timestamp', 'date')),
    CHECK (availability_basis IN ('SYSTEM_OBSERVED', 'PUBLIC_RECONSTRUCTION', 'LEGACY_UNKNOWN'))
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_release_identity
    ON financial_disclosure_release (
        source, COALESCE(announcement_id, ''), canonical_code,
        report_period, doc_role, COALESCE(artifact_sha256, '')
    );
CREATE INDEX IF NOT EXISTS idx_fin_release_asof
    ON financial_disclosure_release (canonical_code, report_period, doc_role, available_from, first_observed_at);

-- 3. 三表结构化不可变版本主表（严格 Append-Only，adjudication_seq 单调演进）
CREATE TABLE IF NOT EXISTS financial_statement_version (
    stmt_version_id                 VARCHAR(36) PRIMARY KEY,
    canonical_code                  VARCHAR(16) NOT NULL,
    report_period                   CHAR(8) NOT NULL,
    fact_period                     CHAR(8) NOT NULL,
    is_comparative                  BOOLEAN NOT NULL DEFAULT FALSE,
    scope                           VARCHAR(16) NOT NULL DEFAULT 'consolidated',
    industry_template               VARCHAR(16) NOT NULL DEFAULT 'general',
    currency                        VARCHAR(8)  NOT NULL DEFAULT 'CNY',
    source                          VARCHAR(32) NOT NULL,
    source_version                  VARCHAR(64) NOT NULL,
    taxonomy_version                VARCHAR(32) NOT NULL,
    parser_version                  VARCHAR(32) NOT NULL,
    adjudication_seq                SMALLINT NOT NULL DEFAULT 0,
    supersedes_version_id           VARCHAR(36) REFERENCES financial_statement_version(stmt_version_id),
    release_id                      VARCHAR(36) REFERENCES financial_disclosure_release(release_id),
    version_basis                   VARCHAR(24) NOT NULL, -- DISCLOSURE_LINKED | SOURCE_OBSERVED | LEGACY_IMPORT
    precision_class                 VARCHAR(24) NOT NULL, -- cent_exact | rounded_1e4 | float32_7sig | legacy_low
    is_full_statement               BOOLEAN NOT NULL DEFAULT FALSE,

    artifact_sha256                 CHAR(64),
    artifact_rel_path               TEXT,

    first_observed_at               TIMESTAMPTZ NOT NULL,
    parsed_at                       TIMESTAMPTZ NOT NULL,
    accepted_at                     TIMESTAMPTZ,
    quality_status                  VARCHAR(20) NOT NULL DEFAULT 'VALID',

    -- 41 个高频核心宽列（精确十进制 NUMERIC，严禁 float 中转）
    total_operating_revenue         NUMERIC(24,4),
    operating_revenue               NUMERIC(24,4),
    operating_cost                  NUMERIC(24,4),
    tax_surcharges                  NUMERIC(24,4),
    selling_expense                 NUMERIC(24,4),
    admin_expense                   NUMERIC(24,4),
    rd_expense                      NUMERIC(24,4),
    finance_expense                 NUMERIC(24,4),
    interest_expense                NUMERIC(24,4),
    credit_impairment_loss          NUMERIC(24,4),
    asset_impairment_loss           NUMERIC(24,4),
    operating_profit                NUMERIC(24,4),
    net_profit_total                NUMERIC(24,4),
    net_profit_parent               NUMERIC(24,4),
    net_profit_parent_deducted      NUMERIC(24,4),
    eps_basic                       NUMERIC(18,6),
    cash_funds                      NUMERIC(24,4),
    notes_and_accounts_receivable   NUMERIC(24,4),
    inventory                       NUMERIC(24,4),
    contract_assets                 NUMERIC(24,4),
    fixed_assets                    NUMERIC(24,4),
    goodwill                        NUMERIC(24,4),
    total_assets                    NUMERIC(24,4),
    short_term_borrowings           NUMERIC(24,4),
    current_portion_noncurrent_debt NUMERIC(24,4),
    long_term_borrowings            NUMERIC(24,4),
    bonds_payable                   NUMERIC(24,4),
    lease_liabilities               NUMERIC(24,4),
    contract_liabilities            NUMERIC(24,4),
    advances_from_customers         NUMERIC(24,4),
    total_liabilities               NUMERIC(24,4),
    other_equity_instruments        NUMERIC(24,4),
    equity_parent                   NUMERIC(24,4),
    equity_total                    NUMERIC(24,4),
    cash_received_sales             NUMERIC(24,4),
    cfo_net                         NUMERIC(24,4),
    cash_capex                      NUMERIC(24,4),
    cfi_net                         NUMERIC(24,4),
    cff_net                         NUMERIC(24,4),
    roe_weighted_disclosed          NUMERIC(16,6),
    gross_margin_disclosed          NUMERIC(16,6),

    items                           JSONB NOT NULL DEFAULT '{}'::jsonb,
    item_statuses                   JSONB NOT NULL DEFAULT '{}'::jsonb,
    unmapped_extras                 JSONB NOT NULL DEFAULT '[]'::jsonb,
    provenance                      JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_hash                    CHAR(64) NOT NULL,

    CHECK (scope IN ('consolidated', 'parent')),
    CHECK (version_basis IN ('DISCLOSURE_LINKED', 'SOURCE_OBSERVED', 'LEGACY_IMPORT')),
    CHECK (quality_status IN ('VALID', 'PARTIAL', 'CONFLICT', 'REJECTED')),
    CHECK (
        version_basis = 'LEGACY_IMPORT'
        OR (artifact_sha256 IS NOT NULL AND artifact_rel_path IS NOT NULL)
    ),
    CHECK (version_basis <> 'DISCLOSURE_LINKED' OR release_id IS NOT NULL),
    UNIQUE (
        canonical_code, report_period, fact_period, scope,
        source, source_version, taxonomy_version, parser_version, adjudication_seq
    )
);
CREATE INDEX IF NOT EXISTS idx_fin_stmt_asof
    ON financial_statement_version (canonical_code, fact_period, scope, quality_status, report_period DESC, adjudication_seq DESC);
CREATE INDEX IF NOT EXISTS idx_fin_stmt_release
    ON financial_statement_version (release_id) WHERE release_id IS NOT NULL;

-- 4. 结构化关键附注不可变版本表
CREATE TABLE IF NOT EXISTS financial_note_record (
    note_id                VARCHAR(36) PRIMARY KEY,
    canonical_code         VARCHAR(16) NOT NULL,
    report_period          CHAR(8) NOT NULL,
    fact_period            CHAR(8) NOT NULL,
    scope                  VARCHAR(16) NOT NULL DEFAULT 'consolidated',
    topic                  VARCHAR(32) NOT NULL,
    axis                   VARCHAR(24) NOT NULL DEFAULT 'default',
    item_key               VARCHAR(128) NOT NULL,
    source                 VARCHAR(32) NOT NULL,
    source_version         VARCHAR(64) NOT NULL,
    taxonomy_version       VARCHAR(32) NOT NULL,
    parser_version         VARCHAR(32) NOT NULL,
    adjudication_seq       SMALLINT NOT NULL DEFAULT 0,
    supersedes_note_id     VARCHAR(36) REFERENCES financial_note_record(note_id),
    release_id             VARCHAR(36) REFERENCES financial_disclosure_release(release_id),
    version_basis          VARCHAR(24) NOT NULL,
    artifact_sha256        CHAR(64) NOT NULL,
    artifact_rel_path      TEXT NOT NULL,
    first_observed_at      TIMESTAMPTZ NOT NULL,
    parsed_at              TIMESTAMPTZ NOT NULL,
    accepted_at            TIMESTAMPTZ,
    quality_status         VARCHAR(20) NOT NULL DEFAULT 'VALID',
    validation_profile     VARCHAR(32) NOT NULL,
    anchor_check_status    VARCHAR(32) NOT NULL,
    payload                JSONB NOT NULL,
    evidence_ref           JSONB NOT NULL,
    CHECK (scope IN ('consolidated', 'parent')),
    CHECK (version_basis IN ('DISCLOSURE_LINKED', 'SOURCE_OBSERVED')),
    CHECK (version_basis <> 'DISCLOSURE_LINKED' OR release_id IS NOT NULL),
    UNIQUE (
        canonical_code, report_period, fact_period, scope, topic, axis, item_key,
        source, source_version, taxonomy_version, parser_version, adjudication_seq
    )
);
CREATE INDEX IF NOT EXISTS idx_fin_note_lookup
    ON financial_note_record (canonical_code, fact_period, scope, topic, axis, adjudication_seq DESC);

-- 5. 财报质量异常、跨源冲突与人工复核台账
CREATE TABLE IF NOT EXISTS financial_quality_issue (
    issue_id               VARCHAR(36) PRIMARY KEY,
    canonical_code         VARCHAR(16) NOT NULL,
    report_period          CHAR(8) NOT NULL,
    scope                  VARCHAR(16) NOT NULL DEFAULT 'consolidated',
    rule_code              VARCHAR(64) NOT NULL,
    severity               VARCHAR(16) NOT NULL,
    stmt_version_id        VARCHAR(36),
    note_id                VARCHAR(36),
    release_id             VARCHAR(36),
    detail                 JSONB NOT NULL,
    status                 VARCHAR(20) NOT NULL DEFAULT 'OPEN',
    resolution_note        TEXT,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at            TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_fin_issue_open
    ON financial_quality_issue (status, severity, rule_code);

-- 6. 既有表配套扩展列（幂等）
ALTER TABLE dataset_revision
    ADD COLUMN IF NOT EXISTS published_member_ids JSONB,
    ADD COLUMN IF NOT EXISTS publish_started_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS effective_published_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_dataset_rev_effective_pub
    ON dataset_revision (dataset, partition_key, effective_published_at DESC)
    WHERE effective_published_at IS NOT NULL;

ALTER TABLE stock_valuation_daily
    ADD COLUMN IF NOT EXISTS financial_input_hash CHAR(64),
    ADD COLUMN IF NOT EXISTS pe_ttm_status VARCHAR(32),
    ADD COLUMN IF NOT EXISTS pb_status VARCHAR(32),
    ADD COLUMN IF NOT EXISTS visibility_mode VARCHAR(32),
    ADD COLUMN IF NOT EXISTS ttm_drift_meta JSONB;

ALTER TABLE base_financial_report
    ADD COLUMN IF NOT EXISTS value_source VARCHAR(32) DEFAULT 'ths_legacy',
    ADD COLUMN IF NOT EXISTS historical_asof_safe BOOLEAN NOT NULL DEFAULT FALSE;

COMMIT;
