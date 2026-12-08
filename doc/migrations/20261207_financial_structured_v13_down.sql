-- =====================================================================
-- 财报结构化数据优化 V1.3 安全回退说明（DOWN）
-- V1.3 红线：回退只切回 config/config.yaml 中 financial_dataset.mode: legacy
-- 读路由与指针，绝不在有真实采集数据时自动 DROP 新事实表或销毁不可变原件！
-- 若确认处于空测试库需彻底清理 DDL，可由运维人员人工取消注释后执行。
-- =====================================================================

-- 仅清理发布辅助索引（保留所有已采集业务事实与历史快照）：
DROP INDEX IF EXISTS idx_dataset_rev_effective_pub;

-- [人工确认测试库完全无保留价值时才可手动执行]
-- DROP TABLE IF EXISTS financial_quality_issue;
-- DROP TABLE IF EXISTS financial_note_record;
-- DROP TABLE IF EXISTS financial_statement_version;
-- DROP TABLE IF EXISTS financial_disclosure_release;
-- DROP TABLE IF EXISTS financial_security_alias;
