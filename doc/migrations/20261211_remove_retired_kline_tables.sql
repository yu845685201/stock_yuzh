-- 删除已停用的分钟线、立体 K 线、周期 K 线及指定历史备份表。
-- 不使用 CASCADE：若存在其他对象依赖，整次事务回滚以避免连带删除。
BEGIN;
DROP TABLE IF EXISTS public.anal_kline_rise_25pre RESTRICT;
DROP TABLE IF EXISTS public.backup_progress RESTRICT;
DROP TABLE IF EXISTS public.bak_financial_report_version_20261207 RESTRICT;
DROP TABLE IF EXISTS public.his_kline_1min RESTRICT;
DROP TABLE IF EXISTS public.his_kline_15min RESTRICT;
DROP TABLE IF EXISTS public.his_kline_30min RESTRICT;
DROP TABLE IF EXISTS public.his_kline_60min RESTRICT;
DROP TABLE IF EXISTS public.his_kline_week RESTRICT;
DROP TABLE IF EXISTS public.his_kline_month RESTRICT;
COMMIT;
