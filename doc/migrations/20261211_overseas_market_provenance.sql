-- 保留快照和历史收盘的来源与价格口径；旧记录保持未知，避免倒推。
BEGIN;
ALTER TABLE overseas_market_daily ADD COLUMN IF NOT EXISTS observed_at TIMESTAMPTZ;
ALTER TABLE overseas_market_daily ADD COLUMN IF NOT EXISTS source VARCHAR(40);
ALTER TABLE overseas_market_daily ADD COLUMN IF NOT EXISTS price_kind VARCHAR(24);
COMMIT;
