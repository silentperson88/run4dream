-- Phase 1 Universe Tiering, Cap Category, Liquidity & Index Deduplication

ALTER TABLE stock_master
  ADD COLUMN IF NOT EXISTS universe_tier VARCHAR(32) NOT NULL DEFAULT 'CORE_EQUITY',
  ADD COLUMN IF NOT EXISTS bse_group VARCHAR(16),
  ADD COLUMN IF NOT EXISTS exchange_status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE',
  ADD COLUMN IF NOT EXISTS is_etf BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS market_cap_category VARCHAR(24) NOT NULL DEFAULT 'UNKNOWN',
  ADD COLUMN IF NOT EXISTS market_cap_cr NUMERIC(18, 2),
  ADD COLUMN IF NOT EXISTS avg_daily_turnover_20d NUMERIC(18, 2),
  ADD COLUMN IF NOT EXISTS traded_days_20d INTEGER,
  ADD COLUMN IF NOT EXISTS is_algo_tradable BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_stock_master_universe_tier_active
  ON stock_master (universe_tier, is_active);
CREATE INDEX IF NOT EXISTS idx_stock_master_cap_category
  ON stock_master (market_cap_category);
CREATE INDEX IF NOT EXISTS idx_stock_master_algo_tradable
  ON stock_master (is_algo_tradable, is_active);

-- Clean duplicate benchmark rows in index_master caused by case-sensitive symbol seed vs ScripMaster
DELETE FROM index_master a
USING index_master b
WHERE a.exchange = b.exchange
  AND regexp_replace(upper(a.symbol), '[^A-Z0-9]+', '', 'g')
    = regexp_replace(upper(b.symbol), '[^A-Z0-9]+', '', 'g')
  AND a.id < b.id
  AND b.token IS NOT NULL;

DELETE FROM index_master
WHERE exchange = 'NSE'
  AND symbol = 'Nifty Smallcap 250'
  AND token IS NULL
  AND EXISTS (
    SELECT 1 FROM index_master WHERE exchange = 'NSE' AND token = '99926062'
  );

UPDATE index_master
SET category = 'BROAD_MARKET'
WHERE exchange = 'NSE'
  AND token IN ('99926060', '99926062');
