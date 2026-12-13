-- Phase 1 Schema Upgrade:
-- 1. Fix rawstocks classification, symbol width, and (exch_seg, token) uniqueness.
-- 2. Enrich stock_master with ISIN, BSE scrip code, sector, industry, and listing lifecycle.
-- 3. Resolve active_stock.is_active drift and add volume / prev_close / net_change.
-- 4. Drop unused legacy backup table eod_monthly_legacy.

ALTER TABLE rawstocks
  ALTER COLUMN symbol TYPE VARCHAR(128);

ALTER TABLE rawstocks
  ADD COLUMN IF NOT EXISTS asset_class VARCHAR(32) NOT NULL DEFAULT 'OTHER',
  ADD COLUMN IF NOT EXISTS series VARCHAR(16) NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS expiry VARCHAR(32) NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS strike NUMERIC(18, 4),
  ADD COLUMN IF NOT EXISTS freeze_qty NUMERIC(18, 2),
  ADD COLUMN IF NOT EXISTS is_cas_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS is_tradable_candidate BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS last_synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE rawstocks
  DROP CONSTRAINT IF EXISTS rawstocks_token_key;

CREATE INDEX IF NOT EXISTS idx_rawstocks_token ON rawstocks (token);
CREATE UNIQUE INDEX IF NOT EXISTS uq_rawstocks_exch_token
  ON rawstocks (exch_seg, token)
  WHERE token IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_rawstocks_exch_asset_class
  ON rawstocks (exch_seg, asset_class);
CREATE INDEX IF NOT EXISTS idx_rawstocks_tradable_status
  ON rawstocks (is_tradable_candidate, status);
CREATE INDEX IF NOT EXISTS idx_rawstocks_series
  ON rawstocks (series);

ALTER TABLE stock_master
  ADD COLUMN IF NOT EXISTS isin VARCHAR(20),
  ADD COLUMN IF NOT EXISTS bse_scrip_code VARCHAR(16),
  ADD COLUMN IF NOT EXISTS sector VARCHAR(120),
  ADD COLUMN IF NOT EXISTS industry VARCHAR(120),
  ADD COLUMN IF NOT EXISTS listing_date DATE,
  ADD COLUMN IF NOT EXISTS delisted_at DATE;

CREATE INDEX IF NOT EXISTS idx_stock_master_isin ON stock_master (isin);
CREATE INDEX IF NOT EXISTS idx_stock_master_bse_scrip_code ON stock_master (bse_scrip_code);
CREATE INDEX IF NOT EXISTS idx_stock_master_sector ON stock_master (sector);

ALTER TABLE active_stock
  ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE,
  ADD COLUMN IF NOT EXISTS volume BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS prev_close NUMERIC(18, 6) NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS net_change NUMERIC(18, 6) NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_active_stock_is_active ON active_stock (is_active);

DROP TABLE IF EXISTS eod_monthly_legacy;
