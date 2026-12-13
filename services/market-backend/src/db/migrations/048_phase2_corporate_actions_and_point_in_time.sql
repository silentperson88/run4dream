-- Phase 2 Warehouse Upgrades:
-- 1. Corporate Actions (splits, bonuses, dividends, rights, demergers)
-- 2. Split/bonus adjusted factor & adj_close on eod
-- 3. Point-in-time announced_at & filing_source on fundamentals period tables

CREATE TABLE IF NOT EXISTS corporate_actions (
  id BIGSERIAL PRIMARY KEY,
  master_id BIGINT NOT NULL REFERENCES stock_master(id) ON DELETE CASCADE,
  symbol VARCHAR(64) NOT NULL,
  exchange VARCHAR(16) NOT NULL,
  isin VARCHAR(20),
  action_type VARCHAR(24) NOT NULL,
  ex_date DATE NOT NULL,
  record_date DATE,
  ratio_numerator NUMERIC(14, 6),
  ratio_denominator NUMERIC(14, 6),
  dividend_amount NUMERIC(14, 4),
  adj_multiplier NUMERIC(18, 8) NOT NULL DEFAULT 1,
  purpose TEXT,
  source VARCHAR(32) NOT NULL DEFAULT 'bse_nse',
  raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (master_id, action_type, ex_date),
  CHECK (action_type IN ('SPLIT', 'BONUS', 'DIVIDEND', 'RIGHTS', 'DEMERGER'))
);

CREATE INDEX IF NOT EXISTS idx_corporate_actions_master_ex_date
  ON corporate_actions (master_id, ex_date DESC);
CREATE INDEX IF NOT EXISTS idx_corporate_actions_ex_date
  ON corporate_actions (ex_date DESC);

ALTER TABLE eod
  ADD COLUMN IF NOT EXISTS adj_factor NUMERIC(18, 8) NOT NULL DEFAULT 1,
  ADD COLUMN IF NOT EXISTS adj_close NUMERIC(18, 6);

ALTER TABLE stock_fundamental_quarterly_results
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);

ALTER TABLE stock_fundamental_profit_loss_periods
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);

ALTER TABLE stock_fundamental_balance_sheet_periods
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);

ALTER TABLE stock_fundamental_cash_flow_periods
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);

ALTER TABLE stock_fundamental_ratios_periods
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);

ALTER TABLE stock_fundamental_shareholding_periods
  ADD COLUMN IF NOT EXISTS announced_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS filing_source VARCHAR(32);
