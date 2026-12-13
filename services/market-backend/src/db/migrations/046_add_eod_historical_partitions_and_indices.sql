-- Phase 1/2 Index & Historical Partition Upgrade:
-- 1. Add yearly eod partitions for 2010..2019 (for 15-year historical data).
-- 2. Add index_master and partitioned index_eod for SENSEX, NIFTY 50, BANKNIFTY, NIFTY 500, INDIA VIX, etc.

DO $$
DECLARE
  y INTEGER;
BEGIN
  FOR y IN 2010..2019 LOOP
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS eod_%s PARTITION OF eod FOR VALUES FROM (%L) TO (%L)',
      y,
      make_date(y, 1, 1),
      make_date(y + 1, 1, 1)
    );
  END LOOP;
END $$;

CREATE TABLE IF NOT EXISTS index_master (
  id BIGSERIAL PRIMARY KEY,
  symbol VARCHAR(64) NOT NULL,
  name VARCHAR(255) NOT NULL,
  exchange VARCHAR(16) NOT NULL,
  token VARCHAR(64),
  raw_stock_id BIGINT REFERENCES rawstocks(id) ON DELETE SET NULL,
  category VARCHAR(64) NOT NULL DEFAULT 'BENCHMARK',
  is_active BOOLEAN NOT NULL DEFAULT TRUE,
  history_range TEXT,
  eod_history_status VARCHAR(24),
  ltp NUMERIC(18, 6) NOT NULL DEFAULT 0,
  open NUMERIC(18, 6) NOT NULL DEFAULT 0,
  high NUMERIC(18, 6) NOT NULL DEFAULT 0,
  low NUMERIC(18, 6) NOT NULL DEFAULT 0,
  close NUMERIC(18, 6) NOT NULL DEFAULT 0,
  prev_close NUMERIC(18, 6) NOT NULL DEFAULT 0,
  percent_change NUMERIC(10, 4) NOT NULL DEFAULT 0,
  last_update TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (exchange, symbol),
  CHECK (exchange IN ('NSE', 'BSE'))
);

CREATE INDEX IF NOT EXISTS idx_index_master_token ON index_master (token);
CREATE INDEX IF NOT EXISTS idx_index_master_active ON index_master (is_active);

INSERT INTO index_master (symbol, name, exchange, category)
VALUES
  ('Nifty 50', 'NIFTY 50', 'NSE', 'BENCHMARK'),
  ('Nifty Bank', 'NIFTY BANK', 'NSE', 'SECTORAL'),
  ('Nifty 500', 'NIFTY 500', 'NSE', 'BROAD_MARKET'),
  ('Nifty Midcap 150', 'NIFTY MIDCAP 150', 'NSE', 'BROAD_MARKET'),
  ('Nifty Smallcap 250', 'NIFTY SMALLCAP 250', 'NSE', 'BROAD_MARKET'),
  ('India VIX', 'INDIA VIX', 'NSE', 'VOLATILITY'),
  ('SENSEX', 'BSE SENSEX', 'BSE', 'BENCHMARK'),
  ('BSE 500', 'BSE 500', 'BSE', 'BROAD_MARKET')
ON CONFLICT (exchange, symbol) DO NOTHING;

CREATE TABLE IF NOT EXISTS index_eod (
  index_id BIGINT NOT NULL REFERENCES index_master(id) ON DELETE CASCADE,
  symbol VARCHAR(64) NOT NULL,
  exchange VARCHAR(16) NOT NULL,
  trade_date DATE NOT NULL,
  open NUMERIC(18, 6) NOT NULL,
  high NUMERIC(18, 6) NOT NULL,
  low NUMERIC(18, 6) NOT NULL,
  close NUMERIC(18, 6) NOT NULL,
  volume BIGINT NOT NULL DEFAULT 0,
  dma_20 NUMERIC(18, 6),
  dma_50 NUMERIC(18, 6),
  dma_200 NUMERIC(18, 6),
  rsi_14 NUMERIC(18, 6),
  atr_14 NUMERIC(18, 6),
  return_1d NUMERIC(18, 6),
  return_1w NUMERIC(18, 6),
  return_1m NUMERIC(18, 6),
  return_3m NUMERIC(18, 6),
  return_6m NUMERIC(18, 6),
  return_1y NUMERIC(18, 6),
  source VARCHAR(32) NOT NULL DEFAULT 'smartapi',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (index_id, trade_date),
  CHECK (exchange IN ('NSE', 'BSE'))
) PARTITION BY RANGE (trade_date);

CREATE TABLE IF NOT EXISTS index_eod_default PARTITION OF index_eod DEFAULT;

DO $$
DECLARE
  y INTEGER;
BEGIN
  FOR y IN 2010..2035 LOOP
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS index_eod_%s PARTITION OF index_eod FOR VALUES FROM (%L) TO (%L)',
      y,
      make_date(y, 1, 1),
      make_date(y + 1, 1, 1)
    );
  END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS idx_index_eod_trade_date_brin ON index_eod USING BRIN (trade_date);
CREATE INDEX IF NOT EXISTS idx_index_eod_index_date_desc ON index_eod (index_id, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_index_eod_symbol_date_desc ON index_eod (symbol, trade_date DESC);
