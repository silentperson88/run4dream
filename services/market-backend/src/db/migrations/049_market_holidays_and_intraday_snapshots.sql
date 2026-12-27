-- 049: Market Holidays calendar + Rolling 30-day 15-min FULL Intraday Snapshots (Stocks + Indices)

CREATE TABLE IF NOT EXISTS market_holidays (
  id BIGSERIAL PRIMARY KEY,
  holiday_date DATE NOT NULL UNIQUE,
  reason VARCHAR(160) NOT NULL DEFAULT 'Market Holiday',
  source VARCHAR(40) NOT NULL DEFAULT 'telegram',
  created_by VARCHAR(64),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_market_holidays_date ON market_holidays (holiday_date);

-- Unified 15-min FULL mode intraday snapshots for both stocks and benchmark indices.
-- Retention cron automatically deletes rows older than 30 days (configurable via INTRADAY_RETENTION_DAYS).
CREATE TABLE IF NOT EXISTS intraday_snapshots_15m (
  id BIGSERIAL PRIMARY KEY,
  snapshot_ts TIMESTAMPTZ NOT NULL,
  trade_date DATE NOT NULL,
  entity_type VARCHAR(16) NOT NULL CHECK (entity_type IN ('STOCK', 'INDEX')),
  entity_id BIGINT NOT NULL,
  symbol VARCHAR(64) NOT NULL,
  exchange VARCHAR(16) NOT NULL CHECK (exchange IN ('NSE', 'BSE')),
  token VARCHAR(32) NOT NULL,
  ltp NUMERIC(18, 6) NOT NULL DEFAULT 0,
  open NUMERIC(18, 6) NOT NULL DEFAULT 0,
  high NUMERIC(18, 6) NOT NULL DEFAULT 0,
  low NUMERIC(18, 6) NOT NULL DEFAULT 0,
  close NUMERIC(18, 6) NOT NULL DEFAULT 0,
  prev_close NUMERIC(18, 6) NOT NULL DEFAULT 0,
  percent_change NUMERIC(12, 4) NOT NULL DEFAULT 0,
  avg_price NUMERIC(18, 6) NOT NULL DEFAULT 0,
  volume BIGINT NOT NULL DEFAULT 0,
  lower_circuit NUMERIC(18, 6) NOT NULL DEFAULT 0,
  upper_circuit NUMERIC(18, 6) NOT NULL DEFAULT 0,
  week52_low NUMERIC(18, 6) NOT NULL DEFAULT 0,
  week52_high NUMERIC(18, 6) NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (snapshot_ts, entity_type, entity_id)
);

CREATE INDEX IF NOT EXISTS idx_intraday_15m_trade_date ON intraday_snapshots_15m (trade_date);
CREATE INDEX IF NOT EXISTS idx_intraday_15m_entity_ts ON intraday_snapshots_15m (entity_type, entity_id, snapshot_ts DESC);
CREATE INDEX IF NOT EXISTS idx_intraday_15m_symbol_ts ON intraday_snapshots_15m (symbol, snapshot_ts DESC);
