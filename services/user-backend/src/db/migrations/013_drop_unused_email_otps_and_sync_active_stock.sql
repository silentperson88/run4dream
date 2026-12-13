-- Remove unused email_otps table (OTP state lives on users table)
-- and ensure active_stock.is_active exists consistently.

DROP TABLE IF EXISTS email_otps;
ALTER TABLE active_stock ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE;
