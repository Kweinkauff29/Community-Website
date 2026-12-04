-- MLS area (MLSAreaMajor, e.g. "BN01 - Bonita Beach") for the explorer's area filter and breakout.
-- Filled as listings change; older rows stay empty until a one-time field-only backfill.
ALTER TABLE listing ADD COLUMN MLSAreaMajor TEXT;

-- FRED 30-year fixed mortgage rate (MORTGAGE30US), weekly, for the rate overlay, est. PITI and affordability.
CREATE TABLE IF NOT EXISTS mortgage_rate (
    week  TEXT PRIMARY KEY,   -- FRED observation date (YYYY-MM-DD, a Thursday)
    rate  REAL NOT NULL       -- percent, e.g. 6.84
);
