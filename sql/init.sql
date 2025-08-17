-- Create table for stock data with idempotent setup
CREATE TABLE IF NOT EXISTS stock_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(12) NOT NULL,
    ts TIMESTAMP NOT NULL,
    open NUMERIC,
    high NUMERIC,
    low NUMERIC,
    close NUMERIC,
    volume BIGINT,
    source VARCHAR(32) DEFAULT 'alphavantage'
);

-- Ensure uniqueness to allow ON CONFLICT dedup
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_indexes WHERE schemaname='public' AND indexname='uniq_symbol_ts'
    ) THEN
        CREATE UNIQUE INDEX uniq_symbol_ts ON stock_data(symbol, ts);
    END IF;
END
$$;
