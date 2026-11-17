-- Serving layer for Power BI (DirectQuery). Spark upserts here; Parquet lake keeps full history.

CREATE TABLE IF NOT EXISTS stock_bars (
    symbol VARCHAR(16) NOT NULL,
    ts_utc TIMESTAMP NOT NULL,
    open DOUBLE PRECISION NOT NULL,
    high DOUBLE PRECISION NOT NULL,
    low DOUBLE PRECISION NOT NULL,
    close DOUBLE PRECISION NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    prev_close DOUBLE PRECISION,
    source VARCHAR(8),
    ingested_at TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    PRIMARY KEY (symbol, ts_utc)
);

CREATE TABLE IF NOT EXISTS stock_indicators (
    symbol VARCHAR(16) NOT NULL, 
    ts_utc TIMESTAMP NOT NULL,
    sma20 DOUBLE PRECISION,
    rsi14 DOUBLE PRECISION,
    macd DOUBLE PRECISION,
    macd_signal DOUBLE PRECISION,
    macd_hist DOUBLE PRECISION,
    PRIMARY KEY (symbol, ts_utc)
);

CREATE INDEX IF NOT EXISTS ix_bars_ts ON stock_bars (ts_utc DESC);

-- One flat view = one table in Power BI (no composite-key relationship needed).
CREATE OR REPLACE VIEW v_dashboard AS
SELECT
    b.symbol,
    b.ts_utc,
    (b.ts_utc AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Budapest' AS ts_local,
    b.open, b.high, b.low, b.close, b.volume, b.prev_close,
    CASE WHEN b.close >= b.open THEN 'up' ELSE 'down' END AS direction,
    i.sma20, i.rsi14, i.macd, i.macd_signal, i.macd_hist
FROM stock_bars b
LEFT JOIN stock_indicators i
    ON i.symbol = b.symbol AND i.ts_utc = b.ts_utc;

-- Lightweight view for the live page: only the last 6 hours (keeps DirectQuery fast).
CREATE OR REPLACE VIEW v_dashboard_recent AS
SELECT * FROM v_dashboard
WHERE ts_utc >= (now() AT TIME ZONE 'utc') - INTERVAL '6 hours';