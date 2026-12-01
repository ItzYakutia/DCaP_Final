-- schema.sql - creates the table for the cleaned Yahoo Finance stocks data
-- One row = one stock (symbol). The cleaner merges all Yahoo lists of a stock
-- into the "category" column, e.g. "52-week-gainers;gainers".

CREATE TABLE IF NOT EXISTS stocks (
    symbol             TEXT    PRIMARY KEY,               -- ticker, e.g. AAPL (unique)
    name               TEXT,                              -- company name
    price              REAL    NOT NULL CHECK (price > 0),-- current price in USD
    change             REAL,                              -- price change in USD
    change_pct         REAL,                              -- price change in percent
    volume             INTEGER,                           -- trading volume (shares)
    avg_volume_3m      INTEGER,                           -- average volume, 3 months
    market_cap         INTEGER,                           -- market capitalization in USD
    pe_ratio           REAL,                              -- price / earnings (NULL if loss-making)
    week52_change_pct  REAL,                              -- 52-week change in percent
    week52_low         REAL,                              -- 52-week lowest price
    week52_high        REAL,                              -- 52-week highest price
    category           TEXT,                              -- Yahoo lists joined by ";"
    scraped_at         TEXT    NOT NULL                   -- scrape time, YYYY-MM-DD HH:MM:SS
);

CREATE INDEX IF NOT EXISTS idx_stocks_market_cap ON stocks (market_cap);
