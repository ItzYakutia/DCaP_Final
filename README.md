# DCaP Final: Yahoo Finance Stocks Pipeline

Scraping (Playwright) -> Cleaning (pandas) -> SQLite -> Airflow

```
README.md
requirements.txt
airflow_dag.py
src/
  scraper.py   # -> data/raw_stocks.csv
  cleaner.py   # -> data/clean_stocks.csv
  loader.py    # -> data/output.db
data/
```

## Data Cleaning (`src/cleaner.py`)

Reads `data/raw_stocks.csv`, writes `data/clean_stocks.csv`.

```bash
python src/cleaner.py
```

In Airflow the task calls `run_cleaner()` from `src/cleaner.py`, which returns the number of clean rows and fails if fewer than 200 remain.

### Steps

1. **Whitespace and placeholders.** Text cells are trimmed. `--`, `N/A` and empty strings become missing values (NULL).
2. **Text normalization.** `symbol` is uppercased, repeated spaces in `name` are collapsed, and `category` is lowercased.
3. **Type conversion.**
   - `price`, `change`, `pe_ratio` → float
   - `change_pct`, `week52_change_pct`: `"+10.41%"` → `10.41`
   - `volume`, `avg_volume_3m`: `"185.76M"` / `"257,187"` → integer
   - `market_cap`: `"3.634T"` → `3634000000000`
   - `week52_range`: `"124.50 - 243.37"` → `week52_low`, `week52_high`
   - `scraped_at` → datetime
4. **Missing values.** Rows without `symbol` or `price` are dropped. A missing `pe_ratio` is kept as NULL, because companies with negative earnings have no P/E.
5. **Duplicates.** The same stock can show up in several Yahoo Finance lists. We keep one row per `symbol` (the latest scrape) and join all of its lists into `category`, for example `52-week-losers;most-active`.
6. **Sanity checks.** Rows are dropped if `price <= 0` or `week52_low > week52_high`.
7. **Row count check.** The script stops with an error if fewer than 200 rows remain.

### Result

| | Rows |
|---|---|
| Raw | 1392 |
| After cleaning | 1028 |
| Removed as cross-category duplicates | 364 |
| Missing `pe_ratio` (kept as NULL) | 230 |

**Raw vs clean example:**

| | symbol | price | change_pct | volume | market_cap | pe_ratio | week52_range / low–high | category |
|---|---|---|---|---|---|---|---|---|
| raw | INTC | `57.40` | `+4.74%` | `76.574M` | `305.081B` | `--` | `34.95 - 142.35` | `most-active` |
| clean | INTC | 57.05* | 4.74 | 76574000 | 305081000000 | NULL | 34.95 / 142.35 | `52-week-gainers;gainers;most-active` |

\* INTC appeared in 3 lists. The clean row keeps the latest scrape (price 57.05) and merges all 3 categories.

### Clean columns (for `loader.py`)

`symbol, name, price, change, change_pct, volume, avg_volume_3m, market_cap, pe_ratio, week52_change_pct, week52_low, week52_high, category, scraped_at`

## Database and Loading (`src/loader.py`)

Reads `data/clean_stocks.csv`, writes the table `stocks` into `data/output.db` (SQLite). The table is created from `schema.sql` (in the project root).

```bash
python src/loader.py
```

In Airflow the task calls `run_loader()` from `src/loader.py`, which returns the number of rows in the table and fails if the clean CSV is empty.

### Steps

1. **Create the table.** `loader.py` runs `schema.sql`. It uses `CREATE TABLE IF NOT EXISTS`, so it is safe to run many times.
2. **Read the clean CSV.** Empty cells (for example a missing `pe_ratio`) become `None`, so SQLite stores a real NULL and not an empty text.
3. **Insert the rows.** `INSERT OR REPLACE` with `symbol` as the primary key: if a stock is already in the table, its row is updated. Running the DAG again does not create duplicates.
4. **Check the result.** The loader runs SELECT queries (`COUNT(*)`, count per `category`, first 5 rows) and writes them to the log.

### Table schema (`stocks`)

| Column | Type | Description |
|---|---|---|
| `symbol` | TEXT, PRIMARY KEY | Ticker, e.g. `AAPL` |
| `name` | TEXT | Company name |
| `price` | REAL, NOT NULL, `> 0` | Current price (USD) |
| `change` | REAL | Price change (USD) |
| `change_pct` | REAL | Price change (%) |
| `volume` | INTEGER | Trading volume (shares) |
| `avg_volume_3m` | INTEGER | Average volume, 3 months |
| `market_cap` | INTEGER | Market capitalization (USD) |
| `pe_ratio` | REAL | Price / earnings, NULL for loss-making companies |
| `week52_change_pct` | REAL | 52-week change (%) |
| `week52_low` | REAL | 52-week lowest price |
| `week52_high` | REAL | 52-week highest price |
| `category` | TEXT | Yahoo lists joined by `;`, e.g. `52-week-losers;most-active` |
| `scraped_at` | TEXT, NOT NULL | Scrape time, `YYYY-MM-DD HH:MM:SS` |

**Design choices.**
- `symbol` is the primary key because the cleaner keeps one row per stock.
- Numbers are stored as numbers (`INTEGER` / `REAL`), so they can be sorted and summed in SQL.
- A missing `pe_ratio` is NULL, not 0, because 0 would be a wrong value.
- An index on `market_cap` makes sorting by company size faster.

### Result

| | Rows |
|---|---|
| Rows in `clean_stocks.csv` | 1028 |
| Rows in table `stocks` | 1028 |
| Rows with `pe_ratio` = NULL | 230 |

Running the loader twice gives 1028 rows both times (no duplicates).

**Check with SELECT:**

```sql
SELECT symbol, name, price, market_cap, pe_ratio, category
FROM stocks
ORDER BY market_cap DESC
LIMIT 3;
```

| symbol | name | price | market_cap | pe_ratio | category |
|---|---|---|---|---|---|
| AAPL | Apple Inc. | 359.29 | 5210000000000 | 39.93 | most-active |
| MSFT | Microsoft Corporation | 495.98 | 3660000000000 | 25.73 | most-active |
| NVDA | NVIDIA Corporation | 149.8 | 3634000000000 | 16.17 | 52-week-losers;most-active |