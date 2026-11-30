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
