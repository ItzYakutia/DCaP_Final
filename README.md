# DCaP Final: Yahoo Finance Stocks Pipeline

Scraping (Playwright) -> Cleaning (pandas) -> SQLite -> Airflow

```
README.md
requirements.txt
airflow_dag.py
schema.sql       # table creation script (SQLite)
.airflowignore   # folders Airflow must not scan for DAGs
.gitignore
src/
  scraper.py   # -> data/raw_stocks.csv
  cleaner.py   # -> data/clean_stocks.csv
  loader.py    # -> data/output.db
data/
logs/          # saved Airflow logs of a successful DAG run (proof)
```

## Website description

Website: Yahoo Finance stock lists (https://finance.yahoo.com/markets/stocks/).

Yahoo Finance is a JavaScript web application (the website was approved by the instructor). The page loads many scripts, a cookie / consent popup can cover it, and the live prices in the table are updated by JavaScript. Every table has pagination (up to 100 rows per page). Pages do not always have exactly 100 rows (for example the gainers list can show 83 rows on page 1 and 61 on page 2), so the scraper moves to the next list only when a page has no new stocks.

We use Playwright, which opens a real Chromium browser and works with the page like a user: it closes the consent popup, waits until the table rows are in the page (`wait_for_selector("table tbody tr")`), scrolls down, and only then reads the rows.

We scrape 4 lists: most-active, gainers, 52-week-gainers, 52-week-losers. One row = one stock. Raw columns: `symbol, name, price, change, change_pct, volume, avg_volume_3m, market_cap, pe_ratio, week52_change_pct, week52_range, category, scraped_at`.

## Setup

Use Python 3.11 - 3.13 (tested with 3.12). Airflow 3 does not work with newer Python (for example 3.15), and pandas 3 needs at least 3.11. `requirements.txt` pins the exact versions we tested with.

```bash
python3.12 -m venv venv        # or python3.11 / python3.13
source venv/bin/activate
pip install -r requirements.txt
playwright install chromium
```

## How to run scraping

```bash
python src/scraper.py     # -> data/raw_stocks.csv (about 900-1000 raw rows, takes about 2 minutes)
python src/cleaner.py     # -> data/clean_stocks.csv (about 800-850 rows)
python src/loader.py      # -> data/output.db (table "stocks")
```

## How to run Airflow (`airflow_dag.py`)

The DAG `yahoo_finance_pipeline` has 3 tasks: `scrape_stocks` -> `clean_stocks` -> `load_to_sqlite`.

- Schedule: `@daily` (once per day, never more often than every 24 hours)
- Retries: 2 retries per task, 2 minutes between them
- Logging: every task writes clear log lines (row counts) and the last task writes `PIPELINE SUCCESS`
- `catchup=False`, so old days are not run

```bash
# 1. go to the project folder and activate the venv
cd DCaP_Final
source venv/bin/activate

# 2. tell Airflow to use this folder as the dags folder
export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES   # needed on macOS

# 3. start Airflow (it creates the database and an admin user, the password is printed in the terminal)
airflow standalone
```

**Important: keep the `.airflowignore` file.** The dags folder is the project folder, and the `venv/` inside it contains Airflow's own example DAGs. Without `.airflowignore` (which skips `venv/`, `airflow_home/`, `src/`, `data/`, `logs/`) Airflow tries to load those examples, one of them crashes, and our DAG fails to load.

Then open http://localhost:8080, log in (user `admin`, the password is in the terminal and in `airflow_home/simple_auth_manager_passwords.json.generated`), find `yahoo_finance_pipeline`, switch it on and press **Trigger**. All 3 tasks should turn green.

The same from a second terminal (with the same `export` lines):

```bash
airflow dags unpause yahoo_finance_pipeline
airflow dags trigger yahoo_finance_pipeline
airflow dags list-runs yahoo_finance_pipeline   # state should become "success"
```

**Logs (proof of the run).** A run started this way (by the scheduler) saves one log file per task:

```
airflow_home/logs/dag_id=yahoo_finance_pipeline/run_id=<run id>/task_id=<task>/attempt=1.log
```

They can also be opened in the web page (click a task, then **Logs**). They show the number of rows after every step and the line `PIPELINE SUCCESS: scrape -> clean -> load all done`.

`airflow_home/` is not in git (it has the local Airflow database and the admin password), so a copy of one successful run is saved in `logs/manual__2026-12-01T15-00-43/`:

- `scrape_stocks.log`, `clean_stocks.log`, `load_to_sqlite.log`: the original Airflow task logs (JSON lines)
- `pipeline_run_readable.txt`: the same 3 logs as plain text, in order

That run scraped 930 rows, kept 826 after cleaning, loaded 826 rows into `stocks`, and ended with `PIPELINE SUCCESS`.

Quick test without the web page (runs all tasks in the terminal):

```bash
airflow dags test yahoo_finance_pipeline 2026-12-01
```

Note: `airflow dags test` prints the logs only to the terminal and does **not** save them in `airflow_home/logs/`. For the proof, use a run started with **Trigger** (or `airflow dags trigger`).

## Expected output

The exact numbers change a little every day, because the Yahoo lists change.

- `data/raw_stocks.csv`: about 900-1000 raw rows (930 in the saved run)
- `data/clean_stocks.csv`: about 800-850 clean rows, one row per stock (826 in the saved run)
- `data/output.db`: table `stocks` with the same rows (more than the required 200)
- Airflow: DAG run with state **success** and 3 green tasks, logs as in `logs/`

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
| Raw | 930 |
| After cleaning | 826 |
| Removed as cross-category duplicates | 104 |
| Missing `pe_ratio` (kept as NULL) | 198 |

(Numbers from the saved Airflow run in `logs/`.)

**Raw vs clean example:**

| | symbol | price | change_pct | volume | market_cap | pe_ratio | week52_range / low–high | category |
|---|---|---|---|---|---|---|---|---|
| raw | INTC | `60.43` | `+2.08%` | `14.975M` | `321.185B` | `--` | `34.95 - 142.35` | `most-active` |
| raw | INTC | `59.88` | `+1.14%` | `8.246M` | `318.236B` | `--` | `34.95 - 142.35` | `52-week-gainers` |
| clean | INTC | 59.88* | 1.14 | 8246000 | 318236000000 | NULL | 34.95 / 142.35 | `52-week-gainers;most-active` |

\* INTC appeared in 2 lists. The clean row keeps the latest scrape (the `52-week-gainers` page, price 59.88) and merges both categories.

### Clean columns (for `loader.py`)

`symbol, name, price, change, change_pct, volume, avg_volume_3m, market_cap, pe_ratio, week52_change_pct, week52_low, week52_high, category, scraped_at`

## Database and Loading (`src/loader.py`)

Reads `data/clean_stocks.csv`, writes the table `stocks` into `data/output.db` (SQLite). The table is created from `schema.sql` (in the project root).

```bash
python src/loader.py
```

In Airflow the task calls `run_loader()` from `src/loader.py`, which returns the number of rows in the table. It fails if the clean CSV is empty or if the table does not end up with exactly the rows of the clean CSV.

### Steps

1. **Create the table.** `loader.py` runs `schema.sql`. It uses `CREATE TABLE IF NOT EXISTS`, so it is safe to run many times.
2. **Read the clean CSV.** Empty cells (for example a missing `pe_ratio`) become `None`, so SQLite stores a real NULL and not an empty text.
3. **Replace the rows (snapshot load).** The table always holds only the latest scrape. The loader runs `DELETE FROM stocks` and then `INSERT` for every clean row, both in **one transaction**: if the insert fails, the transaction is rolled back and the old data stays in the table. Stocks that dropped off the Yahoo lists are removed, so the table never has stale prices, and running the DAG again does not create duplicates.
4. **Check the result.** The loader runs SELECT queries (`COUNT(*)`, count per `category`, first 5 rows) and writes them to the log. If `COUNT(*)` is not equal to the number of clean rows, the task fails.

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
- Snapshot instead of history: the table answers "what do the Yahoo lists look like now?". The scrape time of every row is in `scraped_at`.
- Numbers are stored as numbers (`INTEGER` / `REAL`), so they can be sorted and summed in SQL.
- A missing `pe_ratio` is NULL, not 0, because 0 would be a wrong value.
- An index on `market_cap` makes sorting by company size faster.

### Result

| | Rows |
|---|---|
| Rows in `clean_stocks.csv` | 826 |
| Rows in table `stocks` | 826 |
| Rows with `pe_ratio` = NULL | 198 |

Running the loader twice gives 826 rows both times (no duplicates, no rows from older scrapes).

**Check with SELECT:**

```sql
SELECT symbol, name, price, market_cap, pe_ratio, category
FROM stocks
ORDER BY market_cap DESC
LIMIT 3;
```

| symbol | name | price | market_cap | pe_ratio | category |
|---|---|---|---|---|---|
| NVDA | NVIDIA Corporation | 156.51 | 3779000000000 | 16.17 | 52-week-losers;gainers;most-active |
| GOOGL | Alphabet Inc. | 298.46 | 3669000000000 | 14.35 | most-active |
| AMZN | Amazon.com, Inc. | 256.51 | 2774000000000 | 20.54 | most-active |