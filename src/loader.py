"""
loader.py - Loads the cleaned CSV into the SQLite database.

Input:  data/clean_stocks.csv  (made by cleaner.py)
Output: data/output.db  (table "stocks")
"""

import csv
import logging
import os
import sqlite3

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLEAN_FILE = os.path.join(BASE_DIR, "data", "clean_stocks.csv")
DB_FILE = os.path.join(BASE_DIR, "data", "output.db")
SCHEMA_FILE = os.path.join(BASE_DIR, "schema.sql")

COLUMNS = [
    "symbol",
    "name",
    "price",
    "change",
    "change_pct",
    "volume",
    "avg_volume_3m",
    "market_cap",
    "pe_ratio",
    "week52_change_pct",
    "week52_low",
    "week52_high",
    "category",
    "scraped_at",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("loader")


def to_value(text):
    # empty string in CSV -> None, so SQLite stores NULL (not an empty text)
    text = text.strip()
    if text == "":
        return None
    return text


def read_clean_csv(path=CLEAN_FILE):
    # Read the clean CSV and return a list of tuples in the order of COLUMNS
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(tuple(to_value(row[col]) for col in COLUMNS))
    log.info("Read %d rows from %s", len(rows), path)
    return rows


def create_table(conn):
    # Run schema.sql, it uses IF NOT EXISTS, so it is safe to run many times
    with open(SCHEMA_FILE, encoding="utf-8") as f:
        conn.executescript(f.read())
    log.info("Table 'stocks' is ready")


def insert_rows(conn, rows):
    # INSERT OR REPLACE: if the symbol already exists, the row is
    # updated, so running the DAG again does not make duplicates
    placeholders = ", ".join(["?"] * len(COLUMNS))
    sql = "INSERT OR REPLACE INTO stocks ({}) VALUES ({})".format(
        ", ".join(COLUMNS), placeholders
    )
    conn.executemany(sql, rows)
    conn.commit()
    log.info("Inserted %d rows", len(rows))


def check(conn):
    # Simple SELECT checks, the result goes to the logs (proof for the report)
    total = conn.execute("SELECT COUNT(*) FROM stocks").fetchone()[0]
    log.info("Rows in table 'stocks': %d", total)

    by_category = conn.execute(
        "SELECT category, COUNT(*) FROM stocks GROUP BY category"
    ).fetchall()
    for category, count in by_category:
        log.info("  %s: %d rows", category, count)

    sample = conn.execute(
        "SELECT symbol, name, price, change_pct, category FROM stocks LIMIT 5"
    ).fetchall()
    for row in sample:
        log.info("  sample: %s", row)
    return total


def run_loader(csv_path=CLEAN_FILE, db_path=DB_FILE):
    # Main function (Airflow will call this)
    rows = read_clean_csv(csv_path)
    if len(rows) == 0:
        raise ValueError("Clean CSV is empty, nothing to load")

    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        create_table(conn)
        insert_rows(conn, rows)
        total = check(conn)
    finally:
        conn.close()
    return total


if __name__ == "__main__":
    run_loader()
