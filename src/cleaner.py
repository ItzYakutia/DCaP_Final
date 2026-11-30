"""
Step 2 of the pipeline: clean the raw scraped stock data.

Input : data/raw_stocks.csv    (written by src/scraper.py)
Output: data/clean_stocks.csv  (read by src/loader.py)

Cleaning steps:
  1. Trim whitespace in every text cell; turn placeholders ("--", "N/A", "") into missing values.
  2. Normalize text: symbol -> UPPERCASE, name -> single spaces, category -> lowercase.
  3. Convert types:
       - price, change, pe_ratio              -> float
       - change_pct, week52_change_pct "+3%"  -> float (3.0)
       - volume, avg_volume_3m "185.76M"/"257,187" -> integer
       - market_cap "3.634T"/"31.2B"          -> integer (dollars)
       - week52_range "124.50 - 243.37"       -> week52_low, week52_high
       - scraped_at                           -> datetime
  4. Handle missing values: drop rows without symbol or price;
     other missing values (e.g. pe_ratio for loss-making companies) stay NULL.
  5. Remove duplicates: the same stock can appear in several Yahoo lists
     (e.g. "gainers" and "52-week-gainers"). We keep one row per symbol
     and join all its lists into `category` ("52-week-gainers;gainers").
  6. Sanity checks: price > 0, week52_low <= week52_high.
  7. Check that at least 200 clean records remain.

Run:  python src/cleaner.py  [input.csv]  [output.csv]
"""

import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = ROOT / "data" / "raw_stocks.csv"
CLEAN_PATH = ROOT / "data" / "clean_stocks.csv"
MIN_ROWS = 200

MISSING_TOKENS = {"", "--", "-", "N/A", "n/a", "NA", "None", "null", "nan"}
MULTIPLIERS = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}

# Final column order (agreed with Person 3 / loader.py)
CLEAN_COLUMNS = [
    "symbol", "name", "price", "change", "change_pct",
    "volume", "avg_volume_3m", "market_cap", "pe_ratio",
    "week52_change_pct", "week52_low", "week52_high",
    "category", "scraped_at",
]

log = logging.getLogger("cleaner")


# ---------- helpers: one value in, one number out ----------

def to_float(value):
    """'+0.50' -> 0.5, '1,234.5' -> 1234.5, '+10.41%' -> 10.41, missing -> NaN."""
    if pd.isna(value):
        return np.nan
    text = str(value).replace(",", "").replace("%", "").replace("+", "").strip()
    try:
        return float(text)
    except ValueError:
        return np.nan


def to_number_with_suffix(value):
    """'185.76M' -> 185760000, '3.634T' -> 3634000000000, '257,187' -> 257187."""
    if pd.isna(value):
        return np.nan
    text = str(value).replace(",", "").strip().upper()
    multiplier = 1
    if text and text[-1] in MULTIPLIERS:
        multiplier = MULTIPLIERS[text[-1]]
        text = text[:-1]
    try:
        return round(float(text) * multiplier)
    except ValueError:
        return np.nan


def split_range(value):
    """'124.50 - 243.37' -> (124.5, 243.37)."""
    if pd.isna(value) or "-" not in str(value):
        return np.nan, np.nan
    low, high = str(value).split(" - ", 1) if " - " in str(value) else str(value).split("-", 1)
    return to_float(low), to_float(high)


# ---------- main cleaning function ----------

def clean(df: pd.DataFrame) -> pd.DataFrame:
    rows_before = len(df)

    # 1. whitespace + placeholders -> NaN
    df = df.apply(lambda col: col.astype("string").str.strip())
    df = df.replace(list(MISSING_TOKENS), pd.NA)

    # 2. normalize text
    df["symbol"] = df["symbol"].str.upper()
    df["name"] = df["name"].str.replace(r"\s+", " ", regex=True)
    df["category"] = df["category"].str.lower()

    # 3. type conversion
    for col in ["price", "change", "pe_ratio", "change_pct", "week52_change_pct"]:
        df[col] = df[col].map(to_float).astype("float64")
    for col in ["volume", "avg_volume_3m", "market_cap"]:
        df[col] = df[col].map(to_number_with_suffix).astype("Int64")
    lows_highs = df["week52_range"].map(split_range)
    df["week52_low"] = lows_highs.map(lambda t: t[0]).astype("float64")
    df["week52_high"] = lows_highs.map(lambda t: t[1]).astype("float64")
    df["scraped_at"] = pd.to_datetime(df["scraped_at"], errors="coerce")

    # 4. missing values: a row without symbol or price is useless
    missing_key = df["symbol"].isna() | df["price"].isna()
    log.info("Rows dropped (no symbol/price): %d", missing_key.sum())
    df = df[~missing_key]

    # 6. sanity checks
    bad = (df["price"] <= 0) | (df["week52_low"] > df["week52_high"])
    log.info("Rows dropped (failed sanity checks): %d", bad.sum())
    df = df[~bad]

    # 5. duplicates: one row per symbol, keep the latest scrape, merge categories
    exact_dups = df.duplicated().sum()
    df = df.drop_duplicates()
    categories = (df.groupby("symbol")["category"]
                    .agg(lambda s: ";".join(sorted(set(s.dropna())))))
    df = (df.sort_values("scraped_at")
            .drop_duplicates(subset="symbol", keep="last")
            .drop(columns="category")
            .merge(categories, on="symbol"))
    log.info("Exact duplicate rows removed: %d", exact_dups)

    df = (df[CLEAN_COLUMNS]
            .sort_values("market_cap", ascending=False, na_position="last")
            .reset_index(drop=True))

    log.info("Rows before: %d, rows after: %d", rows_before, len(df))
    log.info("Missing values per column:\n%s", df.isna().sum()[df.isna().sum() > 0].to_string())
    return df


def run_cleaner(input_path=RAW_PATH, output_path=CLEAN_PATH) -> int:
    """Entry point for the Airflow DAG. Returns the number of clean rows."""
    input_path, output_path = Path(input_path), Path(output_path)
    log.info("Reading %s", input_path)
    raw = pd.read_csv(input_path, dtype=str, keep_default_na=False)

    cleaned = clean(raw)

    if len(cleaned) < MIN_ROWS:
        raise ValueError(f"Only {len(cleaned)} clean rows, need at least {MIN_ROWS}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    cleaned.to_csv(output_path, index=False)
    log.info("Saved %d clean rows to %s", len(cleaned), output_path)
    return len(cleaned)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = sys.argv[1:]
    run_cleaner(*(args[:2] if args else []))
