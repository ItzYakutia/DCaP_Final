"""
scraper.py - Scrapes the "Most Active" stocks table from Yahoo Finance.

The page is rendered with JavaScript, so we use Playwright
The table has pagination (100 rows per page), so we open each page by changing the "start" value in the URL

Output: data/raw_stocks.csv
"""

import csv
import logging
import os
from datetime import datetime

from playwright.sync_api import sync_playwright

URL = "https://finance.yahoo.com/markets/stocks/{category}/?start={start}&count={count}"
PAGE_SIZE = 100
MAX_PAGES = 4  # max pages for each category

# One list has only about 190 rows, so we scrape several lists
# They all have the same table, so the same code works for all of them
CATEGORIES = [
    "most-active",
    "gainers",
    "52-week-gainers",
    "52-week-losers",
]

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_FILE = os.path.join(BASE_DIR, "data", "raw_stocks.csv")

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
    "week52_range",
    "category",
    "scraped_at",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("scraper")


def close_popups(page):
    # lick the cookie / consent button if it shows up
    for text in ["Accept all", "Reject all", "Agree", "Accept"]:
        button = page.get_by_role("button", name=text)
        if button.count() > 0:
            try:
                button.first.click(timeout=3000)
                log.info("Closed popup with button: %s", text)
                page.wait_for_timeout(1000)
                return
            except Exception:
                pass


def scroll_down(page):
    # Scroll to the bottom so all rows are loaded
    for _ in range(5):
        page.mouse.wheel(0, 3000)
        page.wait_for_timeout(500)


def get_rows(page, category):
    # Read all rows from the table on the current page
    rows = []
    table_rows = page.locator("table tbody tr")
    count = table_rows.count()

    for i in range(count):
        cells = table_rows.nth(i).locator("td").all_inner_texts()
        # we expect 12 cells (the 3rd one is the small chart column)
        if len(cells) < 12:
            continue

        row = {
            "symbol": cells[0].split("\n")[0].strip(),
            "name": cells[1].strip(),
            "price": cells[3].strip(),
            "change": cells[4].strip(),
            "change_pct": cells[5].strip(),
            "volume": cells[6].strip(),
            "avg_volume_3m": cells[7].strip(),
            "market_cap": cells[8].strip(),
            "pe_ratio": cells[9].strip(),
            "week52_change_pct": cells[10].strip(),
            "week52_range": cells[11].replace("\n", " - ").strip(),
            "category": category,
            "scraped_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        rows.append(row)
    return rows


def scrape(headless=True):
    # Scrape all pages and return a list of dictionaries
    all_rows = []

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=headless)
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
            ),
            viewport={"width": 1400, "height": 900},
        )
        page = context.new_page()

        for category in CATEGORIES:
            for page_number in range(MAX_PAGES):
                start = page_number * PAGE_SIZE
                url = URL.format(category=category, start=start, count=PAGE_SIZE)
                log.info("[%s] Opening page %d: %s", category, page_number + 1, url)

                page.goto(url, wait_until="domcontentloaded", timeout=60000)
                close_popups(page)

                # wait until JavaScript has drawn the table rows
                try:
                    page.wait_for_selector("table tbody tr", timeout=15000)
                except Exception:
                    log.warning("[%s] No table on page %d, next category", category, page_number + 1)
                    break

                scroll_down(page)
                rows = get_rows(page, category)
                log.info("[%s] Page %d: got %d rows", category, page_number + 1, len(rows))

                if len(rows) == 0:
                    break
                all_rows.extend(rows)

                # last page has fewer rows than the page size
                if len(rows) < PAGE_SIZE:
                    break

            log.info("Rows so far: %d", len(all_rows))

        browser.close()

    log.info("Total rows scraped: %d", len(all_rows))
    return all_rows


def save_raw(rows, path=RAW_FILE):
    # Save raw rows to a CSV file
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    log.info("Saved %d rows to %s", len(rows), path)


def run_scraper():
    # Main function (Airflow will call this) 
    rows = scrape()
    if len(rows) == 0:
        raise ValueError("Scraper got 0 rows, something is wrong")
    save_raw(rows)
    return len(rows)


if __name__ == "__main__":
    run_scraper()
