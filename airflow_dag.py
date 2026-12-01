"""
airflow_dag.py - Airflow DAG for the Yahoo Finance pipeline.

Pipeline:  scrape_stocks  ->  clean_stocks  ->  load_to_sqlite

- Runs once per day (@daily), so not more than once every 24 hours.
- Each task has retries (2 retries, 2 minutes between them).
- Each task writes clear log lines, so the Airflow logs prove that the
  whole pipeline worked.

Put this file (or a link to it) in your Airflow dags folder, see README.
"""

import logging
import os
import sys
from datetime import datetime, timedelta

# Airflow 3 and Airflow 2 have different import paths, so we try both
try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

# the folder of this file is the project folder
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(PROJECT_DIR, "src"))

log = logging.getLogger("airflow.task")


def scrape_task():
    from scraper import run_scraper

    log.info("STEP 1/3: scraping Yahoo Finance with Playwright")
    count = run_scraper()
    log.info("Scraping finished: %d raw rows saved to data/raw_stocks.csv", count)
    return count


def clean_task():
    from cleaner import run_cleaner

    log.info("STEP 2/3: cleaning the raw data")
    count = run_cleaner()
    if count < 200:
        raise ValueError("Only %d clean rows, need at least 200" % count)
    log.info("Cleaning finished: %d clean rows saved to data/clean_stocks.csv", count)
    return count


def load_task():
    from loader import run_loader

    log.info("STEP 3/3: loading the clean data into SQLite")
    total = run_loader()
    log.info("Loading finished: %d rows in table 'stocks' (data/output.db)", total)
    log.info("PIPELINE SUCCESS: scrape -> clean -> load all done")
    return total


default_args = {
    "owner": "dcap_team",
    "retries": 2, # try again 2 times if a task fails
    "retry_delay": timedelta(minutes=2), # wait 2 minutes between tries
}

with DAG(
    dag_id="yahoo_finance_pipeline",
    description="Yahoo Finance stocks: scrape -> clean -> SQLite",
    default_args=default_args,
    start_date=datetime(2026, 11, 30),
    schedule="@daily", # once per day
    catchup=False, # do not run old missed days
    max_active_runs=1,
    tags=["dcap", "final_project"],
) as dag:

    scrape = PythonOperator(task_id="scrape_stocks", python_callable=scrape_task)
    clean = PythonOperator(task_id="clean_stocks", python_callable=clean_task)
    load = PythonOperator(task_id="load_to_sqlite", python_callable=load_task)

    scrape >> clean >> load
