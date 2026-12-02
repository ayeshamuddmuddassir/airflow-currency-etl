"""
Daily currency exchange-rate ETL:
    extract_rates  ->  transform_rates  ->  load_to_mongo
Data moves between tasks using *named* XComs (explicit keys), not return values.
"""
import os
from datetime import datetime, timedelta, timezone

import requests
from pymongo import MongoClient, UpdateOne

try:                                    # Airflow 3 / Astro Runtime 3.x
    from airflow.sdk import dag, task
except ImportError:                     # Airflow 2.x
    from airflow.decorators import dag, task

API_URL = "https://api.frankfurter.dev/v2/rates"
SOURCE = "Frankfurter API"

BASE = os.getenv("BASE_CURRENCY", "EUR")
TARGETS = os.getenv("TARGET_CURRENCIES", "USD,GBP,JPY")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:admin123@mongo:27017/?authSource=admin")
MONGO_DB = os.getenv("MONGO_DB", "currency_db")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "exchange_rates")

# Named XCom keys
RAW_KEY = "raw_exchange_rates"
TRANSFORMED_KEY = "transformed_exchange_rates"


@dag(
    dag_id="currency_exchange_etl",
    description="Extract daily FX rates from Frankfurter, transform, load into MongoDB",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "airflow", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["etl", "currency", "mongodb"],
)
def currency_exchange_etl():

    @task(task_id="extract_exchange_rates")
    def extract(ti=None):
        resp = requests.get(API_URL, params={"base": BASE, "quotes": TARGETS}, timeout=30)
        resp.raise_for_status()
        data = resp.json()          # v2 returns a flat list: [{date, base, quote, rate}, ...]
        ti.xcom_push(key=RAW_KEY, value=data)
        print(f"Extracted {len(data)} rows: {data}")

    @task(task_id="transform_exchange_rates")
    def transform(ti=None):
        raw = ti.xcom_pull(task_ids="extract_exchange_rates", key=RAW_KEY)
        if not raw:
            raise ValueError("No data received from extract task")

        retrieved_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        docs = [
            {
                "base_currency": row["base"],
                "target_currency": row["quote"],
                "exchange_rate": float(row["rate"]),
                "rate_date": row["date"],
                "source": SOURCE,
                "retrieved_at": retrieved_at,
            }
            for row in raw
            if row["quote"] != row["base"]      # drop the identity (EUR->EUR = 1) record
        ]
        ti.xcom_push(key=TRANSFORMED_KEY, value=docs)
        print(f"Transformed {len(docs)} documents: {docs}")

    @task(task_id="load_to_mongodb")
    def load(ti=None):
        docs = ti.xcom_pull(task_ids="transform_exchange_rates", key=TRANSFORMED_KEY)
        if not docs:
            raise ValueError("No transformed data received")

        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
        try:
            coll = client[MONGO_DB][MONGO_COLLECTION]
            # Upsert so re-running the DAG for the same day doesn't create duplicates
            ops = [
                UpdateOne(
                    {
                        "base_currency": d["base_currency"],
                        "target_currency": d["target_currency"],
                        "rate_date": d["rate_date"],
                    },
                    {"$set": d},
                    upsert=True,
                )
                for d in docs
            ]
            result = coll.bulk_write(ops)
            print(f"Upserted: {result.upserted_count}, modified: {result.modified_count}")
        finally:
            client.close()

    extract() >> transform() >> load()


currency_exchange_etl()
