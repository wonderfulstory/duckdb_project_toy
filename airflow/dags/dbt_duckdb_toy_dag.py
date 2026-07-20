from __future__ import annotations

import os
import csv
import random
import tempfile
import uuid
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

PROJECT_DIR = "/Users/lelandzeng/projects/dbt_duckdb_projects/duckdb_project_toy"
RAW_CUSTOMERS_FILE = os.path.join(PROJECT_DIR, "seeds", "ecom", "raw_customers.csv")
RAW_ORDERS_FILE = os.path.join(PROJECT_DIR, "seeds", "ecom", "raw_orders.csv")
NUM_ORDERS_PER_RUN = 100
REUSE_EXISTING_ORDER_RATE = 0.25
STORE_IDS = [
    "4b6c2304-2b9e-41e4-942a-cf11a1819378",
    "a1e1a3f0-9b6c-4d3b-a6b8-1e2c3f4d5b6a",
    "b2c2d4e6-7f8a-4b9c-9d0e-1f2a3b4c5d6e",
    "c3d3e5f7-8a9b-4c0d-1e2f-3a4b5c6d7e8f",
]
DBT_BIN = os.path.join(PROJECT_DIR, ".venv", "bin", "dbt")
DBT_PROFILES_DIR = os.path.join(PROJECT_DIR, "airflow", ".dbt")

# The default keeps the existing one-minute development cadence, while allowing
# a deployment to choose another valid Airflow cron expression without editing
# the DAG. max_active_runs=1 prevents one run from replacing the CSV while a
# previous run is still seeding it.
SCHEDULE = os.environ.get("DBT_DUCKDB_TOY_SCHEDULE", "* * * * *")


def dbt_command(command: str) -> str:
    """Build a command that always uses this project's dbt environment."""
    return (
        "set -euo pipefail\n"
        f'cd "{PROJECT_DIR}"\n'
        f'"{DBT_BIN}" {command} --profiles-dir "{DBT_PROFILES_DIR}"'
    )


def generate_random_orders() -> None:
    # Read valid customer ids from the raw customers seed file.
    customer_ids: list[str] = []
    with open(RAW_CUSTOMERS_FILE, "r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        customer_ids = [row["id"] for row in reader if row.get("id")]

    if not customer_ids:
        raise RuntimeError("No customer IDs found in raw_customers.csv")

    existing_order_ids: list[str] = []
    if os.path.exists(RAW_ORDERS_FILE):
        with open(RAW_ORDERS_FILE, "r", encoding="utf-8") as infile:
            reader = csv.DictReader(infile)
            existing_order_ids = list({row["order_id"] for row in reader if row.get("order_id")})

    now = datetime.now()
    order_rows: list[dict[str, str]] = []
    reused_order_count = min(
        len(existing_order_ids), int(NUM_ORDERS_PER_RUN * REUSE_EXISTING_ORDER_RATE)
    )
    order_ids = random.sample(existing_order_ids, reused_order_count)
    order_ids.extend(str(uuid.uuid4()) for _ in range(NUM_ORDERS_PER_RUN - reused_order_count))
    random.shuffle(order_ids)

    for order_id in order_ids:

        customer_id = random.choice(customer_ids)
        ordered_at = (now - timedelta(minutes=random.randint(0, 60))).isoformat(timespec="seconds")
        store_id = random.choice(STORE_IDS)
        subtotal = random.choice([400, 500, 600, 700, 900, 1100, 1200, 1500, 1700, 1800, 2000, 2200, 2400])
        tax_paid = int(round(subtotal * 0.06))
        order_total = subtotal + tax_paid
        inserted_at = now.isoformat(timespec="seconds")

        order_rows.append({
            "order_id": order_id,
            "customer_id": customer_id,
            "ordered_at": ordered_at,
            "store_id": store_id,
            "subtotal": str(subtotal),
            "tax_paid": str(tax_paid),
            "order_total": str(order_total),
            "inserted_at": inserted_at,
        })

    # Write beside the destination and replace it only after the complete CSV is
    # flushed. This guarantees dbt seed sees either the old valid file or the
    # new valid file, never a partially-written one.
    temp_file_name = ""
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=os.path.dirname(RAW_ORDERS_FILE),
            prefix=".raw_orders.",
            suffix=".csv",
            delete=False,
        ) as outfile:
            temp_file_name = outfile.name
            fieldnames = [
                "order_id",
                "customer_id",
                "ordered_at",
                "store_id",
                "subtotal",
                "tax_paid",
                "order_total",
                "inserted_at",
            ]
            writer = csv.DictWriter(outfile, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            writer.writerows(order_rows)
            outfile.flush()
            os.fsync(outfile.fileno())
        os.replace(temp_file_name, RAW_ORDERS_FILE)
    finally:
        if temp_file_name and os.path.exists(temp_file_name):
            os.unlink(temp_file_name)


with DAG(
    dag_id="dbt_duckdb_toy_daily",
    start_date=datetime(2024, 1, 1),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["dbt", "duckdb", "toy"],
) as dag:
    generate_orders = PythonOperator(
        task_id="generate_random_orders",
        python_callable=generate_random_orders,
    )

    seed_dbt = BashOperator(
        task_id="seed_dbt_data",
        bash_command=dbt_command("seed"),
    )

    run_dbt = BashOperator(
        task_id="run_dbt_models",
        bash_command=dbt_command("run"),
    )

    generate_orders >> seed_dbt >> run_dbt
