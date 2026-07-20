# dbt DuckDB Toy Project

This project is a small, hands-on dbt + DuckDB e-commerce pipeline. Airflow
generates a batch of orders, dbt loads the latest seed data into DuckDB, and
dbt models transform it through bronze, silver, and gold layers for reporting.

## Project purpose

The project draws inspiration from the dbt Jaffle Shop example and the DuckDB +
dbt guide by Egzon Baruti. It demonstrates:

- dbt project structure and configuration
- DuckDB as the warehouse engine
- bronze, silver, and gold modeling layers
- seed data loading from CSV files
- Airflow orchestration for scheduled dbt runs
- basic dbt tests and model materialization

## Pipeline flow

```text
raw_customers.csv + generated raw_orders.csv
                    |
                    v
                 dbt seed
                    |
                    v
bronze customers/orders -> silver customers/orders -> gold customer summary
```

The gold model reports one row per customer with order count, total spend, and
the most recent order ingestion timestamp.

## Recent pipeline features

- Scheduled Airflow DAG with an explicit dependency chain:
  `generate_random_orders -> seed_dbt_data -> run_dbt_models`
- Runtime generation of 100 random orders per run, written atomically to
  `seeds/ecom/raw_orders.csv` before dbt runs.
- Separate dbt seed and model tasks, so models never run against a partially
  written order file.
- One active DAG run at a time, preventing overlapping runs from replacing the
  generated CSV while it is being seeded.
- Configurable schedule through `DBT_DUCKDB_TOY_SCHEDULE`; the local default
  is every minute.
- Incremental bronze and silver order models and a gold customer summary model.

## Project structure

- models/bronze: customer and order staging models
- models/silver: curated customer and order models
- models/gold: aggregated customer reporting model
- seeds/ecom: customer and order seed data
- seeds/products: product catalog seed data
- seeds/regions: region mapping seed data

## Current models

- bronze_customers / bronze_orders: transforms raw seed data into the bronze layer
- silver_customers / silver_orders: creates curated, query-ready records
- gold_customer_summary: aggregates order count, total spend, and latest order
  ingestion time by customer

## Getting started

If you have dbt and DuckDB set up, you can run:

```bash
dbt deps
dbt seed
dbt run
dbt test
```

## Scheduled Airflow run

The `dbt_duckdb_toy_daily` DAG runs every minute by default for local
development. Each run has an explicit dependency chain:

```text
generate_random_orders -> seed_dbt_data -> run_dbt_models
```

`generate_random_orders` atomically replaces `seeds/ecom/raw_orders.csv` with
100 new rows before `dbt seed` runs. The seed task finishes before any dbt
model is run. Set `DBT_DUCKDB_TOY_SCHEDULE` to a valid Airflow cron expression
to change the cadence (for example, `0 6 * * *` for 06:00 UTC daily).

Start Airflow with the project-local home so the scheduler uses this project's
configuration and metadata database:

```bash
export AIRFLOW_HOME="$(pwd)/airflow"
.venv/bin/airflow scheduler
```

## Resources

- dbt documentation: https://docs.getdbt.com/docs/introduction
- dbt Discourse: https://discourse.getdbt.com/
- DuckDB documentation: https://duckdb.org/docs/
- Jaffle Shop example: https://github.com/dbt-labs/jaffle-shop/tree/main
- Getting started with DuckDB and dbt: https://medium.com/@egzonbaruti/getting-started-with-duckdb-and-dbt-a-simple-guide-to-modern-data-transformation-f7c6093a3693

## Recommended next steps

1. Choose a production-appropriate schedule and retention policy. The current
   one-minute local schedule grows the incremental order history rapidly.
2. Add order-level dbt tests for unique/non-null order IDs, customer
   relationships, valid timestamps, and `order_total = subtotal + tax_paid`.
3. Define whether `raw_orders.csv` is a rolling snapshot or an append-only
   event feed, then align the bronze/silver incremental strategy to that
   contract.
4. Add retry/locking guidance for DuckDB writers; a notebook or another local
   process can hold a conflicting database lock.
5. Move machine-specific paths and runtime artifacts out of version control;
   use environment-based configuration and add CI checks for `dbt parse`,
   `dbt build`, and DAG imports.
