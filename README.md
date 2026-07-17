# dbt DuckDB Toy Project

This project is a small, hands-on dbt + DuckDB learning workspace for exploring modern data transformation patterns. It is designed mainly for self-study and experimentation with dbt modeling, seed data, layered transformations, and basic testing.

## Project purpose

The project draws inspiration from the dbt Jaffle Shop example and the DuckDB + dbt guide by Egzon Baruti. It uses a simple e-commerce-style dataset to demonstrate:

- dbt project structure and configuration
- DuckDB as the warehouse engine
- bronze, silver, and gold modeling layers
- seed data loading from CSV files
- basic dbt tests and model materialization

## Project structure

- models/bronze: initial staging layer for source-like data
- models/silver: cleaned and enriched customer models
- models/gold: aggregated reporting models
- seeds/ecom: customer and order seed data
- seeds/products: product catalog seed data
- seeds/regions: region mapping seed data

## Current models

- bronze_customers: loads customer data from the raw seed source
- silver_customers: creates a curated customer model with a customer_type classification based on signup date
- gold_customer_summary: produces an aggregated customer summary for reporting

## Getting started

If you have dbt and DuckDB set up, you can run:

```bash
dbt deps
dbt seed
dbt run
dbt test
```

## Notes

This repository is intentionally lightweight and focused on learning. It is a good place to experiment with:

- adding new models
- creating additional tests
- introducing new seed files
- refining the bronze/silver/gold layering approach

## Resources

- dbt documentation: https://docs.getdbt.com/docs/introduction
- dbt Discourse: https://discourse.getdbt.com/
- DuckDB documentation: https://duckdb.org/docs/
- Jaffle Shop example: https://github.com/dbt-labs/jaffle-shop/tree/main
- Getting started with DuckDB and dbt: https://medium.com/@egzonbaruti/getting-started-with-duckdb-and-dbt-a-simple-guide-to-modern-data-transformation-f7c6093a3693
