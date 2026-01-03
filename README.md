# Vantage API ETL Pipeline (Airflow)

This repository contains an Apache Airflow ETL pipeline that ingests market data from the Vantage (Alpha Vantage) API and loads it into a downstream storage layer for analytics.

## What this pipeline does
- Extracts stock and market time-series data via REST API
- Transforms and normalizes API responses into tabular format
- Loads processed data for analytics and reporting use cases

## Pipeline Type
**ETL (Extract → Transform → Load)**  
Transformations are performed in Python before loading into the target system.

## Tech Stack
- Python
- Apache Airflow
- Alpha Vantage / Vantage API
- REST APIs
- CSV / Database / Warehouse (depending on configuration)

## How to run
1. Place `vantage_api_etl.py` into your Airflow `dags/` directory
2. Configure the API key using environment variables or Airflow Variables
3. Trigger the DAG from the Airflow UI

## Notes on Secrets
API keys and credentials are not committed to this repository and must be managed externally.
