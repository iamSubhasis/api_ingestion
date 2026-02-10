# API Ingestion Pipeline (Task 2)

This project implements an incremental and idempotent API ingestion pipeline using Python and PostgreSQL.

## What this pipeline does
- Fetches hourly weather data from a public API
- Loads data into PostgreSQL
- Uses a persisted timestamp watermark for incremental ingestion
- Enforces idempotency at the database level (safe re-runs)
- Handles late updates using a small lookback window

## How to run

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python api_ingestion_pipeline/scripts/ingest_weather.py
