# Retail ETL Project

Local, metadata-driven retail ETL pipeline using Pandas, SQLite, SQLAlchemy and PyArrow-compatible Parquet tooling. It does not use Azure or require internet access at execution time.

## Setup

```powershell
cd Retail_ETL_Project
python -m pip install -r requirements.txt
python main.py
```

## Architecture

- **Source:** CSV files in `data/source`
- **Bronze:** Raw records plus ingestion metadata, partitioned by table/year/month/day
- **Silver:** Validated records and separate rejected records
- **Gold:** Daily sales, product, customer and store summaries
- **Audit:** `audit_log` and `pipeline_watermarks` tables in SQLite

## Execution

`main.py` generates source data when missing, initializes SQLite, reads `config/metadata.json`, processes active tables, generates Gold outputs and writes reports.

The pipeline uses full loads for dimensions and watermark-based incremental loading for orders. Reruns do not duplicate incremental rows because primary-key upsert logic deletes matching keys before inserting the new rows.

## Data Quality

The reusable validator checks missing primary keys and values, duplicates, email format, quantity, prices and dates. Invalid records are written to `data/silver/rejected/<table>/`.

## Test Scenarios

1. Delete `database/etl_database.db` and rerun for an initial full load.
2. Add or modify rows in `data/source/orders.csv` and rerun for incremental loading.
3. Rerun unchanged source data to verify no duplicate orders.
4. Rename a source file temporarily to test missing-file handling.
5. Add an invalid row to test rejection reporting.
6. Add a new active table and matching CSV without changing pipeline code.
7. Review `reports/pipeline_execution.csv` and the SQLite audit table.

## Presentation Demonstration Script

1. Open the project in VS Code and explain the Bronze, Silver and Gold folder structure.
2. Run `python main.py` and point out the Pipeline Run ID and table-level dashboard.
3. Open `reports/pipeline_execution.csv` and explain audit status, extraction, loading and rejection counts.
4. Open `reports/data_quality.csv` and identify duplicate, null and invalid records.
5. Inspect a Bronze CSV to show original plus ingestion metadata.
6. Inspect `data/silver/rejected/` to demonstrate non-silent invalid-record quarantine.
7. Run `python main.py` again; orders should extract zero records because the watermark is unchanged.
8. Add a new order or change an existing order's `ModifiedDate` in `data/source/orders.csv`, then rerun and explain the upsert.
9. Open `data/gold/daily_sales/daily_sales_summary.csv` and explain the business metrics.
10. Open SQLite and show `audit_log` and `pipeline_watermarks`.

## Azure Mapping

- Python/SQLite pipeline -> Azure Data Factory activities or Databricks notebooks
- Local Bronze/Silver/Gold folders -> ADLS Gen2 containers and partition prefixes
- SQLite audit/watermark tables -> SQL database or Delta tables

## Module Guide

- `extract.py`: metadata-driven extraction and Bronze writes
- `transform.py` / `validation.py`: Silver transformations and quality checks
- `load.py`: retries and full/upsert database loading
- `metadata_manager.py`: configuration, watermarks and SQLite initialization
- `incremental_loader.py`: maximum watermark calculation
- `audit_logger.py`: audit records
- `pipeline.py`: orchestration and Gold generation
- `report_generator.py`: CSV and chart reports
