"""Incremental retail ELT pipeline using Bronze, Silver, and Gold layers."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator


DWH_CONNECTION_ID = "postgres_dwh"
RAW_DATA_PATH = Path("/opt/airflow/data/raw/danilardi")
SQL_PATH = Path(__file__).parent / "final_project_sql"
SUPPORTED_TABLES = {
    "categories",
    "customers",
    "products",
    "stores",
    "suppliers",
    "product_suppliers",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "loyalty_points",
}


def _batch_timestamp(file_path: Path) -> datetime:
    match = re.search(r"_(\d{8}_\d{6})\.csv$", file_path.name)
    if not match:
        raise ValueError(f"Filename does not contain a valid batch timestamp: {file_path.name}")
    return datetime.strptime(match.group(1), "%Y%m%d_%H%M%S")


def _run_sql(filename: str) -> None:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    sql = (SQL_PATH / filename).read_text(encoding="utf-8")
    PostgresHook(postgres_conn_id=DWH_CONNECTION_ID).run(sql, autocommit=False)


@dag(
    dag_id="retail_medallion_pipeline",
    description="Incremental CSV to PostgreSQL retail medallion pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["final-project", "incremental", "medallion", "retail"],
)
def retail_medallion_pipeline():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task(task_id="initialize_warehouse")
    def initialize_warehouse(**context):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        _run_sql("01_init.sql")
        run_id = context["run_id"]
        PostgresHook(postgres_conn_id=DWH_CONNECTION_ID).run(
            """
            INSERT INTO control.pipeline_runs (run_id, status)
            VALUES (%s, 'running')
            ON CONFLICT (run_id) DO UPDATE SET
                started_at=NOW(), finished_at=NULL, files_processed=0,
                bronze_rows_loaded=0, quality_issue_count=NULL,
                status='running', error_message=NULL
            """,
            parameters=(run_id,),
        )
        return run_id

    @task(task_id="incremental_bronze_ingestion")
    def ingest_pending_files(run_id: str):
        """Append only unseen files to Bronze and register them atomically."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from sqlalchemy import text

        if not RAW_DATA_PATH.exists():
            raise FileNotFoundError(f"Raw data directory was not found: {RAW_DATA_PATH}")

        hook = PostgresHook(postgres_conn_id=DWH_CONNECTION_ID)
        engine = hook.get_sqlalchemy_engine()
        files_processed = 0
        rows_loaded = 0

        csv_files = sorted(RAW_DATA_PATH.glob("*/*.csv"), key=lambda p: (_batch_timestamp(p), str(p)))
        for file_path in csv_files:
            source_table = file_path.parent.name
            if source_table not in SUPPORTED_TABLES:
                continue

            checksum = hashlib.sha256(file_path.read_bytes()).hexdigest()
            source_file = str(file_path.relative_to(RAW_DATA_PATH))
            batch_timestamp = _batch_timestamp(file_path)

            with engine.begin() as connection:
                exists = connection.execute(
                    text("""
                        SELECT 1 FROM control.file_registry
                        WHERE source_file=:source_file AND file_checksum=:checksum
                          AND status='success'
                    """),
                    {"source_file": source_file, "checksum": checksum},
                ).scalar()
                if exists:
                    continue

                frame = pd.read_csv(file_path, dtype=str, keep_default_na=False)
                frame["_source_file"] = source_file
                frame["_batch_timestamp"] = batch_timestamp
                frame["_ingested_at"] = datetime.now().astimezone()
                frame["_row_number"] = range(1, len(frame) + 1)
                frame.to_sql(
                    source_table,
                    connection,
                    schema="bronze",
                    if_exists="append",
                    index=False,
                    method="multi",
                    chunksize=1000,
                )
                connection.execute(
                    text("""
                        INSERT INTO control.file_registry
                            (source_table, source_file, file_checksum, batch_timestamp, row_count, status)
                        VALUES (:source_table, :source_file, :checksum, :batch_timestamp, :row_count, 'success')
                    """),
                    {
                        "source_table": source_table,
                        "source_file": source_file,
                        "checksum": checksum,
                        "batch_timestamp": batch_timestamp,
                        "row_count": len(frame),
                    },
                )
            files_processed += 1
            rows_loaded += len(frame)

        hook.run(
            """
            UPDATE control.pipeline_runs
            SET files_processed=%s, bronze_rows_loaded=%s
            WHERE run_id=%s
            """,
            parameters=(files_processed, rows_loaded, run_id),
        )
        return {"run_id": run_id, "files_processed": files_processed, "rows_loaded": rows_loaded}

    @task(task_id="transform_silver")
    def transform_silver(ingestion_result: dict):
        _run_sql("02_silver.sql")
        return ingestion_result

    @task(task_id="build_gold_datamart")
    def build_gold(ingestion_result: dict):
        _run_sql("03_gold.sql")
        return ingestion_result

    @task(task_id="data_quality_checks")
    def data_quality_checks(ingestion_result: dict):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=DWH_CONNECTION_ID)
        checks = {
            "fact_sales_has_rows": "SELECT COUNT(*) FROM gold.fact_sales",
            "fact_order_has_rows": "SELECT COUNT(*) FROM gold.fact_order",
            "duplicate_order_items": "SELECT COUNT(*) FROM (SELECT order_item_id FROM gold.fact_sales GROUP BY 1 HAVING COUNT(*) > 1) x",
            "orphan_sales_dimensions": """
                SELECT COUNT(*) FROM gold.fact_sales f
                LEFT JOIN gold.dim_customer c USING(customer_key)
                LEFT JOIN gold.dim_product p USING(product_key)
                LEFT JOIN gold.dim_store s USING(store_key)
                WHERE c.customer_key IS NULL OR p.product_key IS NULL OR s.store_key IS NULL
            """,
        }
        values = {name: hook.get_first(sql)[0] for name, sql in checks.items()}
        if values["fact_sales_has_rows"] == 0 or values["fact_order_has_rows"] == 0:
            raise ValueError(f"Gold datamart is empty: {values}")
        if values["duplicate_order_items"] > 0 or values["orphan_sales_dimensions"] > 0:
            raise ValueError(f"Gold integrity check failed: {values}")

        issue_count = hook.get_first("SELECT COUNT(*) FROM silver.data_quality_issues")[0]
        values["quality_issues_documented"] = issue_count
        values.update(ingestion_result)
        return values

    @task(task_id="finalize_successful_run")
    def finalize_run(metrics: dict):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        PostgresHook(postgres_conn_id=DWH_CONNECTION_ID).run(
            """
            UPDATE control.pipeline_runs
            SET finished_at=NOW(), quality_issue_count=%s, status='success'
            WHERE run_id=%s
            """,
            parameters=(metrics["quality_issues_documented"], metrics["run_id"]),
        )
        return metrics

    initialized = initialize_warehouse()
    bronze_result = ingest_pending_files(initialized)
    silver_result = transform_silver(bronze_result)
    gold_result = build_gold(silver_result)
    quality_metrics = data_quality_checks(gold_result)
    finalized = finalize_run(quality_metrics)

    start >> initialized
    finalized >> end


retail_medallion_pipeline()
