"""Final project pipeline retail menggunakan Medallion Architecture."""

import hashlib
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator


# Konfigurasi
POSTGRES_CONN_ID = "postgres_dwh"
DATA_FOLDER = Path("/opt/airflow/data/raw/danilardi")
SQL_FOLDER = Path(__file__).parent / "final_project_sql"

TABLE_LIST = [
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
]


def get_file_timestamp(file_path):
    """
    Mengambil timestamp dari nama file.

    Contoh:
    orders_20260712_162246.csv
    """

    result = re.search(
        r"_(\d{8}_\d{6})\.csv$",
        file_path.name,
    )

    if result is None:
        raise ValueError(
            f"Format nama file tidak sesuai: {file_path.name}"
        )

    timestamp_text = result.group(1)

    return datetime.strptime(
        timestamp_text,
        "%Y%m%d_%H%M%S",
    )


def execute_sql_file(filename):
    """Menjalankan SQL yang disimpan pada folder final_project_sql."""

    from airflow.providers.postgres.hooks.postgres import PostgresHook

    sql_file = SQL_FOLDER / filename
    sql_query = sql_file.read_text(encoding="utf-8")

    postgres_hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    postgres_hook.run(
        sql_query,
        autocommit=False,
    )


@dag(
    dag_id="final_project_retail_pipeline",
    description="Incremental retail data pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["final-project", "retail", "medallion"],
)
def final_project_retail_pipeline():

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # =========================================================
    # 1. Membuat schema dan tabel
    # =========================================================

    @task(task_id="initialize_warehouse")
    def initialize_warehouse(**context):

        from airflow.providers.postgres.hooks.postgres import (
            PostgresHook,
        )

        execute_sql_file("01_init.sql")

        pipeline_run_id = context["run_id"]

        postgres_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        query = """
            INSERT INTO control.pipeline_runs (
                run_id,
                status
            )
            VALUES (%s, 'running')
            ON CONFLICT (run_id)
            DO UPDATE SET
                started_at = NOW(),
                finished_at = NULL,
                files_processed = 0,
                bronze_rows_loaded = 0,
                quality_issue_count = NULL,
                status = 'running',
                error_message = NULL
        """

        postgres_hook.run(
            query,
            parameters=(pipeline_run_id,),
        )

        return pipeline_run_id

    # =========================================================
    # 2. Memasukkan file baru ke Bronze
    # =========================================================

    @task(task_id="incremental_bronze_ingestion")
    def load_bronze(pipeline_run_id):

        from airflow.providers.postgres.hooks.postgres import (
            PostgresHook,
        )
        from sqlalchemy import text

        if not DATA_FOLDER.exists():
            raise FileNotFoundError(
                f"Folder data tidak ditemukan: {DATA_FOLDER}"
            )

        postgres_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        database_engine = postgres_hook.get_sqlalchemy_engine()

        total_files = 0
        total_rows = 0

        csv_files = list(DATA_FOLDER.glob("*/*.csv"))

        # Mengurutkan file berdasarkan timestamp
        csv_files.sort(
            key=lambda file: (
                get_file_timestamp(file),
                str(file),
            )
        )

        for csv_file in csv_files:

            table_name = csv_file.parent.name

            # Lewati tabel yang tidak digunakan
            if table_name not in TABLE_LIST:
                continue

            file_name = str(
                csv_file.relative_to(DATA_FOLDER)
            )

            batch_timestamp = get_file_timestamp(csv_file)

            # Checksum digunakan untuk mengenali isi file
            file_content = csv_file.read_bytes()
            checksum = hashlib.sha256(
                file_content
            ).hexdigest()

            with database_engine.begin() as connection:

                check_file_query = text("""
                    SELECT 1
                    FROM control.file_registry
                    WHERE source_file = :file_name
                      AND file_checksum = :checksum
                      AND status = 'success'
                """)

                file_exists = connection.execute(
                    check_file_query,
                    {
                        "file_name": file_name,
                        "checksum": checksum,
                    },
                ).scalar()

                # File yang sudah pernah diproses tidak dimasukkan lagi
                if file_exists:
                    print(
                        f"File sudah pernah diproses: {file_name}"
                    )
                    continue

                print(f"Memproses file: {file_name}")

                dataframe = pd.read_csv(
                    csv_file,
                    dtype=str,
                    keep_default_na=False,
                )

                # Menambahkan metadata Bronze
                dataframe["_source_file"] = file_name
                dataframe["_batch_timestamp"] = batch_timestamp
                dataframe["_ingested_at"] = (
                    datetime.now().astimezone()
                )
                dataframe["_row_number"] = range(
                    1,
                    len(dataframe) + 1,
                )

                dataframe.to_sql(
                    name=table_name,
                    con=connection,
                    schema="bronze",
                    if_exists="append",
                    index=False,
                    method="multi",
                    chunksize=1000,
                )

                insert_registry_query = text("""
                    INSERT INTO control.file_registry (
                        source_table,
                        source_file,
                        file_checksum,
                        batch_timestamp,
                        row_count,
                        status
                    )
                    VALUES (
                        :table_name,
                        :file_name,
                        :checksum,
                        :batch_timestamp,
                        :row_count,
                        'success'
                    )
                """)

                connection.execute(
                    insert_registry_query,
                    {
                        "table_name": table_name,
                        "file_name": file_name,
                        "checksum": checksum,
                        "batch_timestamp": batch_timestamp,
                        "row_count": len(dataframe),
                    },
                )

            total_files += 1
            total_rows += len(dataframe)

        update_run_query = """
            UPDATE control.pipeline_runs
            SET files_processed = %s,
                bronze_rows_loaded = %s
            WHERE run_id = %s
        """

        postgres_hook.run(
            update_run_query,
            parameters=(
                total_files,
                total_rows,
                pipeline_run_id,
            ),
        )

        result = {
            "run_id": pipeline_run_id,
            "files_processed": total_files,
            "rows_loaded": total_rows,
        }

        print(f"Hasil Bronze: {result}")

        return result

    # =========================================================
    # 3. Membersihkan data pada Silver
    # =========================================================

    @task(task_id="transform_silver")
    def transform_silver(bronze_result):

        print("Memulai transformasi Silver")

        execute_sql_file("02_silver.sql")

        print("Transformasi Silver berhasil")

        return bronze_result

    # =========================================================
    # 4. Membentuk datamart Gold
    # =========================================================

    @task(task_id="build_gold_datamart")
    def build_gold(silver_result):

        print("Memulai pembuatan datamart Gold")

        execute_sql_file("03_gold.sql")

        print("Datamart Gold berhasil dibuat")

        return silver_result

    # =========================================================
    # 5. Melakukan pemeriksaan data
    # =========================================================

    @task(task_id="data_quality_checks")
    def check_data_quality(gold_result):

        from airflow.providers.postgres.hooks.postgres import (
            PostgresHook,
        )

        postgres_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        fact_sales_count = postgres_hook.get_first(
            "SELECT COUNT(*) FROM gold.fact_sales"
        )[0]

        fact_order_count = postgres_hook.get_first(
            "SELECT COUNT(*) FROM gold.fact_order"
        )[0]

        duplicate_count = postgres_hook.get_first("""
            SELECT COUNT(*)
            FROM (
                SELECT order_item_id
                FROM gold.fact_sales
                GROUP BY order_item_id
                HAVING COUNT(*) > 1
            ) duplicate_data
        """)[0]

        orphan_count = postgres_hook.get_first("""
            SELECT COUNT(*)
            FROM gold.fact_sales sales
            LEFT JOIN gold.dim_customer customer
                ON customer.customer_key =
                   sales.customer_key
            LEFT JOIN gold.dim_product product
                ON product.product_key =
                   sales.product_key
            LEFT JOIN gold.dim_store store
                ON store.store_key =
                   sales.store_key
            WHERE customer.customer_key IS NULL
               OR product.product_key IS NULL
               OR store.store_key IS NULL
        """)[0]

        quality_issue_count = postgres_hook.get_first("""
            SELECT COUNT(*)
            FROM silver.data_quality_issues
        """)[0]

        if fact_sales_count == 0:
            raise ValueError(
                "Tabel gold.fact_sales masih kosong"
            )

        if fact_order_count == 0:
            raise ValueError(
                "Tabel gold.fact_order masih kosong"
            )

        if duplicate_count > 0:
            raise ValueError(
                "Terdapat duplicate pada fact_sales"
            )

        if orphan_count > 0:
            raise ValueError(
                "Terdapat orphan dimension pada fact_sales"
            )

        result = {
            "run_id": gold_result["run_id"],
            "files_processed": gold_result[
                "files_processed"
            ],
            "rows_loaded": gold_result["rows_loaded"],
            "fact_sales_count": fact_sales_count,
            "fact_order_count": fact_order_count,
            "quality_issue_count": (
                quality_issue_count
            ),
        }

        print(f"Hasil data quality: {result}")

        return result

    # =========================================================
    # 6. Menandai pipeline berhasil
    # =========================================================

    @task(task_id="finalize_successful_run")
    def finalize_pipeline(quality_result):

        from airflow.providers.postgres.hooks.postgres import (
            PostgresHook,
        )

        postgres_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        update_query = """
            UPDATE control.pipeline_runs
            SET finished_at = NOW(),
                quality_issue_count = %s,
                status = 'success'
            WHERE run_id = %s
        """

        postgres_hook.run(
            update_query,
            parameters=(
                quality_result["quality_issue_count"],
                quality_result["run_id"],
            ),
        )

        print("Pipeline selesai dengan status success")

        return quality_result

    # Urutan proses pipeline
    initialize_task = initialize_warehouse()
    bronze_task = load_bronze(initialize_task)
    silver_task = transform_silver(bronze_task)
    gold_task = build_gold(silver_task)
    quality_task = check_data_quality(gold_task)
    finalize_task = finalize_pipeline(quality_task)

    start >> initialize_task
    finalize_task >> end


final_project_retail_pipeline()