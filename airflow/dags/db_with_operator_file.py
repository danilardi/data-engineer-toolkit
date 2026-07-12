from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag()
def db_with_operator_file():
    start_task = EmptyOperator(task_id="start_task")
    end_task   = EmptyOperator(task_id="end_task")

    query_postgres = SQLExecuteQueryOperator(
        task_id = "query_postgres",
        conn_id = "postgres_dwh",
        sql     = "resources/db-with-operator/postgres.sql"
    )

    start_task >> query_postgres >> end_task

db_with_operator_file()


