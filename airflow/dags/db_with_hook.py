from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

@dag()
def db_with_hook():
  start_task = EmptyOperator(task_id="start_task")
  end_task   = EmptyOperator(task_id="end_task")

  @task
  def query_postgres():
      import pandas as pd
      from airflow.providers.postgres.hooks.postgres import PostgresHook

      postgres_hook = PostgresHook("postgres_dwh").get_sqlalchemy_engine()

      with postgres_hook.connect() as conn:
          df = pd.read_sql(
              sql = "SELECT * FROM customers",
              con = conn,
          )

      print(df)

  query_postgres_task = query_postgres()
  start_task >> query_postgres_task >> end_task

db_with_hook()
