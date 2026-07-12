from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.models.param import Param
from datetime import datetime

TABLE_NAME = "transactions"
URL        = "https://gist.githubusercontent.com/llagerlof/928847ece919d8549112/raw/a36e7bb9c7a16342af7b46e1bc2f4f6e3b01290d/people.csv"

@dag(
   schedule_interval = "* * * * *",
   start_date        = datetime(2025, 8, 20),
   catchup           = False,
)
def el():
   start_task = EmptyOperator(task_id="start_task")
   end_task   = EmptyOperator(task_id="end_task")

   @task
   def extract_from_csv(table_name, url, **kwargs):
       import pandas as pd
       df = pd.read_csv(url)
       print(df.head())

       # Configuration
       logical_date = kwargs['logical_date']

       # Save to staging area
       staging_filename = f"{logical_date}.parquet".replace(':', '_')
       staging_folder   = f"data/staging_area/{table_name}/raw"
       staging_path     = f"{staging_folder}/{staging_filename}"
       os.makedirs(staging_folder, exist_ok=True)

       df.to_parquet(staging_path, index=False)
       print("Data saved to staging area:", staging_path)

       return staging_path

   @task
   def load_to_postgres(table_name, staging_path, **kwargs):
       import pandas as pd
       from airflow.providers.postgres.hooks.postgres import PostgresHook

       postgres_hook = PostgresHook("postgres_dwh").get_sqlalchemy_engine()

       # Load data from staging area
       df = pd.read_parquet(staging_path)

       # Load to Postgres
       with postgres_hook.connect() as conn:
           df.to_sql(
               name      = table_name,
               con       = conn,
               if_exists = "replace",
               index     = False,
           )

       print("Successfully loaded data to Postgres:", table_name)

   # ========= Control Flow =========
   extract_task = extract_from_csv(TABLE_NAME, URL)
   load_task    = load_to_postgres(TABLE_NAME, extract_task)

   start_task >> extract_task >> load_task >> end_task

el()
