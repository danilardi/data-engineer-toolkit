from glob import glob
from airflow.decorators import dag, task
import pandas as pd

DATA_SOURCE_PATH = "data/raw/danil_ardi"
TABLE_PATHS = glob[DATA_SOURCE_PATH + "/"]

@dag(
    dag_id = "final_project",
    shedule = None
)
def main():
    for table_path in TABLE_PATHS:
        table_name = table_path.split("/")[-1]
        
        @task[task_id="extract_" + table_name]
        def extract(table_path, table_name):
            file_paths = glob(table_path + "/*.csv")
            
            for file_path in file_paths: 
                # table_date = table_path.replace(".csv", "").split("_")
                # table_date = table_date[-2] + "_" + table_date[-1]

                df_tmp = pd.read_csv(file_path)
                df_tmp = 
        