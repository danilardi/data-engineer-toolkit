from airflow.models.param import Param
from airflow.decorators import dag, task

@dag(
   params = {
       "hostname"      : Param("localhost", type="string", description="Hostname database"),
       "list_table"    : Param([], type="array", description="Daftar tabel yang akan diproses"),
       "ingestion_mode": Param("incremental", enum=["full", "incremental"], description="Mode ingestion data"),
       "full_load"     : Param(False, type="boolean", description="Apakah ini full load?"),
   }
)
def run_config_parameter():
   @task
   def get_param(**kwargs):
       print(kwargs['params'])
       print(kwargs['params']['hostname'], type(kwargs['params']['hostname']))
       print(kwargs['params']['list_table'], type(kwargs['params']['list_table']))
       print(kwargs['params']['ingestion_mode'], type(kwargs['params']['ingestion_mode']))
       print(kwargs['params']['full_load'], type(kwargs['params']['full_load']))

   get_param()

run_config_parameter()
