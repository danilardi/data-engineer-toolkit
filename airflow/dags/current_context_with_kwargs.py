import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

pd.options.display.max_columns       = None
pd.options.display.expand_frame_repr = None

@dag()
def current_context_with_kwargs():
   start_task = EmptyOperator(task_id="start_task")
   end_task   = EmptyOperator(task_id="end_task")

   @task
   def print_all_context(**kwargs):
       print("=== Context ===>")
       for key, value in kwargs.items():
           print(f"{key}: {value} | Type: {type(value)}")

   @task
   def print_sample_context(**kwargs):
       print("=== logical date ==>")
       print("data interval start:", kwargs['data_interval_start'])
       print("data interval end:", kwargs['data_interval_end'])

       print("=== task instance ==>")
       print("task instance execution_date:", kwargs['ti'].start_date)
       print("task instance current_state:", kwargs['ti'].current_state())

       print("=== realtime ==>")
       print("dag_run start_date:", kwargs['dag_run'].start_date)
       print("dag_run start_task start_date:", kwargs['dag_run'].get_task_instance('start_task').start_date)

   execute_print_all_context    = print_all_context()
   execute_print_sample_context = print_sample_context()
   start_task >> execute_print_all_context >> execute_print_sample_context >> end_task

current_context_with_kwargs()
