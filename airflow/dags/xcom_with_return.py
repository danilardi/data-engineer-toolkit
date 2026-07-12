from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

@dag()
def xcom_with_return():
   start_task = EmptyOperator(task_id="start_task")
   end_task   = EmptyOperator(task_id="end_task")

   @task
   def sender():
       return {
           "nama"  : "dibimbing",
           "divisi": "DE",
       }

   @task
   def receiver(data):
       print("DATA DARI SENDER:", data)

   sender_task   = sender()
   receiver_task = receiver(sender_task)
   start_task >> sender_task >> receiver_task >> end_task   

xcom_with_return()
