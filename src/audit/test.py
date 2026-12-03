import psycopg
from control_table import next_loading_date , update_counts , start_run , finish_run
# Connection string format: postgresql://user:password@host:port/dbname



CONN_INFO = "postgresql://airflow:airflow@localhost:5432/airflow"
connection = psycopg.connect(CONN_INFO)


x = next_loading_date(connection , 'YELLOW' , '2019-02-01')
print(x)

start_run(connection , 'XWZ1' , 'YELLOW',x)


update_counts(connection , run_id='XWZ1' , source=100 )
print("TEST")

update_counts(connection , run_id='XWZ1' , cleansed=90 , error= 10)


finish_run(conn=connection , run_id='XWZ1' , ok = True)