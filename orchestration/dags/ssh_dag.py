from airflow.sdk import dag
from airflow.providers.ssh.operators.ssh import SSHOperator

# def spark_local():
#     SSHOperator(
#         task_id="run_spark",
#         ssh_conn_id="my_laptop",
#         command=(
#             "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
#             "/opt/spark/bin/spark-submit /home/linux/spark_jobs/test_job.py"
#         ),
#         cmd_timeout=None,
#     )
@dag(dag_id="spark_local", schedule=None)
def python_local():
    SSHOperator(
            task_id="run_python",
            ssh_conn_id="my_laptop",
            command="/usr/bin/python3 /home/linux/spark_jobs/python_test.py",
            cmd_timeout=None,
        )

python_local()