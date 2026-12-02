from datetime import datetime
from airflow import DAG 
from airflow.sdk import TaskGroup
from airflow.providers.standard.sensors.filesystem import FileSensor
from mail_notification_msg import gmail_fail_alert
from airflow.providers.ssh.operators.ssh import SSHOperator

loading_date = '2015-02'
src_code_path = '/home/linux/Desktop/data-engineering-projects/NYC-Taxi-Data-Lake-E2E'
VENV_PYTHON = "/home/linux/Desktop/data-engineering-projects/NYC-Taxi-Data-Lake-E2E/.venv/bin/python3.12"

with DAG(
    dag_id="yellow_taxi_pipeline",
    start_date=datetime(2026,11,30),
    schedule="@monthly",
    default_args={"on_failure_callback": gmail_fail_alert},
    catchup=False,
) as dag:

    chk_parquet_arrival = FileSensor(
        task_id = 'chk_parquet_arrival',
        filepath = f'/opt/airflow/data/yellow_tripdata_{loading_date}.parquet',
        fs_conn_id = 'fs_default',
        poke_interval = 10,
        timeout = 20,
        mode="poke",
    )

    move_from_stg_to_hdfs = SSHOperator(
        task_id="move_from_stg_to_hdfs",
        ssh_conn_id="my_laptop",
        command=(
            "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
            "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
            "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
            "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
            f"/usr/bin/python3.12 {src_code_path}/src/ingestion/yellow.py "
            f"--loading_date {loading_date}"
        ),
        cmd_timeout=None,
    )


    schema_contract_check = SSHOperator(
        task_id="schema_contract_check",
        ssh_conn_id="my_laptop",
        command=(
            "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
            "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
            "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
            "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
            f"export PYSPARK_PYTHON={VENV_PYTHON} && "
            f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
            f"/opt/spark/bin/spark-submit {src_code_path}/src/schema_contract/scripts/yellow_schema_check.py "
            f"--loading_date {loading_date}"
        ),
        cmd_timeout=None,
    )

    yellow_transformation = SSHOperator(
        task_id="yellow_transformation",
        ssh_conn_id="my_laptop",
        command=(
            "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
            "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
            "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
            "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
            f"export PYSPARK_PYTHON={VENV_PYTHON} && "
            f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
            f"/opt/spark/bin/spark-submit {src_code_path}/src/transformation/yellow/yellow_transformation.py "
            f"--loading_date {loading_date}"
            ),
        cmd_timeout=None,
    )

    yellow_quality_gate = SSHOperator(
        task_id="yellow_quality_gate",
        ssh_conn_id="my_laptop",
        command=(
            "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
            "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
            "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
            "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
            f"export PYSPARK_PYTHON={VENV_PYTHON} && "
            f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
            "/opt/spark/bin/spark-submit "
            "--master local[2] "
            "--driver-memory 4g "
            "--conf spark.sql.shuffle.partitions=8 "
            f"{src_code_path}/src/quality_gate/yellow_gate.py "
            f"--loading_date {loading_date}"
        ),
        cmd_timeout=None,
    )

    with TaskGroup(group_id = 'load_dims') as load_dims:
        load_date_dim = SSHOperator(
            task_id="load_date_dim",
            ssh_conn_id="my_laptop",
            command=(
                "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
                "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
                "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
                "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
                f"export PYSPARK_PYTHON={VENV_PYTHON} && "
                f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
                f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/dims/date_dim.py "
                f"--loading_date {loading_date}"
                ),
            cmd_timeout=None,
        )

    with TaskGroup(group_id = 'load_facts') as load_facts:
        load_yellow_trip_fact = SSHOperator(
            task_id="load_yellow_trip_fact",
            ssh_conn_id="my_laptop",
            command=(
                "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
                "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
                "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
                "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
                f"export PYSPARK_PYTHON={VENV_PYTHON} && "
                f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
                f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/yellow/trip_fact.py "
                f"--loading_date {loading_date}"
                ),
            cmd_timeout=None,
        )

        load_yellow_revenue_fact = SSHOperator(
            task_id="load_yellow_revenue_fact",
            ssh_conn_id="my_laptop",
            command=(
                "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
                "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
                "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
                "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
                f"export PYSPARK_PYTHON={VENV_PYTHON} && "
                f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
                f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/yellow/revenue_fact.py "
                f"--loading_date {loading_date}"
                ),
            cmd_timeout=None,
        )

        load_yellow_zone_fact = SSHOperator(
            task_id="load_yellow_zone_fact",
            ssh_conn_id="my_laptop",
            command=(
                "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
                "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
                "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
                "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
                f"export PYSPARK_PYTHON={VENV_PYTHON} && "
                f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
                f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/yellow/zone_fact.py "
                f"--loading_date {loading_date}"
                ),
            cmd_timeout=None,
        )

        load_yellow_trip_fact >> load_yellow_revenue_fact >> load_yellow_zone_fact
        


    chk_parquet_arrival >> move_from_stg_to_hdfs >> schema_contract_check >> yellow_transformation >> yellow_quality_gate >> load_dims >>load_facts



