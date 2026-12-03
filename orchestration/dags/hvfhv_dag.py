from datetime import date, datetime

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.sdk import TaskGroup
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from mail_notification_msg import gmail_fail_alert
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.audit.control_table import ControlTablePkg


PIPELINE_NAME = "FHVHV_PIPELINE"
FIRST_MONTH = date(2019, 2, 1)   # first month to ever load (replaces the hard-coded loading_date)
TIMEOUT_HOURS = 3                # ~1.5 x your average run time, adjust

src_code_path = '/home/linux/Desktop/data-engineering-projects/NYC-Taxi-Data-Lake-E2E'
VENV_PYTHON = "/home/linux/Desktop/data-engineering-projects/NYC-Taxi-Data-Lake-E2E/.venv/bin/python3.12"

# Values decided at runtime by the start_run task and by Airflow (Jinja, rendered per run)
LOADING_DATE = "{{ ti.xcom_pull(task_ids='start_run') }}"   # e.g. 2015-02
RUN_ID = "'{{ run_id }}'"                                   # quoted: run_id contains ':' and '+'

ENV_BASE = (
    "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 && "
    "export HADOOP_HOME=/home/linux/hadoop-3.5.0 && "
    "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop && "
    "export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin && "
)
ENV_SPARK = (
    ENV_BASE
    + f"export PYSPARK_PYTHON={VENV_PYTHON} && "
    + f"export PYSPARK_DRIVER_PYTHON={VENV_PYTHON} && "
)

control = ControlTablePkg()




def start_run(**context):
    run_id = context["run_id"]
    
    try:
        control.handle_existing_started(PIPELINE_NAME, run_id, TIMEOUT_HOURS)
    except RuntimeError as e:
        raise AirflowFailException(str(e))
    loading_date = control.next_loading_date(PIPELINE_NAME, FIRST_MONTH)
    control.start_run(run_id, PIPELINE_NAME, loading_date)
    return loading_date.strftime("%Y-%m")   # XCom -> '2015-02'


def mark_success(**context):
    status = control.finish_run( context["run_id"], ok=True)



def mark_failed(**context):
    control.finish_run(context["run_id"], ok=False)
    

with DAG(
    dag_id="fhvhv_taxi_pipeline",
    start_date=datetime(2026, 11, 30),
    schedule="@monthly",
    default_args={"on_failure_callback": gmail_fail_alert},
    catchup=False,
    max_active_runs=1,
) as dag:

    # --- control table: first task ---
    start = PythonOperator(
        task_id="start_run",
        python_callable=start_run,
    )

    chk_parquet_arrival = FileSensor(
        task_id='chk_parquet_arrival',
        filepath=f'/opt/airflow/data/fhvhv_tripdata_{LOADING_DATE}.parquet',
        fs_conn_id='fs_default',
        poke_interval=10,
        timeout=20,
        mode="poke",
    )

    move_from_stg_to_hdfs = SSHOperator(
        task_id="move_from_stg_to_hdfs",
        ssh_conn_id="my_laptop",
        command=(
            ENV_BASE
            + f"{VENV_PYTHON} {src_code_path}/src/ingestion/fhvhv.py "
            f"--loading_date {LOADING_DATE} --run_id {RUN_ID}"   # reports source_count
        ),
        cmd_timeout=None,
    )

    schema_contract_check = SSHOperator(
        task_id="schema_contract_check",
        ssh_conn_id="my_laptop",
        command=(
            ENV_SPARK
            + f"/opt/spark/bin/spark-submit {src_code_path}/src/schema_contract/scripts/fhvhv_schema_check.py "
            f"--loading_date {LOADING_DATE}"
        ),
        cmd_timeout=None,
    )

    fhvhv_transformation = SSHOperator(
        task_id="fhvhv_transformation",
        ssh_conn_id="my_laptop",
        command=(
            ENV_SPARK
            + f"/opt/spark/bin/spark-submit {src_code_path}/src/transformation/fhvhv/fhvhv_transformation.py "
            f"--loading_date {LOADING_DATE} --run_id {RUN_ID}"   # reports cleansed + error counts
        ),
        cmd_timeout=None,
    )

    fhvhv_quality_gate = SSHOperator(
        task_id="fhvhv_quality_gate",
        ssh_conn_id="my_laptop",
        command=(
            ENV_SPARK
            + "/opt/spark/bin/spark-submit "
            "--master local[2] "
            "--driver-memory 4g "
            "--conf spark.sql.shuffle.partitions=8 "
            f"{src_code_path}/src/quality_gate/fhvhv_gate.py "
            f"--loading_date {LOADING_DATE}"
        ),
        cmd_timeout=None,
    )

    with TaskGroup(group_id='load_dims') as load_dims:
        load_date_dim = SSHOperator(
            task_id="load_date_dim",
            ssh_conn_id="my_laptop",
            command=(
                ENV_SPARK
                + f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/dims/date_dim.py "
                f"--loading_date {LOADING_DATE}"
            ),
            cmd_timeout=None,
        )

    with TaskGroup(group_id='load_facts') as load_facts:
        load_fhvhv_trip_fact = SSHOperator(
            task_id="load_fhvhv_trip_fact",
            ssh_conn_id="my_laptop",
            command=(
                ENV_SPARK
                + f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/fhvhv/trip_fact.py "
                f"--loading_date {LOADING_DATE}"
            ),
            cmd_timeout=None,
        )

        load_fhvhv_revenue_fact = SSHOperator(
            task_id="load_fhvhv_revenue_fact",
            ssh_conn_id="my_laptop",
            command=(
                ENV_SPARK
                + f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/fhvhv/revenue_fact.py "
                f"--loading_date {LOADING_DATE}"
            ),
            cmd_timeout=None,
        )

        load_fhvhv_zone_fact = SSHOperator(
            task_id="load_fhvhv_zone_fact",
            ssh_conn_id="my_laptop",
            command=(
                ENV_SPARK
                + f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/fhvhv/zone_fact.py "
                f"--loading_date {LOADING_DATE}"
            ),
            cmd_timeout=None,
        )
        load_fhvhv_hvfhv_fact = SSHOperator(
                    task_id="load_fhvhv_hvfhv_fact",
                    ssh_conn_id="my_laptop",
                    command=(
                        ENV_SPARK
                        + f"/opt/spark/bin/spark-submit {src_code_path}/src/loading/facts/fhvhv/hvfhv_fact.py "
                        f"--loading_date {LOADING_DATE}"
                    ),
                    cmd_timeout=None,
        )

        load_fhvhv_trip_fact >> load_fhvhv_revenue_fact >> load_fhvhv_zone_fact >> load_fhvhv_hvfhv_fact

    # --- control table: last tasks ---
    t_success = PythonOperator(
        task_id="mark_success",
        python_callable=mark_success,
        trigger_rule="all_success",
    )

    t_failed = PythonOperator(
        task_id="mark_failed",
        python_callable=mark_failed,
        trigger_rule="one_failed",
    )

    (
        start
        >> chk_parquet_arrival
        >> move_from_stg_to_hdfs
        >> schema_contract_check
        >> fhvhv_transformation
        >> fhvhv_quality_gate
        >> load_dims
        >> load_facts
        >> t_success
    )

    # one_failed: fires if ANY of these failed, so a crash anywhere closes the row as 'failed'
    [
        chk_parquet_arrival,
        move_from_stg_to_hdfs,
        schema_contract_check,
        fhvhv_transformation,
        fhvhv_quality_gate,
        load_dims,
        load_facts,
    ] >> t_failed