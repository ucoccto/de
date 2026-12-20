from datetime import timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from course_shared.sensor import CREATE_SENSOR_TABLE, load_csv, required_conf

KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

@dag(
    dag_id="06_multi_dag_3_load_taskflow",
    description="Load 전용 DAG: CSV → MySQL (TaskFlow)",
    default_args=default_args,
    is_paused_upon_creation=False,
    schedule=None,

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "load", "taskflow"],
)

def multi_dag_3_load():

    create_table = SQLExecuteQueryOperator(

        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )

    @task(task_id="load")

    def load():
        context = get_current_context()
        csv_path = required_conf(context, "csv_path")
        load_csv(csv_path)

    loaded = load()
    create_table >> loaded

multi_dag_3_load_dag = multi_dag_3_load()
