from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from course_shared.sensor import CREATE_SENSOR_TABLE, extract_rows, transform_rows, load_rows

KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="05_mysql_etl_taskflow",
    description="센서 데이터 ETL 및 MySQL 적재 (TaskFlow)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "mysql", "taskflow"],
)
def mysql_etl():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )

    @task(task_id="extract")
    def extract():
        return extract_rows(get_current_context())

    @task(task_id="transform")
    def transform(rows):
        return transform_rows(rows)

    @task(task_id="load")
    def load(rows):
        load_rows(rows)

    raw = extract()
    processed = transform(raw)
    load(processed)
    create_table >> raw


mysql_etl_dag = mysql_etl()
