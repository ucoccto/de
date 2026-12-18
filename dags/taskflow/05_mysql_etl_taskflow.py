"""TaskFlow | 센서 데이터 ETL 및 MySQL 적재"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from course_shared.sensor import CREATE_SENSOR_TABLE, extract_rows, transform_rows, load_rows

# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 3. DAG 정의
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
    # 4. Task 정의: SQL은 전용 Operator, Python은 @task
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

    # 5. Task 생성 및 데이터 흐름 정의
    raw = extract()
    processed = transform(raw)
    load(processed)
    create_table >> raw


# 6. DAG 객체 생성
mysql_etl_dag = mysql_etl()
