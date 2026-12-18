"""Operator | Load 전용 DAG: CSV → MySQL"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from course_shared.sensor import CREATE_SENSOR_TABLE, load_csv, required_conf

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
    dag_id="06_multi_dag_3_load_operator",
    description="Load 전용 DAG: CSV → MySQL (Operator)",
    default_args=default_args,
    schedule=None,
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "load", "operator"],
)
def multi_dag_3_load():
    # 4. Task 정의: CSV 경로를 dag_run.conf에서 얻어 MySQL 적재
    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )

    def _load(**kwargs):
        context = kwargs
        csv_path = required_conf(context, "csv_path")
        load_csv(csv_path)

    # 5. Task 생성 및 실행 순서 정의
    load = PythonOperator(task_id="load", python_callable=_load)
    create_table >> load


# 6. DAG 객체 생성
multi_dag_3_load_dag = multi_dag_3_load()
