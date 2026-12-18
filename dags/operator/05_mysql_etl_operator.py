"""Operator | 센서 데이터 ETL 및 MySQL 적재"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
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
    dag_id="05_mysql_etl_operator",
    description="센서 데이터 ETL 및 MySQL 적재 (Operator)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "mysql", "operator"],
)
def mysql_etl():
    # 4. Task 정의: 업무 함수와 XCom 명시적 연결
    def _extract(**kwargs):
        return extract_rows(kwargs)

    def _transform(**kwargs):
        rows = kwargs["ti"].xcom_pull(task_ids="extract")
        return transform_rows(rows)

    def _load(**kwargs):
        rows = kwargs["ti"].xcom_pull(task_ids="transform")
        load_rows(rows)

    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )
    extract = PythonOperator(task_id="extract", python_callable=_extract)
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    load = PythonOperator(task_id="load", python_callable=_load)

    # 5. 실행 순서 정의
    create_table >> extract >> transform >> load


# 6. DAG 객체 생성
mysql_etl_dag = mysql_etl()
