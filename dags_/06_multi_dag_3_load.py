from airflow.sdk import dag

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from datetime import timedelta
import pendulum


KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 기존 _load() 콜백 함수 유지


@dag(
    dag_id="06_multi_dag_3_load",
    description="Load 전용 DAG",
    default_args=default_args,

    # Transform DAG에서 호출
    schedule=None,

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "load"],
)
def multi_dag_3_load():

    # 테이블 생성
    task_create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="mysql_default",
        sql="""
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INT AUTO_INCREMENT PRIMARY KEY,
                sensor_id VARCHAR(50),
                timestamp DATETIME,
                temperature_c FLOAT,
                temperature_f FLOAT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    # 데이터 적재
    task_load = PythonOperator(
        task_id="load",
        python_callable=_load,
    )

    # 의존성 정의
    task_create_table >> task_load


# DAG 객체 생성
multi_dag_3_load_dag = multi_dag_3_load()