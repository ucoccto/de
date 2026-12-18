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


# 기존 콜백 함수 유지
# _extract()
# _transform()
# _load()


# DAG 정의
@dag(
    dag_id="05_mysql_etl",
    description="ETL 수행 및 MySQL 온도 센서 데이터 적재",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "mysql"],
)
def mysql_etl():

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

    # 데이터 추출
    task_extract = PythonOperator(
        task_id="extract",
        python_callable=_extract,
    )

    # 데이터 가공
    task_transform = PythonOperator(
        task_id="transform",
        python_callable=_transform,
    )

    # 데이터 적재
    task_load = PythonOperator(
        task_id="load",
        python_callable=_load,
    )

    # 의존성 정의
    task_create_table >> task_extract >> task_transform >> task_load


# DAG 객체 생성
mysql_etl_dag = mysql_etl()