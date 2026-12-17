from airflow.sdk import dag

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)

from datetime import timedelta
import pendulum


KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 기존 _transform() 콜백 함수 유지


@dag(
    dag_id="06_multi_dag_2_transform",
    description="Transform 전용 DAG",
    default_args=default_args,

    # 이전 DAG에서 호출할 때 실행
    schedule=None,

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "transform"],
)
def multi_dag_2_transform():

    # 데이터 가공
    task_transform = PythonOperator(
        task_id="transform",
        python_callable=_transform,
    )

    # Load DAG 호출
    task_trigger_load_dag_run = TriggerDagRunOperator(
        task_id="trigger_load",

        trigger_dag_id="06_multi_dag_3_load",

        conf={
            "csv_path": "{{ ti.xcom_pull(task_ids='transform') }}"
        },

        reset_dag_run=False,
        wait_for_completion=False,
    )

    # 의존성 정의
    task_transform >> task_trigger_load_dag_run


# DAG 객체 생성
multi_dag_2_transform_dag = multi_dag_2_transform()