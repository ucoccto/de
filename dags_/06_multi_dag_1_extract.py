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


# 기존 _extract() 콜백 함수 유지


@dag(
    dag_id="06_multi_dag_1_extract",
    description="Extract 전용 DAG",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "extract"],
)
def multi_dag_1_extract():

    # 데이터 추출
    task_extract = PythonOperator(
        task_id="extract",
        python_callable=_extract,
    )

    # 다음 DAG 호출
    task_trigger_transform_dag_run = TriggerDagRunOperator(
        task_id="trigger_transform",

        # 호출할 DAG ID
        trigger_dag_id="06_multi_dag_2_transform",

        # XCom에서 파일 경로 획득 후 다음 DAG에 전달
        conf={
            "json_path": "{{ ti.xcom_pull(task_ids='extract') }}"
        },

        reset_dag_run=False,

        # 다음 DAG 실행 완료를 기다리지 않음
        wait_for_completion=False,
    )

    # 의존성 정의
    task_extract >> task_trigger_transform_dag_run


# DAG 객체 생성
multi_dag_1_extract_dag = multi_dag_1_extract()