"""Operator | Extract 전용 DAG: JSON 저장 후 Transform 호출"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from course_shared.sensor import extract_rows, save_json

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
    dag_id="06_multi_dag_1_extract_operator",
    description="Extract 전용 DAG: JSON 저장 후 Transform 호출 (Operator)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "extract", "operator"],
)
def multi_dag_1_extract():
    # 4. Task 정의: JSON 파일은 공유 저장소에 쓰고 경로만 반환
    def _extract(**kwargs):
        context = kwargs
        return save_json(extract_rows(context), context)

    extract = PythonOperator(task_id="extract", python_callable=_extract)
    trigger = TriggerDagRunOperator(
        task_id="trigger_transform",
        trigger_dag_id="06_multi_dag_2_transform_operator",
        conf={"json_path": "{{ ti.xcom_pull(task_ids='extract') }}"},
        trigger_run_id="from__{{ run_id }}",
        reset_dag_run=False,
        skip_when_already_exists=True,
        wait_for_completion=False,
    )

    # 5. 의존성 정의: 다음 DAG는 conf로 경로를 전달받음
    extract >> trigger


# 6. DAG 객체 생성
multi_dag_1_extract_dag = multi_dag_1_extract()
