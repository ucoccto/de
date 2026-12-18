"""TaskFlow | Transform 전용 DAG: JSON → CSV → Load 호출"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from course_shared.sensor import json_to_csv, required_conf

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
    dag_id="06_multi_dag_2_transform_taskflow",
    description="Transform 전용 DAG: JSON → CSV → Load 호출 (TaskFlow)",
    default_args=default_args,
    schedule=None,
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "transform", "taskflow"],
)
def multi_dag_2_transform():
    # 4. Task 정의: dag_run.conf → JSON → CSV, CSV 경로 반환
    @task(task_id="transform")
    def transform():
        context = get_current_context()
        json_path = required_conf(context, "json_path")
        return json_to_csv(json_path)

    csv_path = transform()
    trigger = TriggerDagRunOperator(
        task_id="trigger_load",
        trigger_dag_id="06_multi_dag_3_load_taskflow",
        conf={"csv_path": csv_path},
        trigger_run_id="from__{{ run_id }}",
        reset_dag_run=False,
        skip_when_already_exists=True,
        wait_for_completion=False,
    )

    # 5. 의존성 정의
    csv_path >> trigger


# 6. DAG 객체 생성
multi_dag_2_transform_dag = multi_dag_2_transform()
