"""Operator | 조건 분기 및 Trigger Rule"""
# 1. 모듈 가져오기
from datetime import timedelta
import random

import pendulum
from airflow.sdk import dag, TriggerRule
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator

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
    dag_id="04_basics_branching_operator",
    description="조건 분기 및 Trigger Rule (Operator)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["branch", "trigger_rule", "operator"],
)
def basics_branching():
    # 4. Task 정의: 분기 함수는 다음에 실행할 task_id를 반환
    def _branch_cb():
        selected = random.choice(["process", "skip"])
        print(f"선택된 분기: {selected}")
        return selected

    def _process_cb():
        print("process Task 수행")

    start = EmptyOperator(task_id="start")
    branch = BranchPythonOperator(task_id="branch", python_callable=_branch_cb)
    process = PythonOperator(task_id="process", python_callable=_process_cb)
    skip = EmptyOperator(task_id="skip")
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 5. 의존성 정의: 선택하지 않은 분기는 skipped
    start >> branch
    branch >> [process, skip] >> end


# 6. DAG 객체 생성
basics_branching_dag = basics_branching()
