"""TaskFlow | 조건 분기 및 Trigger Rule"""
# 1. 모듈 가져오기
from datetime import timedelta
import random

import pendulum
from airflow.sdk import dag, task, TriggerRule
from airflow.providers.standard.operators.empty import EmptyOperator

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
    dag_id="04_basics_branching_taskflow",
    description="조건 분기 및 Trigger Rule (TaskFlow)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["branch", "trigger_rule", "taskflow"],
)
def basics_branching():
    # 4. Task 정의: 분기는 @task.branch, 빈 작업은 EmptyOperator
    @task.branch(task_id="branch")
    def choose_branch():
        selected = random.choice(["process", "skip"])
        print(f"선택된 분기: {selected}")
        return selected

    @task(task_id="process")
    def run_process():
        print("process Task 수행")

    start = EmptyOperator(task_id="start")
    skip = EmptyOperator(task_id="skip")
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 5. Task 생성 및 의존성 정의: Operator와 혼합 사용
    branch = choose_branch()
    process = run_process()

    start >> branch
    branch >> [process, skip] >> end


# 6. DAG 객체 생성
basics_branching_dag = basics_branching()
