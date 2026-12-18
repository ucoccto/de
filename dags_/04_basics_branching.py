# 1. 모듈 가져오기
from airflow.sdk import dag, TriggerRule

from airflow.providers.standard.operators.python import (
    PythonOperator,
    BranchPythonOperator,
)

from airflow.providers.standard.operators.empty import EmptyOperator

from datetime import timedelta
import logging
import pendulum
import random


# 2. 전역변수 및 기본 설정
KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 3. 콜백 함수 정의
def _branch_cb(**kwargs):

    # 조건에 따라 다음에 실행할 task_id 반환
    if random.choice([True, False]):

        logging.info("process 분기")

        return "process"

    else:

        logging.info("skip 분기")

        return "skip"


def _process_cb(**kwargs):

    logging.info("process Task 수행")


# 4. DAG 정의
@dag(
    dag_id="04_basics_branching",
    description="분기 처리 및 선택적 Task 실행",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["branch", "trigger_rule"],
)
def basics_branching():

    # 5. Task 정의

    task_start = EmptyOperator(
        task_id="start",
    )

    task_branch = BranchPythonOperator(
        task_id="branch",
        python_callable=_branch_cb,
    )

    task_process = PythonOperator(
        task_id="process",
        python_callable=_process_cb,
    )

    task_skip = EmptyOperator(
        task_id="skip",
    )

    # 실패한 Task가 없고 최소 하나가 성공한 경우 실행
    task_end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 6. 의존성 정의
    task_start >> task_branch

    task_branch >> task_process >> task_end
    task_branch >> task_skip >> task_end


# 7. DAG 객체 생성
basics_branching_dag = basics_branching()