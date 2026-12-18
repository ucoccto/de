"""Operator | Bash 명령 실행 및 순차 의존성"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# 3. DAG 정의
@dag(
    dag_id="01_basics_bash_operator",
    description="Bash 명령 실행 및 순차 의존성 (Operator)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["bash", "basic", "operator"],
)
def basics_bash():
    # 4. Task 정의: BashOperator에 실행할 명령 지정
    t1 = BashOperator(task_id="date-print", bash_command="date")
    t2 = BashOperator(task_id="sleep", bash_command="sleep 5")
    t3 = BashOperator(task_id="echo-print", bash_command='echo "hello airflow task"')

    # 5. 실행 순서 정의
    t1 >> t2 >> t3


# 6. DAG 객체 생성
basics_bash_dag = basics_bash()
