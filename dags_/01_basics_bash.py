from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


# 1. 태스크 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# 2. DAG 정의
@dag(
    dag_id="01_basics_bash",
    description="Bash 명령 실행과 태스크 간 의존성 실습",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(
        2026, 6, 29, tz="Asia/Seoul"
    ),
    catchup=False,
    tags=["bash", "basic"],
)
def basics_bash():

    # 3. Task 정의
    t1 = BashOperator(
        task_id="date-print",
        bash_command="date",
    )

    t2 = BashOperator(
        task_id="sleep",
        bash_command="sleep 5",
    )

    t3 = BashOperator(
        task_id="echo-print",
        bash_command='echo "hello airflow task"',
    )

    # 4. 의존성 정의
    t1 >> t2 >> t3


# 5. DAG 객체 생성
bash_dag = basics_bash()