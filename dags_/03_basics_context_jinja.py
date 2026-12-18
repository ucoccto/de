# 1. 모듈 가져오기
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

from datetime import timedelta
import logging
import pendulum


# 2. 전역변수 및 기본 설정
KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 3. 콜백 함수 정의
def _print(**kwargs):

    ds = kwargs.get("ds") or kwargs["dag_run"].start_date.date()

    logging.info(f"ds 출력 {ds}")


# 4. DAG 정의
@dag(
    dag_id="03_basics_context_jinja",
    description="Macro를 이용한 Context 접근 및 Jinja 표현",
    default_args=default_args,

    # 매일 오전 9시 실행
    schedule="0 9 * * *",

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["macro", "context", "jinja"],
)
def basics_context_jinja():

    # 5. Task 정의

    # Jinja를 이용한 Context 접근
    t1 = BashOperator(
        task_id="jinja_used_task",
        bash_command="""
            echo '기준일 {{ ds | default(dag_run.start_date | ds, true) }}'
            echo 'Task ID {{ ti.task_id }}'
        """,
    )

    # Macro를 이용한 날짜 연산
    t2 = BashOperator(
        task_id="jinja_macro_task",
        bash_command="""
            echo '일주일 전 {{ macros.ds_add(ds | default(dag_run.start_date | ds, true), -7) }}'
            echo '난수 {{ macros.random() }}'
        """,
    )

    # Python 콜백 함수를 통한 Context 접근
    t3 = PythonOperator(
        task_id="jinja_python_task",
        python_callable=_print,
    )

    # 6. 의존성 정의
    t1 >> t2 >> t3


# 7. DAG 객체 생성
basics_context_jinja_dag = basics_context_jinja()