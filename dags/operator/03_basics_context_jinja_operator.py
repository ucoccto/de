"""Operator | Context, Jinja 템플릿 및 Macro"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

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
    dag_id="03_basics_context_jinja_operator",
    description="Context, Jinja 템플릿 및 Macro (Operator)",
    default_args=default_args,
    schedule="0 9 * * *",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["context", "jinja", "operator"],
)
def basics_context_jinja():
    # 4. Task 정의: Jinja, Macro, Python Context
    def _print_cb(**kwargs):
        ds = kwargs.get("ds")
        if ds is None:
            ds = kwargs["dag_run"].start_date.strftime("%Y-%m-%d")
        print(f"ds 출력: {ds}")

    t1 = BashOperator(
        task_id="jinja_used_task",
        bash_command=(
            "echo '기준일 {{ ds | default(dag_run.start_date | ds, true) }}'; "
            "echo 'Task ID {{ ti.task_id }}'"
        ),
    )
    t2 = BashOperator(
        task_id="jinja_macro_task",
        bash_command=(
            "echo '일주일 전 {{ macros.ds_add(ds | default(dag_run.start_date | ds, true), -7) }}'; "
            "echo '난수 {{ macros.random() }}'"
        ),
    )
    t3 = PythonOperator(task_id="jinja_python_task", python_callable=_print_cb)

    # 5. 실행 순서 정의
    t1 >> t2 >> t3


# 6. DAG 객체 생성
basics_context_jinja_dag = basics_context_jinja()
