"""TaskFlow | Context, Jinja 템플릿 및 Macro"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context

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
    dag_id="03_basics_context_jinja_taskflow",
    description="Context, Jinja 템플릿 및 Macro (TaskFlow)",
    default_args=default_args,
    schedule="0 9 * * *",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["context", "jinja", "taskflow"],
)
def basics_context_jinja():
    # 4. Task 정의: @task.bash 반환값의 Jinja와 @task의 SDK Context
    @task.bash(task_id="jinja_used_task")
    def jinja_used():
        return (
            "echo '기준일 {{ ds | default(dag_run.start_date | ds, true) }}'; "
            "echo 'Task ID {{ ti.task_id }}'"
        )

    @task.bash(task_id="jinja_macro_task")
    def jinja_macro():
        return (
            "echo '일주일 전 {{ macros.ds_add(ds | default(dag_run.start_date | ds, true), -7) }}'; "
            "echo '난수 {{ macros.random() }}'"
        )

    @task(task_id="jinja_python_task")
    def jinja_python():
        context = get_current_context()
        ds = context.get("ds")
        if ds is None:
            ds = context["dag_run"].start_date.strftime("%Y-%m-%d")
        print(f"ds 출력: {ds}")

    # 5. Task 생성 및 실행 순서 정의
    t1 = jinja_used()
    t2 = jinja_macro()
    t3 = jinja_python()

    t1 >> t2 >> t3


# 6. DAG 객체 생성
basics_context_jinja_dag = basics_context_jinja()
