from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="01_basics_bash_taskflow",
    description="Bash 명령 실행 및 순차 의존성 (TaskFlow)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["bash", "basic", "taskflow"],
)
def basics_bash():
    @task.bash(task_id="date-print")
    def date_print():
        return "date"

    @task.bash(task_id="sleep")
    def sleep():
        return "sleep 5"

    @task.bash(task_id="echo-print")
    def echo_print():
        return 'echo "hello airflow task"'

    t1 = date_print()
    t2 = sleep()
    t3 = echo_print()

    t1 >> t2 >> t3


basics_bash_dag = basics_bash()
