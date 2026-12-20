from datetime import timedelta
import random

import pendulum
from airflow.sdk import dag, task, TriggerRule
from airflow.providers.standard.operators.empty import EmptyOperator

KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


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

    branch = choose_branch()
    process = run_process()

    start >> branch
    branch >> [process, skip] >> end


basics_branching_dag = basics_branching()
