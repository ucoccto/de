from datetime import timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from course_shared.sensor import json_to_csv, required_conf

KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

@dag(

    dag_id="06_multi_dag_2_transform_taskflow",

    description="Transform 전용 DAG: JSON → CSV → Load 호출 (TaskFlow)",
    default_args=default_args,
    is_paused_upon_creation=False,
    schedule=None,

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "transform", "taskflow"],
)

def multi_dag_2_transform():

    @task(task_id="transform")

    def transform():
        context = get_current_context()

        json_path = required_conf(context, "json_path")
        return json_to_csv(json_path)

    csv_path = transform()

    trigger = TriggerDagRunOperator(
        task_id="trigger_load",

        trigger_dag_id="06_multi_dag_3_load_taskflow",
        conf={"csv_path": csv_path},
        trigger_run_id="from__{{ run_id }}",
        reset_dag_run=False,

        skip_when_already_exists=True,
        logical_date=None,
        fail_when_dag_is_paused=True,
        wait_for_completion=False,
    )

    csv_path >> trigger

multi_dag_2_transform_dag = multi_dag_2_transform()
