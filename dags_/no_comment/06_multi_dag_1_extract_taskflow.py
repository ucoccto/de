from datetime import timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from course_shared.sensor import extract_rows, save_json

KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

@dag(

    dag_id="06_multi_dag_1_extract_taskflow",

    description="Extract 전용 DAG: JSON 저장 후 Transform 호출 (TaskFlow)",
    default_args=default_args,
    schedule="@daily",

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "extract", "taskflow"],
)

def multi_dag_1_extract():

    @task(task_id="extract")

    def extract():
        context = get_current_context()

        return save_json(extract_rows(context), context)

    json_path = extract()

    trigger = TriggerDagRunOperator(
        task_id="trigger_transform",

        trigger_dag_id="06_multi_dag_2_transform_taskflow",

        conf={"json_path": json_path},
        trigger_run_id="from__{{ run_id }}",
        reset_dag_run=False,

        skip_when_already_exists=True,
        logical_date=None,
        fail_when_dag_is_paused=True,
        wait_for_completion=False,
    )

    json_path >> trigger

multi_dag_1_extract_dag = multi_dag_1_extract()
