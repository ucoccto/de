from datetime import timedelta

import pendulum

from airflow.sdk import dag, task

from course_shared.api import create_dummy_data, extract_user_data, call_demo_api, load_user_results

KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

@dag(
    dag_id="07_api_server_used_taskflow",
    description="합성 고객 데이터 및 FastAPI 연계 (TaskFlow)",
    default_args=default_args,
    schedule="@daily",

    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "api", "taskflow"],
)

def api_server_used():

    @task(task_id="task_create_dummy_data")

    def create():
        create_dummy_data()

    @task(task_id="task_extract_data", show_return_value_in_logs=False)

    def extract():
        return extract_user_data()

    @task(task_id="task_api_service_data", show_return_value_in_logs=False)

    def predict(users):
        return call_demo_api(users)

    @task(task_id="task_load_users_data")

    def load(results):
        load_user_results(results)

    created = create()
    users = extract()
    results = predict(users)
    load(results)

    created >> users

api_server_used_dag = api_server_used()
