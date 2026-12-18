"""TaskFlow | 합성 고객 데이터 및 테스트 예측 API 연계"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from course_shared.api import create_dummy_data, extract_user_data, call_demo_api, load_user_results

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
    dag_id="07_api_server_used_taskflow",
    description="합성 고객 데이터 및 테스트 예측 API 연계 (TaskFlow)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "api", "taskflow"],
)
def api_server_used():
    # 4. Task 정의: 합성 데이터 및 API 반환값을 인자로 전달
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

    # 5. Task 생성 및 데이터 흐름 정의
    created = create()
    users = extract()
    results = predict(users)
    load(results)

    # 생성 단계에는 반환 데이터가 없으므로 실행 순서를 명시
    created >> users


# 6. DAG 객체 생성
api_server_used_dag = api_server_used()
