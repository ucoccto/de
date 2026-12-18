"""Operator | 합성 고객 데이터 및 테스트 예측 API 연계"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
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
    dag_id="07_api_server_used_operator",
    description="합성 고객 데이터 및 테스트 예측 API 연계 (Operator)",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "api", "operator"],
)
def api_server_used():
    # 4. Task 정의: 합성 데이터 생성 → 조회 → API → 결과 업데이트
    def _create_dummy_data():
        create_dummy_data()

    def _extract_user_data():
        return extract_user_data()

    def _api_service_call(**kwargs):
        users = kwargs["ti"].xcom_pull(task_ids="task_extract_data")
        return call_demo_api(users)

    def _load_user_results(**kwargs):
        results = kwargs["ti"].xcom_pull(task_ids="task_api_service_data")
        load_user_results(results)

    t1 = PythonOperator(
        task_id="task_create_dummy_data", python_callable=_create_dummy_data,
    )
    t2 = PythonOperator(
        task_id="task_extract_data", python_callable=_extract_user_data,
        show_return_value_in_logs=False,
    )
    t3 = PythonOperator(
        task_id="task_api_service_data", python_callable=_api_service_call,
        show_return_value_in_logs=False,
    )
    t4 = PythonOperator(
        task_id="task_load_users_data", python_callable=_load_user_results,
    )

    # 5. 실행 순서 정의
    t1 >> t2 >> t3 >> t4


# 6. DAG 객체 생성
api_server_used_dag = api_server_used()
