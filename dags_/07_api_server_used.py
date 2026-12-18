from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator

from datetime import timedelta
import pendulum


KST = pendulum.timezone("Asia/Seoul")

API_URL = "http://ai-api-server:8000/predict"

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 기존 콜백 함수 유지
# _create_dummy_data()
# _extract_user_data()
# _api_service_call()
# _load_user_credit()


@dag(
    dag_id="07_api_server_used",
    description="주기적으로 고객 신용 정보 업데이트",
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["etl", "api"],
)
def api_server_used():

    # 1. 고객 더미 데이터 생성
    t1 = PythonOperator(
        task_id="task_create_dummy_data",
        python_callable=_create_dummy_data,
        show_return_value_in_logs=False,
    )

    # 2. 신용평가 대상 고객 조회
    t2 = PythonOperator(
        task_id="task_extract_data",
        python_callable=_extract_user_data,
        show_return_value_in_logs=False,
    )

    # 3. 신용평가 API 호출
    t3 = PythonOperator(
        task_id="task_api_service_data",
        python_callable=_api_service_call,
        show_return_value_in_logs=False,
    )

    # 4. 신용평가 결과 업데이트
    t4 = PythonOperator(
        task_id="task_load_users_data",
        python_callable=_load_user_credit,
        show_return_value_in_logs=False,
    )

    # 5. 의존성 정의
    t1 >> t2 >> t3 >> t4


# DAG 객체 생성
api_server_used_dag = api_server_used()