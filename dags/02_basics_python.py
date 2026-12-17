# 1. 모듈 가져오기
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator

from datetime import timedelta
import logging
import pendulum


# 2. 전역변수 및 기본 설정
KST = pendulum.timezone("Asia/Seoul")

default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 3. 콜백 함수 정의
def _extract_cb(**kwargs):

    # airflow가 제공하는 context 정보 획득
    ti = kwargs["ti"]
    run_id = kwargs["run_id"]

    # 논리 날짜 획득
    logical_date = pendulum.instance(
        kwargs.get("logical_date")
        or kwargs["dag_run"].start_date
    )

    ds = kwargs.get("ds") or logical_date.format("YYYY-MM-DD")

    ds_nodash = (
        kwargs.get("ds_nodash")
        or logical_date.format("YYYYMMDD")
    )

    # 한국 시간 변환
    logical_date_kst = logical_date.in_timezone(KST)

    ds_kst = logical_date_kst.format("YYYY-MM-DD")
    ds_nodash_kst = logical_date_kst.format("YYYYMMDD")

    logging.info("=== Extract 작업 ===")
    logging.info(f"ti = {ti}")
    logging.info(f"ds = {ds}")
    logging.info(f"ds_nodash = {ds_nodash}")
    logging.info(f"ds_kst = {ds_kst}")
    logging.info(f"ds_nodash_kst = {ds_nodash_kst}")
    logging.info(f"run_id = {run_id}")

    # 반환값은 XCom에 자동 저장
    return f"ds = {ds} ds_nodash = {ds_nodash} run_id = {run_id}"


def _transform_cb(**kwargs):

    # TaskInstance 획득
    ti = kwargs["ti"]

    # 이전 Task가 반환한 데이터 획득
    data = ti.xcom_pull(task_ids="extract_task")

    logging.info("=== Transform 작업 ===")
    logging.info(f"data = {data}")


# 4. DAG 정의
@dag(
    dag_id="02_basics_python",
    description="파이썬 Task 및 XCom 사용",
    default_args=default_args,
    schedule="@once",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["python", "xcom"],
)
def basics_python():

    # 5. Task 정의
    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=_extract_cb,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=_transform_cb,
    )

    # 6. 의존성 정의
    extract_task >> transform_task


# 7. DAG 객체 생성
basics_python_dag = basics_python()