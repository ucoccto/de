"""Operator | Python 작업과 XCom 데이터 전달"""
# 1. 모듈 가져오기
from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator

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
    dag_id="02_basics_python_operator",
    description="Python 작업과 XCom 데이터 전달 (Operator)",
    default_args=default_args,
    schedule="@once",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["python", "xcom", "operator"],
)
def basics_python():
    # 4. Task 정의: Python 함수와 Operator 연결
    def _extract_cb(**kwargs):
        # 실행 Context는 Airflow가 전달한다.
        ti = kwargs["ti"]
        run_id = kwargs["run_id"]
        logical_date = kwargs.get("logical_date")
        base = logical_date or kwargs["dag_run"].start_date
        ds = kwargs.get("ds") or base.strftime("%Y-%m-%d")
        ds_nodash = kwargs.get("ds_nodash") or base.strftime("%Y%m%d")
        kst = pendulum.instance(base).in_timezone(KST)
        print(f"ti = {ti}, logical_date = {logical_date}")
        print("date_source =", "logical_date" if logical_date is not None else "dag_run.start_date")
        print(f"ds = {ds}, ds_nodash = {ds_nodash}")
        print(f"ds_kst = {kst:%Y-%m-%d}, ds_nodash_kst = {kst:%Y%m%d}")
        print(f"run_id = {run_id}")
        return f"ds = {ds} ds_nodash = {ds_nodash} run_id = {run_id}"

    def _transform_cb(**kwargs):
        data = kwargs["ti"].xcom_pull(task_ids="extract_task")
        print(f"Transform: {data}")

    t1 = PythonOperator(task_id="extract_task", python_callable=_extract_cb)
    t2 = PythonOperator(task_id="transform_task", python_callable=_transform_cb)

    # 5. 실행 순서 정의: XCom pull은 별도로 작성
    t1 >> t2


# 6. DAG 객체 생성
basics_python_dag = basics_python()
