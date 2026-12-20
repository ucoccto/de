from datetime import timedelta

import pendulum
from airflow.sdk import dag, task, get_current_context

KST = pendulum.timezone("Asia/Seoul")
default_args = {
    "owner": "aic-de1-admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="02_basics_python_taskflow",
    description="Python 작업과 XCom 데이터 전달 (TaskFlow)",
    default_args=default_args,
    schedule="@once",
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,
    tags=["python", "xcom", "taskflow"],
)
def basics_python():
    @task(task_id="extract_task")
    def extract():
        context = get_current_context()
        ti = context["ti"]
        run_id = context["run_id"]
        logical_date = context.get("logical_date")
        base = logical_date or context["dag_run"].start_date
        ds = context.get("ds") or base.strftime("%Y-%m-%d")
        ds_nodash = context.get("ds_nodash") or base.strftime("%Y%m%d")
        kst = pendulum.instance(base).in_timezone(KST)
        print(f"ti = {ti}, logical_date = {logical_date}")
        print("date_source =", "logical_date" if logical_date is not None else "dag_run.start_date")
        print(f"ds = {ds}, ds_nodash = {ds_nodash}")
        print(f"ds_kst = {kst:%Y-%m-%d}, ds_nodash_kst = {kst:%Y%m%d}")
        print(f"run_id = {run_id}")
        return f"ds = {ds} ds_nodash = {ds_nodash} run_id = {run_id}"

    @task(task_id="transform_task")
    def transform(data):
        print(f"Transform: {data}")

    data = extract()
    transform(data)


basics_python_dag = basics_python()
