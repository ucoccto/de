"""화면에서 직접 실행하는 첫 번째 DAG."""
import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"),
    schedule=None,
    catchup=False,
)
def hello_airflow():
    @task
    def hello():
        print("Hello, Airflow!")

    hello()


hello_airflow()
