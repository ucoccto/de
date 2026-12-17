"""
목표
- BashOperator를 이용하여 CSV 데이터 생성
- 생성된 데이터를 S3에 업로드
- Consumer DAG에서 감지할 수 있도록 구성
"""

# 1. 모듈 가져오기
from airflow.sdk import dag

from airflow.providers.amazon.aws.transfers.local_to_s3 import (
    LocalFilesystemToS3Operator,
)

from airflow.providers.standard.operators.bash import BashOperator

from datetime import timedelta
import pendulum


# 2. 전역변수 및 환경설정
KST = pendulum.timezone("Asia/Seoul")

AWS_CONN_ID = "aws_default"

BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"

UPLOAD_FILE_NAME = "sensor_data.csv"

# S3 객체 경로
S3_KEY = f"airflow/{UPLOAD_FILE_NAME}"

# Airflow 컨테이너 내부 데이터 저장 경로
DATA_PATH = "/opt/airflow/data/09"

LOCAL_PATH = f"{DATA_PATH}/{UPLOAD_FILE_NAME}"


# 3. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 4. DAG 정의
@dag(
    dag_id="09_aws_s3_producer",
    description="생성된 데이터를 S3에 업로드",
    default_args=default_args,

    max_active_runs=1,
    is_paused_upon_creation=True,

    # 수동 실행
    schedule=None,

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,
    tags=["aws", "s3", "producer"],
)
def aws_s3_producer():

    # 5-1. CSV 더미 데이터 생성
    task_create_dummy_data_csv = BashOperator(
        task_id="create_dummy_data_csv",

        bash_command=f"""
            set -e

            mkdir -p {DATA_PATH}

            echo "id,timestamp,value" > {LOCAL_PATH}

            echo "1,$(date -u +%FT%TZ),100" >> {LOCAL_PATH}

            echo "2,$(date -u +%FT%TZ),500" >> {LOCAL_PATH}

            cat {LOCAL_PATH}
        """,
    )

    # 5-2. 생성된 CSV 파일을 S3에 업로드
    task_upload_to_s3 = LocalFilesystemToS3Operator(
        task_id="upload_to_s3",

        filename=LOCAL_PATH,

        dest_key=S3_KEY,

        dest_bucket=BUCKET_NAME,

        aws_conn_id=AWS_CONN_ID,

        replace=True,
    )

    # 6. 의존성 정의
    task_create_dummy_data_csv >> task_upload_to_s3


# 7. DAG 객체 생성
aws_s3_producer_dag = aws_s3_producer()