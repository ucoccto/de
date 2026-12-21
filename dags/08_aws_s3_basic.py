"""
목표
- 로컬 PC에 존재하는 파일을 AWS S3에 업로드
- S3Hook을 이용하여 업로드 결과 확인

필요 패키지
- apache-airflow-providers-amazon

사전 준비
- Airflow Connection에 aws_default 등록
- dags/data/costs.csv 파일 준비
"""

# 1. 모듈 가져오기
from airflow.sdk import dag, task

from airflow.providers.amazon.aws.transfers.local_to_s3 import (
    LocalFilesystemToS3Operator,
)

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from airflow.providers.standard.operators.python import PythonOperator

from datetime import timedelta
import logging
import pendulum


# 2. 전역변수 및 환경설정
KST = pendulum.timezone("Asia/Seoul")

AWS_CONN_ID = "aws_default"

BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"

UPLOAD_FILE_NAME = "costs.csv"

LOCAL_PATH = f"/opt/airflow/dags/data/{UPLOAD_FILE_NAME}"


# 3. 콜백 함수 정의
def _check_s3(**kwargs):

    # 3-1. S3 Hook 객체 생성
    hook = S3Hook(
        aws_conn_id=AWS_CONN_ID
    )

    # 3-2. 특정 버킷에 해당 Key가 존재하는지 확인
    result = hook.check_for_key(
        key=UPLOAD_FILE_NAME,
        bucket_name=BUCKET_NAME,
    )

    # 3-3. 업로드 실패 처리
    if not result:
        raise FileNotFoundError(
            f"{UPLOAD_FILE_NAME} 파일 업로드 실패"
        )

    # 3-4. 업로드 성공 처리
    logging.info(
        f"{UPLOAD_FILE_NAME} 파일 S3 업로드 확인 완료"
    )


# 4. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 5. DAG 정의
@dag(
    dag_id="08_aws_s3_basic",
    description="S3 단순 업로드",
    default_args=default_args,

    # 동시에 실행할 수 있는 DAG Run 수
    max_active_runs=1,

    # 최초 등록 시 일시 정지
    is_paused_upon_creation=True,

    schedule="@daily",

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,
    tags=["aws", "s3"],
)
def aws_s3_basic():

    # 6-1. 로컬 파일을 S3에 업로드
    task_upload_to_s3 = LocalFilesystemToS3Operator(
        task_id="upload_to_s3",

        # Airflow 컨테이너 내부 파일 경로
        filename=LOCAL_PATH,

        # S3에 저장할 객체의 Key
        dest_key=UPLOAD_FILE_NAME,

        # 대상 버킷
        dest_bucket=BUCKET_NAME,

        # AWS 접속 정보
        aws_conn_id=AWS_CONN_ID,

        # 동일한 Key가 존재하면 덮어쓰기
        replace=True,
    )

    # 6-2. 업로드 결과 확인
    # task_check_s3 = PythonOperator(
    #     task_id="check_s3",
    #     python_callable=_check_s3,
    # )
    @task
    def check_s3():
        hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        result = hook.check_for_key(
            key=UPLOAD_FILE_NAME,
            bucket_name=BUCKET_NAME,
        )

        if not result:
            raise FileNotFoundError("S3 파일 업로드 실패")

        print("S3 파일 업로드 확인 완료")

    # 7. 의존성 정의
    #task_upload_to_s3 >> task_check_s3
    task_upload_to_s3 >> check_s3()


# 8. DAG 객체 생성
aws_s3_basic_dag = aws_s3_basic()