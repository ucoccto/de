"""
활용 사례
- 렌터카 반납
- 고객이 차량 사진 촬영
- S3에 이미지 업로드
- Airflow Sensor가 객체 감지
- 이미지 분석 및 차량 파손 여부 판정

실습 내용
- S3 특정 객체 감시
- 객체 감지 후 데이터 읽기
- 데이터 처리 완료 후 객체 삭제
"""

# 1. 모듈 가져오기
from airflow.sdk import dag

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

from airflow.providers.amazon.aws.operators.s3 import (
    S3DeleteObjectsOperator,
)

from airflow.providers.standard.operators.python import PythonOperator

from datetime import timedelta
import logging
import pendulum


# 2. 전역변수 및 환경설정
KST = pendulum.timezone("Asia/Seoul")

AWS_CONN_ID = "aws_default"

BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"

UPLOAD_FILE_NAME = "sensor_data.csv"

S3_KEY = f"airflow/{UPLOAD_FILE_NAME}"


# 3. 콜백 함수 정의
def _reading_data(**kwargs):

    # 3-1. S3 접속 객체 생성
    hook = S3Hook(
        aws_conn_id=AWS_CONN_ID
    )

    # 3-2. S3 객체의 내용을 문자열로 획득
    data = hook.read_key(
        key=S3_KEY,
        bucket_name=BUCKET_NAME,
    )

    # 3-3. 데이터 확인
    logging.info("--- 내용 출력 시작 ---")

    logging.info(data)

    logging.info("--- 내용 출력 종료 ---")


# 4. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 5. DAG 정의
@dag(
    dag_id="09_aws_s3_consumer",
    description="S3 특정 객체 감시 및 후속 처리",
    default_args=default_args,

    max_active_runs=1,
    is_paused_upon_creation=True,

    schedule="@daily",

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,
    tags=["aws", "s3", "consumer"],
)
def aws_s3_consumer():

    # 6-1. S3 특정 객체 감시
    task_wait_for_trigger = S3KeySensor(
        task_id="wait_for_trigger",

        # 감시 대상 버킷
        bucket_name=BUCKET_NAME,

        # 감시 대상 객체
        bucket_key=S3_KEY,

        aws_conn_id=AWS_CONN_ID,

        # 대기 중 Worker 슬롯 반환
        mode="reschedule",

        # 10초 간격으로 확인
        poke_interval=10,

        # 최대 10분 대기
        timeout=60 * 10,
    )

    # 6-2. 감지된 객체 데이터 읽기
    task_reading_data = PythonOperator(
        task_id="reading_data",
        python_callable=_reading_data,
    )

    # 6-3. 처리 완료된 S3 객체 삭제
    task_delete_data = S3DeleteObjectsOperator(
        task_id="delete_data",

        bucket=BUCKET_NAME,

        # 삭제할 객체 목록
        keys=[S3_KEY],

        aws_conn_id=AWS_CONN_ID,
    )

    # 7. 의존성 정의
    (
        task_wait_for_trigger
        >> task_reading_data
        >> task_delete_data
    )


# 8. DAG 객체 생성
aws_s3_consumer_dag = aws_s3_consumer()