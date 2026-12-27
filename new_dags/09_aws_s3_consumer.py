"""
목표: S3 객체 감시, 데이터 읽기 및 처리 완료 후 삭제
활용 사례: 렌터카 반납 사진 감지 후 이미지 분석 및 후속 처리
작성 방식: Hybrid (Sensor + @task + Operator)
실행 흐름: S3 객체 대기 → 데이터 읽기 → 객체 삭제
사전 준비: AWS Connection(aws_default), Producer DAG
"""

# 1. 모듈 가져오기
from datetime import timedelta  # 시간 간격 설정
import pendulum  # 날짜 및 시간대 관리

from airflow.sdk import dag, task  # Task SDK
from airflow.providers.amazon.aws.hooks.s3 import S3Hook  # S3 연결 및 기능 활용
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor  # S3 객체 감시
from airflow.providers.amazon.aws.operators.s3 import (
    S3DeleteObjectsOperator,  # S3 객체 삭제 전용 Operator
)


# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # 한국 표준시

AWS_CONN_ID = "aws_default"                       # AWS Connection ID
BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"   # 대상 S3 버킷
UPLOAD_FILE_NAME = "sensor_data.csv"              # 감시할 파일명
S3_KEY = f"airflow/{UPLOAD_FILE_NAME}"             # Producer와 동일한 객체 Key

default_args = {
    "owner": "aic-de1-admin",             # Task 소유자
    "retries": 1,                        # 실패 시 재시도 횟수
    "retry_delay": timedelta(minutes=1),  # 재시도 대기 시간
}


# 3. DAG 정의
@dag(
    dag_id="09_aws_s3_consumer",                   # DAG 고유 ID
    description="S3 특정 객체 감시 및 후속 처리",  # DAG 설명
    default_args=default_args,                    # Task 공통 설정
    max_active_runs=1,                            # 동시 DAG Run 수 제한
    is_paused_upon_creation=True,                 # 최초 등록 시 일시 정지
    schedule="@daily",                           # 매일 실행
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),  # 스케줄 시작 기준일
    catchup=False,                               # 과거 스케줄 소급 실행 방지
    tags=["aws", "s3", "consumer"],              # DAG 분류 태그
)
def aws_s3_consumer():  # DAG 구성 함수

    # 4-1. Task 정의 - Sensor 방식으로 S3 객체 감시
    wait_for_trigger = S3KeySensor(
        task_id="wait_for_trigger",  # Task 고유 ID
        bucket_name=BUCKET_NAME,      # 감시 대상 버킷
        bucket_key=S3_KEY,            # 감시 대상 객체 Key
        aws_conn_id=AWS_CONN_ID,      # AWS 접속 정보
        mode="reschedule",           # 확인 간격 동안 Worker 슬롯 반환
        poke_interval=10,            # 10초 간격으로 객체 확인
        timeout=60 * 10,             # Sensor 최대 대기 시간 10분
    )

    # 4-2. Task 정의 - TaskFlow 방식으로 S3 데이터 읽기
    @task                             # Python 함수를 Task로 변환
    def reading_data():               # 함수명이 Task ID가 됨
        hook = S3Hook(aws_conn_id=AWS_CONN_ID)  # S3 연결 객체 생성

        data = hook.read_key(
            key=S3_KEY,               # 읽을 S3 객체 Key
            bucket_name=BUCKET_NAME,  # 대상 버킷
        )

        print(data)                   # CSV 내용을 Task 로그에 출력

    # 4-3. Task 정의 - Operator 방식으로 처리된 객체 삭제
    delete_data = S3DeleteObjectsOperator(
        task_id="delete_data",        # Task 고유 ID
        bucket=BUCKET_NAME,           # 삭제 대상 버킷
        keys=[S3_KEY],                # 삭제할 객체 Key 목록
        aws_conn_id=AWS_CONN_ID,      # AWS 접속 정보
    )

    # 5. Task 생성 및 의존성 정의
    wait_for_trigger >> reading_data() >> delete_data  # 감지 → 읽기 → 삭제


# 6. DAG 객체 생성
aws_s3_consumer_dag = aws_s3_consumer()  # DAG 인스턴스 생성 및 등록
