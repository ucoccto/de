"""
목표: CSV 생성 후 S3에 업로드
작성 방식: Hybrid (@task.bash + Operator)
실행 흐름: CSV 생성 → S3 업로드
사전 준비: AWS Connection(aws_default), S3 버킷
"""

# 1. 모듈 가져오기
from datetime import timedelta  # 시간 간격 설정
import pendulum  # 날짜 및 시간대 관리

from airflow.sdk import dag, task  # Task SDK
from airflow.providers.amazon.aws.transfers.local_to_s3 import (
    LocalFilesystemToS3Operator,  # 로컬 파일을 S3에 업로드하는 전용 Operator
)


# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # 한국 표준시

AWS_CONN_ID = "aws_default"                       # AWS Connection ID
BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"   # 대상 S3 버킷
UPLOAD_FILE_NAME = "sensor_data.csv"              # 생성할 CSV 파일명
S3_KEY = f"airflow/{UPLOAD_FILE_NAME}"             # S3 객체 Key

DATA_PATH = "/opt/airflow/data/09"                 # 컨테이너 내부 저장 폴더
LOCAL_PATH = f"{DATA_PATH}/{UPLOAD_FILE_NAME}"     # CSV 파일 경로

default_args = {
    "owner": "aic-de1-admin",             # Task 소유자
    "retries": 1,                        # 실패 시 재시도 횟수
    "retry_delay": timedelta(minutes=1),  # 재시도 대기 시간
}


# 3. DAG 정의
@dag(
    dag_id="09_aws_s3_producer",                  # DAG 고유 ID
    description="생성된 데이터를 S3에 업로드",    # DAG 설명
    default_args=default_args,                    # Task 공통 설정
    max_active_runs=1,                            # 동시 DAG Run 수 제한
    is_paused_upon_creation=True,                 # 최초 등록 시 일시 정지
    schedule=None,                               # 자동 스케줄 없음
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),  # 스케줄 시작 기준일
    catchup=False,                               # 과거 스케줄 소급 실행 방지
    tags=["aws", "s3", "producer"],              # DAG 분류 태그
)
def aws_s3_producer():  # DAG 구성 함수

    # 4-1. Task 정의 - TaskFlow 방식으로 CSV 생성
    @task.bash                         # 반환 문자열을 Bash 명령으로 실행
    def create_dummy_data_csv():       # 함수명이 Task ID가 됨
        return f"""
            set -e                                              # 명령 실패 시 중단
            mkdir -p {DATA_PATH}                                 # 저장 폴더 생성
            echo "id,timestamp,value" > {LOCAL_PATH}              # CSV 헤더 생성
            echo "1,$(date -u +%FT%TZ),100" >> {LOCAL_PATH}        # 첫 번째 데이터 추가
            echo "2,$(date -u +%FT%TZ),500" >> {LOCAL_PATH}        # 두 번째 데이터 추가
            cat {LOCAL_PATH}                                     # CSV 내용 출력
        """

    # 4-2. Task 정의 - Operator 방식으로 S3 업로드
    upload_to_s3 = LocalFilesystemToS3Operator(
        task_id="upload_to_s3",       # Task 고유 ID
        filename=LOCAL_PATH,          # 업로드할 로컬 파일
        dest_key=S3_KEY,              # S3 객체 Key
        dest_bucket=BUCKET_NAME,      # 대상 버킷
        aws_conn_id=AWS_CONN_ID,      # AWS 접속 정보
        replace=True,                # 동일 Key의 기존 객체 덮어쓰기
    )

    # 5. Task 생성 및 의존성 정의
    create_dummy_data_csv() >> upload_to_s3  # CSV 생성 성공 후 업로드 실행


# 6. DAG 객체 생성
aws_s3_producer_dag = aws_s3_producer()  # DAG 인스턴스 생성 및 등록
