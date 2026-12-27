"""
목표
- 로컬 파일을 AWS S3에 업로드
- S3Hook을 이용하여 업로드 결과 확인
- Operator와 TaskFlow를 결합한 Hybrid 방식 이해

사전 준비
- apache-airflow-providers-amazon 설치
- Airflow Connection에 aws_default 등록
- dags/data/costs.csv 파일 준비
"""

# 1. 모듈 가져오기
from datetime import timedelta  # 시간 간격 설정
import pendulum                # 날짜 및 시간대 관리

from airflow.sdk import dag, task  # Task SDK

from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # 한국 표준시 설정

AWS_CONN_ID = "aws_default"                   # AWS Connection ID
BUCKET_NAME = "de-ai-25-infra-s3-bk-827913617635"  # 대상 S3 버킷
UPLOAD_FILE_NAME = "costs.csv"                 # 업로드 파일명
LOCAL_PATH = f"/opt/airflow/dags/data/{UPLOAD_FILE_NAME}"  # 컨테이너 내부 파일 경로

default_args = {
    "owner": "aic-de1-admin",             # Task 소유자
    "retries": 1,                        # 실패 시 재시도 횟수
    "retry_delay": timedelta(minutes=1),  # 재시도 대기 시간
}


# 3. DAG 정의
@dag(
    dag_id="08_aws_s3_basic",                # DAG 고유 ID
    description="S3 단순 업로드",            # DAG 설명
    default_args=default_args,              # Task 공통 설정
    max_active_runs=1,                      # 동시 실행 가능한 DAG Run 수
    is_paused_upon_creation=True,            # 최초 등록 시 일시 정지
    schedule="@daily",                      # 매일 실행
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),  # 스케줄 시작 기준일
    catchup=False,                          # 누락된 과거 스케줄 실행 방지
    tags=["aws", "s3"],                     # DAG 분류 태그
)
def aws_s3_basic():

    # 4-1. Task 정의 - Operator 방식
    upload_to_s3 = LocalFilesystemToS3Operator(
        task_id="upload_to_s3",       # Task 고유 ID
        filename=LOCAL_PATH,          # 업로드할 로컬 파일 경로
        dest_key=UPLOAD_FILE_NAME,    # S3 객체의 Key
        dest_bucket=BUCKET_NAME,      # 대상 S3 버킷
        aws_conn_id=AWS_CONN_ID,      # AWS 접속 정보
        replace=True,                # 동일 객체가 존재하면 덮어쓰기
    )

    # 4-2. Task 정의 - TaskFlow 방식
    @task                             # Python 함수를 Task로 변환
    def check_s3():

        hook = S3Hook(aws_conn_id=AWS_CONN_ID)  # S3 연결 객체 생성

        result = hook.check_for_key(
            key=UPLOAD_FILE_NAME,      # 확인할 S3 객체의 Key
            bucket_name=BUCKET_NAME,   # 확인할 S3 버킷
        )

        if not result:                 # S3 객체가 존재하지 않는 경우
            raise FileNotFoundError("S3 파일 업로드 실패")

        print("S3 파일 업로드 확인 완료")  # 성공 로그 출력

    # 5. Task 의존성 정의
    upload_to_s3 >> check_s3()          # 업로드 성공 후 확인 Task 실행


# 6. DAG 객체 생성
aws_s3_basic_dag = aws_s3_basic()       # DAG 인스턴스 생성 및 등록