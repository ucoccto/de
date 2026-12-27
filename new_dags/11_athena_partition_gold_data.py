"""
목표: 날짜별 Gold Partition 생성 및 대상 날짜만 교체
작성 방식: Hybrid (Athena/S3 Operator + TaskFlow)
실행 흐름: 테이블 생성 → Partition 삭제 → S3 삭제 → INSERT → 실행 ID 출력
사전 준비: AWS Connection(aws_default), Silver 테이블 및 S3 버킷
"""

# 1. 모듈 가져오기
from datetime import timedelta  # 시간 간격 설정
import pendulum  # 날짜 및 시간대 관리

from airflow.sdk import dag, task, Param  # Task SDK 및 실행 파라미터
from airflow.providers.amazon.aws.operators.athena import AthenaOperator  # SQL 실행
from airflow.providers.amazon.aws.operators.s3 import S3DeleteObjectsOperator  # S3 객체 삭제


# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # 한국 표준시

AWS_CONN_ID = "aws_default"                         # AWS Connection ID
BUCKET_NAME = "de-ai-25-loggen-s3-bk-827913617635"     # 대상 S3 버킷
DATABASE_NAME = "de_ai_25_loggen_silver_glue_db"      # Glue Database
SILVER_TABLE_NAME = "silver_logs_tbl"                # 원본 Silver 테이블
GOLD_TABLE_NAME = "gold_daily_report_tbl"  # 대상 Gold 테이블

QUERY_RESULT_S3 = f"s3://{BUCKET_NAME}/athena/dags/"  # Athena 쿼리 결과 경로
GOLD_PREFIX = "gold/daily_report/"  # Gold 데이터의 S3 Prefix
GOLD_LOCATION = f"s3://{BUCKET_NAME}/{GOLD_PREFIX}"  # Gold 테이블 데이터 경로

TARGET_DATE = "{{ params.target_date }}"          # 실행 시 입력한 날짜
TARGET_YEAR = "{{ params.target_date[:4] }}"      # 날짜에서 연도 추출
TARGET_MONTH = "{{ params.target_date[5:7] }}"    # 날짜에서 월 추출
TARGET_DAY = "{{ params.target_date[8:10] }}"     # 날짜에서 일 추출

GOLD_PARTITION_PREFIX = (
    f"{GOLD_PREFIX}"         # Gold 데이터 기본 Prefix
    f"year={TARGET_YEAR}/"    # 연도 Partition
    f"month={TARGET_MONTH}/"  # 월 Partition
    f"day={TARGET_DAY}/"      # 일 Partition
)

default_args = {
    "owner": "aic-de1-admin",             # Task 소유자
    "retries": 1,                        # 실패 시 재시도 횟수
    "retry_delay": timedelta(minutes=1),  # 재시도 대기 시간
}


# 3. DAG 정의
@dag(
    dag_id="11_athena_partition_gold_data",  # DAG 고유 ID
    description="Silver -> Partition 단위 Gold 데이터 생성",  # DAG 설명
    default_args=default_args,                     # Task 공통 설정
    max_active_runs=1,                             # 동시 DAG Run 수 제한
    is_paused_upon_creation=True,                  # 최초 등록 시 일시 정지
    schedule="0 5 * * *",                          # 매일 오전 5시 (KST)
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),  # 스케줄 시작 기준일
    catchup=False,                                # 과거 스케줄 소급 실행 방지
    tags=["aws", "athena", "partition"],           # DAG 분류 태그
    params={
        "target_date": Param(                       # Trigger 화면에서 지정할 날짜
            "2026-08-26",                           # 기본 처리 날짜 (고정값)
            type="string",                         # 문자열 타입
            format="date",                          # 날짜 형식
            pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$", # YYYY-MM-DD 형식 제한
        )
    },
)
def athena_partition_gold_data():  # DAG 구성 함수

    # 4-1. 기존 테이블이 없을 경우 Gold 테이블 생성
    create_gold_table = AthenaOperator(
        task_id="create_gold_table",  # Task 고유 ID
        query=f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS {GOLD_TABLE_NAME} (
                report_date             DATE,    -- 처리 기준일
                domain                  STRING,  -- 서비스 도메인
                event_type              STRING,  -- 이벤트 유형
                service_name            STRING,  -- 서비스명
                total_count             BIGINT,  -- 전체 로그 수
                response_count          BIGINT,  -- 응답 수
                success_count           BIGINT,  -- 정상 응답 수
                error_count             BIGINT,  -- 오류 응답 수
                error_rate_pct          DOUBLE,  -- 오류 응답 비율(%)
                avg_latency_ms          DOUBLE,  -- 평균 지연시간
                min_latency_ms          BIGINT,  -- 최소 지연시간
                p95_latency_ms          BIGINT,  -- 95백분위 지연시간
                max_latency_ms          BIGINT,  -- 최대 지연시간
                total_request_bytes     BIGINT,  -- 요청 데이터 크기 합계
                total_response_bytes    BIGINT   -- 응답 데이터 크기 합계
            )
            PARTITIONED BY (
                year    STRING,  -- 연도 Partition
                month   STRING,  -- 월 Partition
                day     STRING   -- 일 Partition
            )
            STORED AS PARQUET               -- 저장 형식
            LOCATION '{GOLD_LOCATION}'      -- Gold 테이블의 S3 위치
        """,
        aws_conn_id=AWS_CONN_ID,       # AWS 접속 정보
        database=DATABASE_NAME,        # 쿼리를 실행할 Database
        output_location=QUERY_RESULT_S3,  # Athena 쿼리 결과 저장 경로
    )

    # 4-2. 대상 날짜의 Partition 메타데이터만 삭제
    drop_partition = AthenaOperator(
        task_id="drop_partition",  # Task 고유 ID
        query=f"""
            ALTER TABLE {GOLD_TABLE_NAME}
            DROP IF EXISTS PARTITION (
                year  = '{TARGET_YEAR}',    -- 삭제 대상 연도
                month = '{TARGET_MONTH}',   -- 삭제 대상 월
                day   = '{TARGET_DAY}'      -- 삭제 대상 일
            )
        """,
        aws_conn_id=AWS_CONN_ID,       # AWS 접속 정보
        database=DATABASE_NAME,        # 쿼리를 실행할 Database
        output_location=QUERY_RESULT_S3,  # Athena 쿼리 결과 저장 경로
    )

    # 4-3. 대상 날짜의 Partition S3 데이터만 삭제
    delete_gold_s3 = S3DeleteObjectsOperator(
        task_id="delete_gold_s3",  # Task 고유 ID
        bucket=BUCKET_NAME,       # 삭제 대상 S3 버킷
        prefix=GOLD_PARTITION_PREFIX,  # 삭제할 객체의 Prefix
        aws_conn_id=AWS_CONN_ID,  # AWS 접속 정보
    )

    # 4-4. Silver 집계 및 Gold Partition 적재
    insert_gold_table = AthenaOperator(
        task_id="insert_gold_table",  # Task 고유 ID
        query=f"""
            INSERT INTO {GOLD_TABLE_NAME}  -- 기존 Gold 테이블에 적재
            SELECT
                DATE('{TARGET_DATE}') AS report_date,              -- 처리 기준일
                domain,                                          -- 서비스 도메인
                event_type,                                      -- 이벤트 유형
                COALESCE(service.name, 'unknown') AS service_name, -- 서비스명

                COUNT(*) AS total_count,                          -- 전체 로그 수
                COUNT(response.status_code) AS response_count,    -- 응답 수
                COUNT_IF(
                    response.status_code >= 200
                    AND response.status_code < 400
                ) AS success_count,                               -- 정상 응답 수
                COUNT_IF(response.status_code >= 400) AS error_count, -- 오류 수

                CASE
                    WHEN COUNT(response.status_code) = 0 THEN 0
                    ELSE ROUND(
                        100.0 * COUNT_IF(response.status_code >= 400)
                        / COUNT(response.status_code),
                        2
                    )
                END AS error_rate_pct,                            -- 오류 응답 비율(%)

                ROUND(AVG(CAST(response.latency_ms AS DOUBLE)), 2) AS avg_latency_ms, -- 평균 지연시간
                MIN(response.latency_ms) AS min_latency_ms,       -- 최소 지연시간
                APPROX_PERCENTILE(response.latency_ms, 0.95) AS p95_latency_ms, -- 95백분위 지연시간
                MAX(response.latency_ms) AS max_latency_ms,       -- 최대 지연시간

                COALESCE(SUM(request.request_bytes), 0) AS total_request_bytes, -- 요청 데이터 크기 합계
                COALESCE(SUM(response.response_bytes), 0) AS total_response_bytes, -- 응답 데이터 크기 합계

                '{TARGET_YEAR}' AS year,     -- 연도 Partition
                '{TARGET_MONTH}' AS month,   -- 월 Partition
                '{TARGET_DAY}' AS day        -- 일 Partition (Partition 컬럼은 마지막)

            FROM {SILVER_TABLE_NAME}        -- 원본 Silver 테이블
            WHERE year = '{TARGET_YEAR}'    -- 연도 조건
              AND month = '{TARGET_MONTH}'  -- 월 조건
              AND day = '{TARGET_DAY}'      -- 일 조건
            GROUP BY
                domain,                    -- 도메인별
                event_type,                -- 이벤트 유형별
                service.name                -- 서비스명별 집계
        """,
        aws_conn_id=AWS_CONN_ID,       # AWS 접속 정보
        database=DATABASE_NAME,        # 쿼리를 실행할 Database
        output_location=QUERY_RESULT_S3,  # Athena 쿼리 결과 저장 경로
        do_xcom_push=True,             # 쿼리 실행 ID를 XCom으로 반환
    )

    # 4-5. Task 정의 - TaskFlow 방식으로 실행 결과 출력
    @task                                # Python 함수를 Task로 변환
    def report_result(query_execution_id):  # AthenaOperator 반환값을 인자로 전달받음
        print(f"Athena Query ID: {query_execution_id}")  # XCom으로 전달된 실행 ID 확인
        print(f"Gold 데이터 처리 완료: {GOLD_TABLE_NAME}")  # 작업 완료 로그

    # 5. Task 생성 및 의존성 정의
    create_gold_table >> drop_partition >> delete_gold_s3 >> insert_gold_table  # Operator 실행 순서
    report_result(insert_gold_table.output)  # XCom 전달 및 의존성 자동 설정


# 6. DAG 객체 생성
athena_partition_gold_data_dag = athena_partition_gold_data()  # DAG 인스턴스 생성 및 등록
