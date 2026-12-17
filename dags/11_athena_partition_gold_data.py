"""
목표
- Silver 데이터를 집계하여 Gold 데이터 생성
- 날짜별 Partition 구성
- 기존 Gold 테이블 유지
- 동일 날짜 재처리 시 해당 Partition만 교체
- 다른 날짜의 데이터 유지
"""

# 1. 모듈 가져오기
from airflow.sdk import dag, Param

from airflow.providers.amazon.aws.operators.athena import (
    AthenaOperator,
)

from airflow.providers.amazon.aws.operators.s3 import (
    S3DeleteObjectsOperator,
)

from datetime import timedelta
import pendulum


# 2. 전역변수 및 환경설정
KST = pendulum.timezone("Asia/Seoul")

AWS_CONN_ID = "aws_default"

# S3 버킷
BUCKET_NAME = "de-ai-25-loggen-s3-bk-827913617635"

# Glue Database
DATABASE_NAME = "de_ai_25_loggen_silver_glue_db"

# 원본 Silver 테이블
SILVER_TABLE_NAME = "silver_logs_tbl"

# Gold 테이블
GOLD_TABLE_NAME = "gold_daily_report_tbl"

# Athena SQL 실행 결과 저장 위치
QUERY_RESULT_S3 = f"s3://{BUCKET_NAME}/athena/dags/"

# Gold 데이터 저장 위치
GOLD_PREFIX = "gold/daily_report/"

GOLD_LOCATION = f"s3://{BUCKET_NAME}/{GOLD_PREFIX}"


# 3. 처리 대상 날짜 설정
TARGET_DATE = "{{ params.target_date }}"

TARGET_YEAR = "{{ params.target_date[:4] }}"

TARGET_MONTH = "{{ params.target_date[5:7] }}"

TARGET_DAY = "{{ params.target_date[8:10] }}"


# 삭제 및 재생성할 Partition의 S3 경로
# gold/daily_report/year=2026/month=08/day=26/
GOLD_PARTITION_PREFIX = (
    f"{GOLD_PREFIX}"
    f"year={TARGET_YEAR}/"
    f"month={TARGET_MONTH}/"
    f"day={TARGET_DAY}/"
)


# 4. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 5. DAG 정의
@dag(
    dag_id="11_athena_partition_gold_data",

    description="Silver -> Partition 단위 Gold 데이터 생성",

    default_args=default_args,

    max_active_runs=1,

    is_paused_upon_creation=True,

    # 매일 오전 5시
    schedule="0 5 * * *",

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,

    tags=["aws", "athena", "partition"],

    params={
        "target_date": Param(
            "2026-08-26",
            type="string",
            format="date",
            pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
        )
    },
)
def athena_partition_gold_data():

    # 6-1. Gold 테이블 생성
    # 테이블이 존재하면 기존 테이블 유지
    t1_create_gold_table = AthenaOperator(
        task_id="create_gold_table",

        query=f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS
            {GOLD_TABLE_NAME} (

                report_date             DATE,
                domain                  STRING,
                event_type              STRING,
                service_name            STRING,

                total_count             BIGINT,
                response_count          BIGINT,
                success_count           BIGINT,
                error_count             BIGINT,

                error_rate_pct          DOUBLE,

                avg_latency_ms          DOUBLE,
                min_latency_ms          BIGINT,
                p95_latency_ms          BIGINT,
                max_latency_ms          BIGINT,

                total_request_bytes     BIGINT,
                total_response_bytes    BIGINT
            )

            PARTITIONED BY (
                year    STRING,
                month   STRING,
                day     STRING
            )

            STORED AS PARQUET

            LOCATION '{GOLD_LOCATION}'
        """,

        aws_conn_id=AWS_CONN_ID,

        database=DATABASE_NAME,

        output_location=QUERY_RESULT_S3,
    )

    # 6-2. 기존 Partition 메타데이터 삭제
    # 대상 날짜의 Partition만 삭제
    t2_drop_partition = AthenaOperator(
        task_id="drop_partition",

        query=f"""
            ALTER TABLE {GOLD_TABLE_NAME}

            DROP IF EXISTS PARTITION (
                year  = '{TARGET_YEAR}',
                month = '{TARGET_MONTH}',
                day   = '{TARGET_DAY}'
            )
        """,

        aws_conn_id=AWS_CONN_ID,

        database=DATABASE_NAME,

        output_location=QUERY_RESULT_S3,
    )

    # 6-3. 기존 Partition의 실제 S3 데이터 삭제
    t3_delete_gold_s3 = S3DeleteObjectsOperator(
        task_id="delete_gold_s3",

        bucket=BUCKET_NAME,

        prefix=GOLD_PARTITION_PREFIX,

        aws_conn_id=AWS_CONN_ID,
    )

    # 6-4. Silver 데이터 집계 및 Gold 데이터 적재
    t4_insert_gold_table = AthenaOperator(
        task_id="insert_gold_table",

        query=f"""
            INSERT INTO {GOLD_TABLE_NAME}

            SELECT
                DATE('{TARGET_DATE}') AS report_date,

                domain,

                event_type,

                COALESCE(
                    service.name,
                    'unknown'
                ) AS service_name,

                COUNT(*) AS total_count,

                COUNT(
                    response.status_code
                ) AS response_count,

                COUNT_IF(
                    response.status_code >= 200
                    AND response.status_code < 400
                ) AS success_count,

                COUNT_IF(
                    response.status_code >= 400
                ) AS error_count,

                CASE
                    WHEN COUNT(response.status_code) = 0
                        THEN 0
                    ELSE ROUND(
                        100.0
                        * COUNT_IF(response.status_code >= 400)
                        / COUNT(response.status_code),
                        2
                    )
                END AS error_rate_pct,

                ROUND(
                    AVG(
                        CAST(response.latency_ms AS DOUBLE)
                    ),
                    2
                ) AS avg_latency_ms,

                MIN(
                    response.latency_ms
                ) AS min_latency_ms,

                APPROX_PERCENTILE(
                    response.latency_ms,
                    0.95
                ) AS p95_latency_ms,

                MAX(
                    response.latency_ms
                ) AS max_latency_ms,

                COALESCE(
                    SUM(request.request_bytes),
                    0
                ) AS total_request_bytes,

                COALESCE(
                    SUM(response.response_bytes),
                    0
                ) AS total_response_bytes,

                -- Partition 컬럼은 마지막에 배치
                '{TARGET_YEAR}' AS year,

                '{TARGET_MONTH}' AS month,

                '{TARGET_DAY}' AS day

            FROM {SILVER_TABLE_NAME}

            WHERE
                year = '{TARGET_YEAR}'
                AND month = '{TARGET_MONTH}'
                AND day = '{TARGET_DAY}'

            GROUP BY
                domain,
                event_type,
                service.name
        """,

        aws_conn_id=AWS_CONN_ID,

        database=DATABASE_NAME,

        output_location=QUERY_RESULT_S3,
    )

    # 7. 의존성 정의
    (
        t1_create_gold_table
        >> t2_drop_partition
        >> t3_delete_gold_s3
        >> t4_insert_gold_table
    )


# 8. DAG 객체 생성
athena_partition_gold_data_dag = athena_partition_gold_data()