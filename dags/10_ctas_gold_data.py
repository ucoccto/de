"""
목표
- Silver 데이터를 SQL로 집계
- Athena CTAS를 이용하여 Gold 테이블 생성
- 결과 데이터를 Parquet 형식으로 S3에 저장
- 재실행 시 기존 결과 데이터 교체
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

# 원본 테이블
SILVER_TABLE_NAME = "silver_logs_tbl"

# 생성할 Gold 테이블
GOLD_TABLE_NAME = "gold_daily_report_ctas_tbl"

# Athena SQL 실행 결과 저장 경로
QUERY_RESULT_S3 = f"s3://{BUCKET_NAME}/athena/dags/"

# Gold 데이터 저장 경로
GOLD_PREFIX = "gold/daily_report_ctas/"

GOLD_LOCATION = f"s3://{BUCKET_NAME}/{GOLD_PREFIX}"


# 3. 처리 대상 날짜
# Airflow Trigger 화면에서 target_date 전달
TARGET_DATE = "{{ params.target_date }}"

TARGET_YEAR = "{{ params.target_date[:4] }}"

TARGET_MONTH = "{{ params.target_date[5:7] }}"

TARGET_DAY = "{{ params.target_date[8:10] }}"


# 4. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 5. DAG 정의
@dag(
    dag_id="10_ctas_gold_data",

    description="Silver -> Athena CTAS -> Gold Parquet 생성",

    default_args=default_args,

    max_active_runs=1,
    is_paused_upon_creation=True,

    # 매일 오전 5시
    schedule="0 5 * * *",

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,

    tags=["aws", "athena", "ctas"],

    # DAG 실행 시 전달할 파라미터
    params={
        "target_date": Param(
            "2026-08-26",
            type="string",
            format="date",
            pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
        )
    },
)
def ctas_gold_data():

    # 6-1. 기존 Gold 테이블 삭제
    t1_drop_gold_table = AthenaOperator(
        task_id="drop_gold_table",

        query=f"""
            DROP TABLE IF EXISTS {GOLD_TABLE_NAME}
        """,

        aws_conn_id=AWS_CONN_ID,

        database=DATABASE_NAME,

        output_location=QUERY_RESULT_S3,
    )

    # 6-2. 기존 S3 Gold 데이터 삭제
    # CTAS 실행 대상 경로를 비워야 함
    t2_delete_gold_s3 = S3DeleteObjectsOperator(
        task_id="delete_gold_s3",

        bucket=BUCKET_NAME,

        prefix=GOLD_PREFIX,

        aws_conn_id=AWS_CONN_ID,
    )

    # 6-3. CTAS 실행
    # Create Table As Select
    t3_create_gold_table_with_ctas = AthenaOperator(
        task_id="create_gold_table_with_ctas",

        query=f"""
            CREATE TABLE {GOLD_TABLE_NAME}

            WITH (
                format = 'PARQUET',
                external_location = '{GOLD_LOCATION}'
            )

            AS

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
                ) AS total_response_bytes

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

        # 필요시 Athena Workgroup 지정
        # workgroup="de-ai-25-loggen-analysis",
    )

    # 7. 의존성 정의
    (
        t1_drop_gold_table
        >> t2_delete_gold_s3
        >> t3_create_gold_table_with_ctas
    )


# 8. DAG 객체 생성
ctas_gold_data_dag = ctas_gold_data()