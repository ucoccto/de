"""
목표
- Airflow를 이용한 AWS EMR 클러스터 동적 생성
- Spark 애플리케이션 제출
- Spark 작업 완료 여부 감시
- 작업 종료 후 EMR 클러스터 해제

사전 준비
- AWS Connection 등록
- EMR 서비스 Role
- EC2 Instance Profile
- VPC 및 Subnet
- S3에 Spark ETL 스크립트 업로드
"""

# 1. 모듈 가져오기
from airflow.sdk import dag, Param

from airflow.providers.standard.operators.python import (
    PythonOperator,
)

from airflow.providers.amazon.aws.operators.emr import (
    EmrCreateJobFlowOperator,
    EmrAddStepsOperator,
    EmrTerminateJobFlowOperator,
)

from airflow.providers.amazon.aws.sensors.emr import (
    EmrStepSensor,
)

from datetime import timedelta
import pendulum


# 2. 전역변수 및 환경설정
KST = pendulum.timezone("Asia/Seoul")

AWS_CONN_ID = "aws_default"

BUCKET_NAME = "de-ai-25-loggen-s3-bk-827913617635"

# Spark ETL 스크립트 위치
SPARK_SCRIPT_PATH = (
    f"s3://{BUCKET_NAME}/spark/script/spark_etl.py"
)

# EMR 로그 저장 위치
EMR_LOG_URI = (
    f"s3://{BUCKET_NAME}/spark/emr_logs/"
)


# 3. EMR 클러스터 인프라 구성
JOB_FLOW_OVERRIDES = {

    # 클러스터 이름
    "Name": "Airflow-Automated-EMR-Cluster-de25",

    # EMR 버전
    "ReleaseLabel": "emr-6.10.0",

    # 설치할 애플리케이션
    "Applications": [
        {"Name": "Hadoop"},
        {"Name": "Spark"},
    ],

    # EC2 인스턴스 구성
    "Instances": {

        # EMR을 배치할 Subnet
        "Ec2SubnetId": "subnet-0928223142a64ef05",

        "InstanceGroups": [

            # Master Node
            {
                "Name": "Master node",

                # 온디맨드 인스턴스
                "Market": "ON_DEMAND",

                "InstanceRole": "MASTER",

                "InstanceType": "m5.xlarge",

                "InstanceCount": 1,
            },

            # Core Node
            {
                "Name": "Core nodes",

                # Spot 인스턴스
                "Market": "SPOT",

                "InstanceRole": "CORE",

                "InstanceType": "m5.xlarge",

                "InstanceCount": 2,
            },
        ],

        # Step이 없어도 클러스터 유지
        # 이후 Airflow에서 Spark 작업을 제출
        "KeepJobFlowAliveWhenNoSteps": True,

        # 클러스터 종료 허용
        "TerminationProtected": False,
    },

    # EC2 인스턴스가 사용하는 Instance Profile
    "JobFlowRole": "EMR_EC2_DefaultRole",

    # EMR 서비스 IAM Role
    "ServiceRole": "EMR_DefaultRole_de25",

    # 로그 저장 위치
    "LogUri": EMR_LOG_URI,

    "VisibleToAllUsers": True,

    # 30분 동안 유휴 상태이면 자동 종료
    "AutoTerminationPolicy": {
        "IdleTimeout": 1800,
    },
}


# 4. Spark 작업 제출 구성
SPARK_SUBMITS = [
    {
        "Name": "Daily Data Cleaning Job",

        # Step 실패 시 클러스터가 다음 Step을 처리할 수 있도록 설정
        "ActionOnFailure": "CONTINUE",

        "HadoopJarStep": {

            "Jar": "command-runner.jar",

            "Args": [

                # Spark 애플리케이션 제출
                "spark-submit",

                # 배포 모드
                "--deploy-mode",
                "cluster",

                # 실행할 Python 파일
                SPARK_SCRIPT_PATH,

                # Spark 프로그램에 전달할 인자
                "{{ params.target_date }}",
            ],
        },
    }
]


# 5. 콜백 함수 정의
def _dummy_task_cb():

    print("EMR 클러스터 생성 요청 완료")


# 6. Task 공통 기본값
default_args = {
    "owner": "aic-de1-admin",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# 7. DAG 정의
@dag(
    dag_id="12_EMR_SPARK",

    description="대용량 데이터를 분산환경에서 ETL하기 위해 Spark 사용",

    default_args=default_args,

    # 동일 DAG의 중복 실행 제한
    max_active_runs=1,

    # 최초 등록 시 일시 정지
    is_paused_upon_creation=True,

    schedule="@daily",

    start_date=pendulum.datetime(
        2026, 6, 29, tz=KST
    ),

    catchup=False,

    tags=["aws", "spark", "emr"],

    params={
        "target_date": Param(
            "2026-09-16",
            type="string",
            format="date",
            pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
        )
    },
)
def emr_spark():

    # 8-1. EMR 클러스터 생성
    create_cluster_task = EmrCreateJobFlowOperator(
        task_id="create_cluster",

        # 클러스터 구성 정보
        job_flow_overrides=JOB_FLOW_OVERRIDES,

        # 별도 EMR Connection 설정 생략
        emr_conn_id=None,

        aws_conn_id=AWS_CONN_ID,

        # 클러스터 중복 생성 방지를 위해 재시도 비활성화
        retries=0,
    )

    # 8-2. 클러스터 생성 요청 결과 확인용 Task
    dummy_task = PythonOperator(
        task_id="dummy",

        python_callable=_dummy_task_cb,
    )

    # 8-3. Spark Step 추가
    run_spark_task = EmrAddStepsOperator(
        task_id="run_spark",

        # create_cluster에서 반환한 Cluster ID 획득
        job_flow_id=(
            "{{ ti.xcom_pull("
            "task_ids='create_cluster', "
            "key='return_value') }}"
        ),

        # 실행할 Spark 작업 목록
        steps=SPARK_SUBMITS,

        aws_conn_id=AWS_CONN_ID,
    )

    # 8-4. Spark Step 실행 상태 감시
    watch_spark_task = EmrStepSensor(
        task_id="watch_spark",

        # Cluster ID 획득
        job_flow_id=(
            "{{ ti.xcom_pull("
            "task_ids='create_cluster', "
            "key='return_value') }}"
        ),

        # Spark Step ID 획득
        # EmrAddStepsOperator의 반환값은 Step ID 목록
        step_id=(
            "{{ ti.xcom_pull("
            "task_ids='run_spark', "
            "key='return_value')[0] }}"
        ),

        aws_conn_id=AWS_CONN_ID,
    )

    # 8-5. EMR 클러스터 종료
    terminate_cluster_task = EmrTerminateJobFlowOperator(
        task_id="terminate_cluster",

        job_flow_id=(
            "{{ ti.xcom_pull("
            "task_ids='create_cluster', "
            "key='return_value') }}"
        ),

        aws_conn_id=AWS_CONN_ID,
    )

    # 9. Setup / Teardown 설정

    # 인프라 생성 Task
    create_cluster_task.as_setup()

    # 인프라 정리 Task
    # 클러스터 생성 성공 이후 중간 작업이 실패해도 종료 시도
    terminate_cluster_task.as_teardown(
        setups=create_cluster_task,

        # 종료 작업 자체가 실패하면 DAG도 실패 처리
        on_failure_fail_dagrun=True,
    )

    # 10. 의존성 정의
    (
        create_cluster_task
        >> dummy_task
        >> run_spark_task
        >> watch_spark_task
        >> terminate_cluster_task
    )


# 11. DAG 객체 생성
emr_spark_dag = emr_spark()