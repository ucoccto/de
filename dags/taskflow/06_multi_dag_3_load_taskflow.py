"""TaskFlow | Load 전용 DAG: CSV → MySQL"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Hybrid (TaskFlow + 전용 Operator) + Task SDK
# 목표: 상위 Transform DAG에서 받은 CSV 경로로 MySQL 적재를 완료하며, DAG 간 데이터 전달과 단일 Task 의존성을 구분한다.
# 핵심: Hybrid: 전용 SQL Operator와 @task를 >>로 연결하고 Task SDK로 DAG Run conf를 읽는다.
# 실행 흐름: create_table → load
# 기존에 등록된 DAG는 UI에서 pause를 해제해야 한다.
# 확인 포인트: schedule=None; csv_path를 전달받아 sensor_readings에 적재하고 테이블을 조회한다.
# 공통 원칙: DAG 파싱은 그래프를 구성하고, Task 런타임은 실제 업무를 실행한다.
# 비교 학습: 동일 주제의 _operator 버전과 4~5번 코드를 비교한다.
# =============================================================================
# 1. 모듈 가져오기
# 시간 간격을 표현하는 표준 라이브러리. retry_delay 값을 생성할 때 사용한다.
from datetime import timedelta

import pendulum  # 시간대가 있는 날짜·시간 객체를 생성하여 DAG 시간대를 명시한다.
# @dag, @task와 Task 실행 시점의 Context를 읽는 SDK 함수를 가져온다.
from airflow.sdk import dag, task, get_current_context
# Connection을 통해 SQL을 실행하는 공통 SQL Provider의 전용 Operator.
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
# 테이블 생성 SQL, CSV→MySQL 적재 및 conf 경로 검증 함수를 가져온다.
from course_shared.sensor import CREATE_SENSOR_TABLE, load_csv, required_conf

# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # DAG의 기준 시간대를 한국 표준시(KST)로 지정한다.
# 이 DAG에 속한 Task의 공통 기본 인자. 각 Task에서 필요한 경우 재정의할 수 있다.
default_args = {
    "owner": "aic-de1-admin",  # Task 소유자 메타데이터이며 실행 권한 또는 로그인 계정을 변경하는 설정은 아니다.
    "depends_on_past": False,  # 현재 Task가 이전 DAG Run의 같은 Task 성공을 기다리도록 강제하지 않는다.
    "retries": 1,  # Task 실패 시 최초 시도 외에 최대 1회 추가 재시도를 허용한다.
    "retry_delay": timedelta(minutes=1),  # 실패 후 재시도할 수 있을 때까지의 기본 대기 시간은 1분이다.
}


# 3. DAG 정의
# 아래 함수를 DAG 팩토리로 변환한다. 이 부분에서 DAG의 설정을 선언한다.
@dag(
    dag_id="06_multi_dag_3_load_taskflow",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="Load 전용 DAG: CSV → MySQL (TaskFlow)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    is_paused_upon_creation=False,  # 새 Transform/Load DAG는 활성 상태로 등록한다. 기존 DB의 pause 상태는 UI/CLI에서 해제한다.
    schedule=None,  # 자동 스케줄을 만들지 않는다. 상위 DAG나 UI/CLI 등의 명시적 Trigger로 실행한다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["etl", "load", "taskflow"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def multi_dag_3_load():
    # 4. Task 정의: CSV 경로를 dag_run.conf에서 얻어 MySQL 적재
    # SQL 전용 Operator를 생성하여 센서 테이블이 없을 경우 생성하도록 한다.
    create_table = SQLExecuteQueryOperator(
        # Task ID, Airflow Connection ID, 실행할 CREATE TABLE SQL을 설정한다.
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )

    # Python 함수를 TaskFlow Task로 변환하고 고유 task_id를 지정한다. 반환값은 기본적으로 XCom으로 전달될 수 있다.
    @task(task_id="load")
    # 적재 Task의 함수 본문을 정의한다. 실제 DB I/O는 Task 실행 시 수행한다.
    def load():
        context = get_current_context()  # Task SDK를 통해 현재 Task의 실행 Context를 취득한다. DAG 파싱 중에는 호출하지 않는다.
        csv_path = required_conf(context, "csv_path")  # 상위 DAG Run의 conf에서 CSV 경로를 조회하고 경로가 없으면 오류 처리한다.
        load_csv(csv_path)  # 공유 CSV를 읽어 공통 Load 함수로 MySQL에 적재한다.

    # 5. Task 생성 및 실행 순서 정의
    loaded = load()  # Load Task를 DAG에 등록한다. 실제 파일 읽기 및 DB 작업은 배정된 Task 실행 시 이루어진다.
    create_table >> loaded  # 테이블 생성 Task와 load Task의 XComArg를 >>로 연결한다. 테이블 생성 결과를 함수 인자로 보내지는 않는다.


# 6. DAG 객체 생성
# 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
multi_dag_3_load_dag = multi_dag_3_load()
