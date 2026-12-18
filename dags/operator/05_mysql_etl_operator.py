"""Operator | 센서 데이터 ETL 및 MySQL 적재"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: 하나의 DAG에서 센서 데이터의 Extract, Transform, Load를 구성하고 MySQL 적재 및 재시도 원리를 익힌다.
# 핵심: PythonOperator 간 명시적 xcom_pull 및 SQLExecuteQueryOperator를 결합하는 Operator 중심 패턴.
# 실행 흐름: create_table → extract → transform → load
# 확인 포인트: 센서 3건과 화씨 68.0/77.9/86.0 변환, MySQL sensor_readings를 확인한다. XCom은 소량의 실습 데이터용이다.
# 공통 원칙: DAG 파싱은 그래프를 구성하고, Task 런타임은 실제 업무를 실행한다.
# 비교 학습: 동일 주제의 _taskflow 버전과 4~5번 코드를 비교한다.
# =============================================================================
# 1. 모듈 가져오기
# 시간 간격을 표현하는 표준 라이브러리. retry_delay 값을 생성할 때 사용한다.
from datetime import timedelta

import pendulum  # 시간대가 있는 날짜·시간 객체를 생성하여 DAG 시간대를 명시한다.
# Airflow 3 공개 Task SDK의 @dag 데코레이터. 함수를 DAG 팩토리로 만든다.
from airflow.sdk import dag
# Python 함수를 Task로 실행하는 전용 Operator. python_callable에 함수를 연결한다.
from airflow.providers.standard.operators.python import PythonOperator
# Connection을 통해 SQL을 실행하는 공통 SQL Provider의 전용 Operator.
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
# 공통 테이블 생성 SQL 및 추출·변환·적재 업무 함수를 가져온다. 양쪽 스타일의 업무 로직은 동일하다.
from course_shared.sensor import CREATE_SENSOR_TABLE, extract_rows, transform_rows, load_rows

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
    dag_id="05_mysql_etl_operator",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="센서 데이터 ETL 및 MySQL 적재 (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["etl", "mysql", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def mysql_etl():
    # 4. Task 정의: 업무 함수와 XCom 명시적 연결
    # Extract용 PythonOperator의 콜백을 정의한다. Task 실행 Context를 **kwargs로 전달받는다.
    def _extract(**kwargs):
        return extract_rows(kwargs)  # Context를 공통 센서 추출 함수에 전달하고 소량의 결과 리스트를 반환하여 XCom에 저장한다.

    # Transform용 PythonOperator의 콜백. 이전 Task 결과 또는 상위 DAG conf를 읽는 단계다.
    def _transform(**kwargs):
        # 현재 DAG Run의 extract Task가 저장한 반환값 XCom을 명시적으로 조회한다.
        rows = kwargs["ti"].xcom_pull(task_ids="extract")
        return transform_rows(rows)  # 공통 함수로 섭씨→화씨 변환을 수행하고 결과 리스트를 반환한다.

    # Load용 PythonOperator 콜백을 정의한다. Task 실행 Context에서 필요한 데이터를 얻는다.
    def _load(**kwargs):
        # transform Task의 반환 XCom 데이터를 현재 DAG Run에서 가져온다.
        rows = kwargs["ti"].xcom_pull(task_ids="transform")
        load_rows(rows)  # 공통 MySQL 적재 함수를 실행한다. Hook과 파라미터 바인딩, 트랜잭션은 공통 함수가 담당한다.

    # SQL 전용 Operator를 생성하여 센서 테이블이 없을 경우 생성하도록 한다.
    create_table = SQLExecuteQueryOperator(
        # Task ID, Airflow Connection ID, 실행할 CREATE TABLE SQL을 설정한다.
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )
    # extract Task에 일반 Python 콜백을 지정한다. Task 런타임에만 업무 로직이 실행된다.
    extract = PythonOperator(task_id="extract", python_callable=_extract)
    # transform Task에 일반 Python 콜백을 지정한다.
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    load = PythonOperator(task_id="load", python_callable=_load)  # load Task에 일반 Python 콜백을 지정한다.

    # 5. 실행 순서 정의
    create_table >> extract >> transform >> load  # 테이블이 준비된 후 추출 → 변환 → 적재를 순서대로 실행한다.


# 6. DAG 객체 생성
mysql_etl_dag = mysql_etl()  # 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
