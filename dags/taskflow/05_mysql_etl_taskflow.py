"""TaskFlow | 센서 데이터 ETL 및 MySQL 적재"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Hybrid (TaskFlow + 전용 Operator) + Task SDK
# 목표: 하나의 DAG에서 센서 데이터의 Extract, Transform, Load를 구성하고 MySQL 적재 및 재시도 원리를 익힌다.
# 핵심: Hybrid: SQL 전용 Operator로 테이블을 만들고 @task 반환값·인자로 ETL 데이터 흐름을 정의한다.
# 실행 흐름: create_table → extract → transform → load
# 확인 포인트: 센서 3건과 화씨 68.0/77.9/86.0 변환, MySQL sensor_readings를 확인한다. XCom은 소량의 실습 데이터용이다.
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
    dag_id="05_mysql_etl_taskflow",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="센서 데이터 ETL 및 MySQL 적재 (TaskFlow)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["etl", "mysql", "taskflow"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def mysql_etl():
    # 4. Task 정의: SQL은 전용 Operator, Python은 @task
    # SQL 전용 Operator를 생성하여 센서 테이블이 없을 경우 생성하도록 한다.
    create_table = SQLExecuteQueryOperator(
        # Task ID, Airflow Connection ID, 실행할 CREATE TABLE SQL을 설정한다.
        task_id="create_table", conn_id="mysql_default", sql=CREATE_SENSOR_TABLE,
    )

    # Python 함수를 TaskFlow Task로 변환하고 고유 task_id를 지정한다. 반환값은 기본적으로 XCom으로 전달될 수 있다.
    @task(task_id="extract")
    # 추출 Task의 Python 업무 함수를 정의한다. 데코레이터 적용 후 호출하면 Task가 구성되고 본문은 런타임에 실행된다.
    def extract():
        # Task 실행 시 SDK Context를 읽어 합성 데이터를 생성하고 반환값 XCom으로 전달한다.
        return extract_rows(get_current_context())

    # Python 함수를 TaskFlow Task로 변환하고 고유 task_id를 지정한다. 반환값은 기본적으로 XCom으로 전달될 수 있다.
    @task(task_id="transform")
    # 변환 Task의 함수 본문을 정의한다. 인자로 받은 데이터는 런타임에 이전 Task의 실제 반환값으로 해석된다.
    def transform(rows):
        return transform_rows(rows)  # 공통 함수로 섭씨→화씨 변환을 수행하고 결과 리스트를 반환한다.

    # Python 함수를 TaskFlow Task로 변환하고 고유 task_id를 지정한다. 반환값은 기본적으로 XCom으로 전달될 수 있다.
    @task(task_id="load")
    # 적재 Task의 함수 본문을 정의한다. 실제 DB I/O는 Task 실행 시 수행한다.
    def load(rows):
        load_rows(rows)  # 공통 MySQL 적재 함수를 실행한다. Hook과 파라미터 바인딩, 트랜잭션은 공통 함수가 담당한다.

    # 5. Task 생성 및 데이터 흐름 정의
    raw = extract()  # extract Task 생성 및 반환 XComArg 획득. 여기서 MySQL·센서 작업을 실제 실행하지 않는다.
    processed = transform(raw)  # 변환 Task에 raw XComArg를 연결한다. 실행 시 추출 결과가 인자로 전달되며 의존성이 자동 설정된다.
    load(processed)  # Load Task를 생성하면서 변환 결과 XComArg를 인자로 연결한다. transform 성공 후 실제 데이터를 적재한다.
    create_table >> raw  # create_table 성공 뒤 extract 실행. raw는 extract의 XComArg이며 >>는 데이터가 아니라 의존성을 추가한다.


# 6. DAG 객체 생성
mysql_etl_dag = mysql_etl()  # 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
