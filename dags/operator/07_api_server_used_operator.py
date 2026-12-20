"""Operator | 합성 고객 데이터 및 FastAPI 연계"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: MySQL의 합성 데이터를 조회하고 FastAPI의 모의 신용점수 API를 호출한 후 결과를 DB에 반영하는 파이프라인을 익힌다.
# 핵심: PythonOperator와 명시적 XCom pull로 DB 조회, API 호출, 결과 적재 흐름을 연결한다.
# 실행 흐름: task_create_dummy_data → task_extract_data → task_api_service_data → task_load_users_data
# 확인 포인트: demo_credit_users의 credit_score 및 grade를 확인한다. 서버는 난수를 사용하므로 결과는 매번 달라질 수 있다. 실제 고객 데이터는 사용하지 않는다.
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
# demo_credit_users 준비·조회, FastAPI 호출, 점수 및 등급 갱신 공통 함수를 가져온다.
from course_shared.api import create_dummy_data, extract_user_data, call_demo_api, load_user_results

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
    dag_id="07_api_server_used_operator",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="합성 고객 데이터 및 FastAPI 연계 (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["etl", "api", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def api_server_used():
    # 4. Task 정의: 합성 데이터 생성 → 조회 → API → 결과 업데이트
    # 합성 사용자 테이블과 데이터를 만들기 위한 일반 Python 콜백을 정의한다.
    def _create_dummy_data():
        create_dummy_data()  # 공통 함수에서 demo_credit_users 테이블 생성과 합성 데이터 upsert를 수행한다. 반환 데이터가 없는 선행 작업이다.

    # MySQL에서 API 입력용 합성 사용자 데이터를 조회하는 콜백을 정의한다.
    def _extract_user_data():
        return extract_user_data()  # user_id, income, loan_amt 리스트를 반환 XCom으로 전달한다.

    # API 호출용 PythonOperator 콜백. 이전 조회 결과를 XCom에서 읽는다.
    def _api_service_call(**kwargs):
        # 조회 Task의 반환 XCom을 명시적으로 읽어 API 요청용 데이터로 사용한다.
        users = kwargs["ti"].xcom_pull(task_ids="task_extract_data")
        return call_demo_api(users)  # 공통 함수가 최상위 JSON 배열을 /predict에 POST하고 응답 배열을 검증한다.

    # API 결과를 MySQL에 반영하는 일반 Python 콜백을 정의한다.
    def _load_user_results(**kwargs):
        # API 호출 Task에서 반환된 결과 XCom을 명시적으로 읽는다.
        results = kwargs["ti"].xcom_pull(task_ids="task_api_service_data")
        load_user_results(results)  # 공통 MySQL 함수로 user_id별 credit_score 및 grade를 UPDATE한다.

    # 첫 번째 PythonOperator Task 객체를 정의한다.
    t1 = PythonOperator(
        # 합성 데이터 생성 Task ID와 실행 콜백을 지정한다.
        task_id="task_create_dummy_data", python_callable=_create_dummy_data,
    )
    # 두 번째 PythonOperator Task 객체를 정의한다.
    t2 = PythonOperator(
        # 합성 사용자 조회 Task ID와 실행 콜백을 지정한다.
        task_id="task_extract_data", python_callable=_extract_user_data,
        # PythonOperator가 반환값 전체를 자동으로 로그에 출력하지 않게 한다. XCom 저장을 막는 옵션은 아니다.
        show_return_value_in_logs=False,
    )
    # 세 번째 PythonOperator Task 객체를 정의한다.
    t3 = PythonOperator(
        # FastAPI 호출 Task ID와 실행 콜백을 지정한다.
        task_id="task_api_service_data", python_callable=_api_service_call,
        # PythonOperator가 반환값 전체를 자동으로 로그에 출력하지 않게 한다. XCom 저장을 막는 옵션은 아니다.
        show_return_value_in_logs=False,
    )
    # 네 번째 PythonOperator Task 객체를 정의한다.
    t4 = PythonOperator(
        # DB 결과 갱신 Task ID와 실행 콜백을 지정한다.
        task_id="task_load_users_data", python_callable=_load_user_results,
    )

    # 5. 실행 순서 정의
    t1 >> t2 >> t3 >> t4  # 합성 데이터 생성 → DB 조회 → HTTP API → DB 갱신 순서로 Task 실행 의존성을 연결한다.


# 6. DAG 객체 생성
# 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
api_server_used_dag = api_server_used()
