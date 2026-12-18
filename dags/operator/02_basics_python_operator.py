"""Operator | Python 작업과 XCom 데이터 전달"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: Python 작업과 Task 실행 Context를 이해하고, 서로 독립된 Task가 XCom으로 작은 값을 전달하는 원리를 익힌다.
# 핵심: PythonOperator의 python_callable과 **kwargs, 명시적 xcom_pull을 익힌다.
# 실행 흐름: extract_task → transform_task (XCom)
# 확인 포인트: extract의 날짜·run_id 출력과 transform의 동일 문자열 수신을 확인한다. @once는 1회의 자동 실행 일정이다.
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
    dag_id="02_basics_python_operator",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="Python 작업과 XCom 데이터 전달 (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@once",  # 자동으로 한 번 실행하도록 예약한다. 수동 Trigger는 별도로 가능하다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["python", "xcom", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def basics_python():
    # 4. Task 정의: Python 함수와 Operator 연결
    # PythonOperator가 실제 Task 실행 때 호출할 일반 Python 함수. **kwargs로 제공된 Context를 받는다.
    def _extract_cb(**kwargs):
        # 실행 Context는 Airflow가 전달한다.
        ti = kwargs["ti"]  # 현재 TaskInstance 실행 참조. Task ID, XCom 등의 런타임 정보에 접근한다.
        run_id = kwargs["run_id"]  # 현재 DAG Run을 식별하는 run_id 문자열을 조회한다.
        # 스케줄/Timetable에 따른 논리 날짜를 조회한다. 실제 실행 시각이 아니며 수동 실행에서는 없을 수 있다.
        logical_date = kwargs.get("logical_date")
        # 논리 날짜가 없으면 실행 시작일을 출력용 기준으로 사용한다. 이것이 logical_date 자체를 바꾸지는 않는다.
        base = logical_date or kwargs["dag_run"].start_date
        # Context의 ds(YYYY-MM-DD)가 없으면 기준 날짜를 같은 형식의 문자열로 포맷한다.
        ds = kwargs.get("ds") or base.strftime("%Y-%m-%d")
        # Context의 ds_nodash(YYYYMMDD)가 없으면 기준 날짜를 하이픈 없는 형식으로 포맷한다.
        ds_nodash = kwargs.get("ds_nodash") or base.strftime("%Y%m%d")
        # 기준 datetime을 Pendulum 객체로 감싸 KST로 변환한다. 순간은 같고 표현 시간대가 바뀐다.
        kst = pendulum.instance(base).in_timezone(KST)
        # TaskInstance와 논리 날짜를 Task 로그에 출력하여 런타임 Context를 관찰한다.
        print(f"ti = {ti}, logical_date = {logical_date}")
        # 삼항 조건식으로 출력 기준일의 실제 출처를 표시한다.
        print("date_source =", "logical_date" if logical_date is not None else "dag_run.start_date")
        print(f"ds = {ds}, ds_nodash = {ds_nodash}")  # Context에서 얻은 두 날짜 문자열의 포맷 차이를 비교한다.
        # 한국 시간대에서 포맷한 날짜를 출력한다. 원본 Context 날짜와 다를 수 있다.
        print(f"ds_kst = {kst:%Y-%m-%d}, ds_nodash_kst = {kst:%Y%m%d}")
        print(f"run_id = {run_id}")  # 현재 DAG Run ID를 로그에 남겨 실행별 결과를 구분한다.
        # 작은 문자열을 반환한다. Airflow가 기본 return_value XCom으로 저장할 수 있다.
        return f"ds = {ds} ds_nodash = {ds_nodash} run_id = {run_id}"

    # Transform 때 호출될 Python 콜백. Context의 TaskInstance를 사용해 XCom을 읽는다.
    def _transform_cb(**kwargs):
        # 현재 DAG Run의 extract_task에서 반환값 XCom(기본 key=return_value)을 명시적으로 읽는다.
        data = kwargs["ti"].xcom_pull(task_ids="extract_task")
        print(f"Transform: {data}")  # 이전 Task의 반환값을 로그에 출력하여 데이터 전달을 확인한다.

    # extract_task에 추출 콜백 함수 객체를 전달한다. 괄호 없이 함수 참조만 넘긴다.
    t1 = PythonOperator(task_id="extract_task", python_callable=_extract_cb)
    # transform_task에 변환 콜백을 연결한다. 실제 함수는 Task 실행 시 호출된다.
    t2 = PythonOperator(task_id="transform_task", python_callable=_transform_cb)

    # 5. 실행 순서 정의: XCom pull은 별도로 작성
    t1 >> t2  # Task 실행 순서만 연결한다. 데이터 자체를 전달하는 동작은 xcom_pull이 담당한다.


# 6. DAG 객체 생성
basics_python_dag = basics_python()  # 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
