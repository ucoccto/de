"""Operator | Extract 전용 DAG: JSON 저장 후 Transform 호출"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: ETL을 여러 DAG로 분리하고 공유 저장소와 DAG Run conf를 사용해 Extract 결과를 다음 DAG로 넘긴다.
# 핵심: PythonOperator가 반환한 경로를 Jinja xcom_pull로 읽어 TriggerDagRunOperator의 conf에 넣는다.
# 실행 흐름: extract → trigger_transform → Transform DAG
# 확인 포인트: 공유 경로에 sensor.json을 생성한다. 세 DAG를 모두 활성화하고 Extract만 실행한다.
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
# 다른 DAG의 DAG Run을 생성하는 전용 Operator. conf로 작은 설정값을 전달할 수 있다.
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
# 합성 센서 데이터 생성 및 공유 저장소 JSON 쓰기 함수를 가져온다.
from course_shared.sensor import extract_rows, save_json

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
    # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    dag_id="06_multi_dag_1_extract_operator",
    # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    description="Extract 전용 DAG: JSON 저장 후 Transform 호출 (Operator)",
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["etl", "extract", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def multi_dag_1_extract():
    # 4. Task 정의: JSON 파일은 공유 저장소에 쓰고 경로만 반환
    # Extract용 PythonOperator의 콜백을 정의한다. Task 실행 Context를 **kwargs로 전달받는다.
    def _extract(**kwargs):
        context = kwargs  # PythonOperator가 전달한 실행 Context 전체를 읽기 쉽도록 context 변수에 할당한다.
        # 합성 센서 데이터를 생성해 실행별 공유 JSON 파일로 저장한다. 파일 내용이 아닌 경로 문자열만 반환한다.
        return save_json(extract_rows(context), context)

    # extract Task에 일반 Python 콜백을 지정한다. Task 런타임에만 업무 로직이 실행된다.
    extract = PythonOperator(task_id="extract", python_callable=_extract)
    # 후속 DAG Run을 생성하는 Task를 정의한다. DAG 간 연결은 같은 DAG의 >>와 구분된다.
    trigger = TriggerDagRunOperator(
        task_id="trigger_transform",  # Operator가 생성할 Task의 DAG 내부 고유 식별자를 지정한다.
        # 호출할 대상 DAG의 고유 ID를 지정한다. 같은 작성 스타일의 후속 DAG로 연결한다.
        trigger_dag_id="06_multi_dag_2_transform_operator",
        # templated conf의 Jinja에서 extract 반환값 XCom을 조회하여 대상 DAG에 JSON 경로를 넘긴다.
        conf={"json_path": "{{ ti.xcom_pull(task_ids='extract') }}"},
        trigger_run_id="from__{{ run_id }}",  # 현재 부모 Run ID를 Jinja로 삽입하여 자식 Run 식별자를 일정하게 생성한다.
        reset_dag_run=False,  # 같은 Run ID의 기존 자식 DAG Run을 자동 초기화하거나 재실행하지 않는다.
        # 지정된 자식 DAG Run이 이미 존재할 경우 중복 생성 대신 Trigger Task를 skipped 처리하도록 한다.
        skip_when_already_exists=True,
        logical_date=None,  # 후속 DAG는 부모 Run ID와 파일 경로로 연결하며 별도의 논리 날짜를 강제하지 않는다.
        fail_when_dag_is_paused=True,  # 대상 DAG의 pause 상태를 성공으로 숨기지 않고 오류로 확인한다.
        wait_for_completion=False,  # 자식 DAG Run 생성 후 그 종료까지 대기하지 않는다. 부모 성공은 자식 DAG 성공을 보장하지 않는다.
    )

    # 5. 의존성 정의: 다음 DAG는 conf로 경로를 전달받음
    extract >> trigger  # JSON 저장 작업이 성공하면 Transform DAG를 호출한다. 파일 경로 전달은 conf가 담당한다.


# 6. DAG 객체 생성
# 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
multi_dag_1_extract_dag = multi_dag_1_extract()
