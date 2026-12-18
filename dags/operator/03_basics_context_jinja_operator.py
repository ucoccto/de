"""Operator | Context, Jinja 템플릿 및 Macro"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: 런타임 정보로 Bash 명령을 동적으로 구성하는 Jinja 템플릿, Macro와 Python Context 접근을 비교한다.
# 핵심: BashOperator의 templated bash_command와 PythonOperator의 Context 전달을 비교한다.
# 실행 흐름: jinja_used_task → jinja_macro_task → jinja_python_task
# 확인 포인트: Task 로그의 기준일, Task ID, 일주일 전 날짜, 난수를 확인한다. 수동 실행에서는 ds가 없을 수 있다.
# 공통 원칙: DAG 파싱은 그래프를 구성하고, Task 런타임은 실제 업무를 실행한다.
# 비교 학습: 동일 주제의 _taskflow 버전과 4~5번 코드를 비교한다.
# =============================================================================
# 1. 모듈 가져오기
# 시간 간격을 표현하는 표준 라이브러리. retry_delay 값을 생성할 때 사용한다.
from datetime import timedelta

import pendulum  # 시간대가 있는 날짜·시간 객체를 생성하여 DAG 시간대를 명시한다.
# Airflow 3 공개 Task SDK의 @dag 데코레이터. 함수를 DAG 팩토리로 만든다.
from airflow.sdk import dag
# Standard Provider의 Bash 실행 전용 Operator. 명령을 bash_command로 지정한다.
from airflow.providers.standard.operators.bash import BashOperator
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
    # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    dag_id="03_basics_context_jinja_operator",
    description="Context, Jinja 템플릿 및 Macro (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="0 9 * * *",  # Cron 표현식: DAG 시간대 기준 매일 오전 9시 자동 스케줄을 설정한다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["context", "jinja", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def basics_context_jinja():
    # 4. Task 정의: Jinja, Macro, Python Context
    # PythonOperator가 호출할 콜백. Jinja 대신 Python Context로 날짜 정보를 확인한다.
    def _print_cb(**kwargs):
        ds = kwargs.get("ds")  # Task 실행 Context의 ds 날짜 문자열을 조회한다(없으면 None).
        if ds is None:  # ds가 없는 실행을 위한 방어 조건을 검사한다.
            # 논리 날짜가 없는 경우 DAG Run 시작일을 출력용 문자열로 변환한다.
            ds = kwargs["dag_run"].start_date.strftime("%Y-%m-%d")
        print(f"ds 출력: {ds}")  # Python에서 Context를 읽은 결과를 Task 로그로 남긴다.

    # Bash 명령 및 Context Jinja 템플릿을 사용하는 첫 번째 Task 객체를 정의한다.
    t1 = BashOperator(
        task_id="jinja_used_task",  # Operator가 생성할 Task의 DAG 내부 고유 식별자를 지정한다.
        # BashOperator의 템플릿 필드. Airflow가 실행 전에 Jinja 표현식을 렌더링한 후 셸에서 실행한다.
        bash_command=(
            # Jinja ds를 출력하며 값이 없거나 비어 있으면 DAG Run 시작일의 ds 포맷을 사용한다. 세미콜론은 Bash 명령 구분자.
            "echo '기준일 {{ ds | default(dag_run.start_date | ds, true) }}'; "
            "echo 'Task ID {{ ti.task_id }}'"  # Jinja Context의 현재 Task ID를 명령 문자열에 삽입한다.
        ),
    )
    # Jinja Macro를 사용해 동적으로 Bash 문자열을 구성하는 두 번째 Task 객체를 정의한다.
    t2 = BashOperator(
        task_id="jinja_macro_task",  # Operator가 생성할 Task의 DAG 내부 고유 식별자를 지정한다.
        # BashOperator의 템플릿 필드. Airflow가 실행 전에 Jinja 표현식을 렌더링한 후 셸에서 실행한다.
        bash_command=(
            # ds_add Macro로 기준 날짜에서 7일을 빼고 그 결과를 Bash 문자열에 삽입한다.
            "echo '일주일 전 {{ macros.ds_add(ds | default(dag_run.start_date | ds, true), -7) }}'; "
            "echo '난수 {{ macros.random() }}'"  # Jinja Macro로 난수를 생성하고 렌더링된 값이 Bash echo 로그에 출력된다.
        ),
    )
    # Python Context 접근을 실습하는 세 번째 Task를 콜백과 연결한다.
    t3 = PythonOperator(task_id="jinja_python_task", python_callable=_print_cb)

    # 5. 실행 순서 정의
    t1 >> t2 >> t3  # Task 실행 의존성을 t1 → t2 → t3으로 설정한다. 기본적으로 앞 Task 성공 후 다음 Task가 실행된다.


# 6. DAG 객체 생성
# 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
basics_context_jinja_dag = basics_context_jinja()
