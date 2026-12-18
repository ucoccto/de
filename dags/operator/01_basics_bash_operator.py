"""Operator | Bash 명령 실행 및 순차 의존성"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: 가장 단순한 3개 Bash 작업을 통해 DAG와 Task의 차이, 순차 실행 관계를 익힌다.
# 핵심: BashOperator의 task_id, bash_command, 객체 생성 및 >> 패턴 습득.
# 실행 흐름: date → sleep 5 → echo
# 확인 포인트: Graph의 Task 3개와 각 Task 로그를 확인한다. sleep은 현재 Task의 실행만 5초 지연한다.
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

# 2. 전역변수 및 Task 공통 기본값
KST = pendulum.timezone("Asia/Seoul")  # DAG의 기준 시간대를 한국 표준시(KST)로 지정한다.
# 이 DAG에 속한 Task의 공통 기본 인자. 각 Task에서 필요한 경우 재정의할 수 있다.
default_args = {
    "owner": "aic-de1-admin",  # Task 소유자 메타데이터이며 실행 권한 또는 로그인 계정을 변경하는 설정은 아니다.
    "depends_on_past": False,  # 현재 Task가 이전 DAG Run의 같은 Task 성공을 기다리도록 강제하지 않는다.
    "retries": 1,  # Task 실패 시 최초 시도 외에 최대 1회 추가 재시도를 허용한다.
    "retry_delay": timedelta(minutes=5),  # 실패 후 재시도할 수 있을 때까지의 기본 대기 시간은 5분이다.
}


# 3. DAG 정의
# 아래 함수를 DAG 팩토리로 변환한다. 이 부분에서 DAG의 설정을 선언한다.
@dag(
    dag_id="01_basics_bash_operator",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="Bash 명령 실행 및 순차 의존성 (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["bash", "basic", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def basics_bash():
    # 4. Task 정의: BashOperator에 실행할 명령 지정
    # date-print Task 생성. Bash의 date 명령으로 Worker 환경의 현재 날짜·시간을 로그에 출력한다.
    t1 = BashOperator(task_id="date-print", bash_command="date")
    t2 = BashOperator(task_id="sleep", bash_command="sleep 5")  # sleep Task 생성. 셸을 5초 동안 대기시키고 정상 종료한다.
    # echo-print Task 생성. Bash echo로 인사 문자열을 출력한다.
    t3 = BashOperator(task_id="echo-print", bash_command='echo "hello airflow task"')

    # 5. 실행 순서 정의
    t1 >> t2 >> t3  # Task 실행 의존성을 t1 → t2 → t3으로 설정한다. 기본적으로 앞 Task 성공 후 다음 Task가 실행된다.


# 6. DAG 객체 생성
basics_bash_dag = basics_bash()  # 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
