"""TaskFlow | Bash 명령 실행 및 순차 의존성"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: TaskFlow + Task SDK
# 목표: 가장 단순한 3개 Bash 작업을 통해 DAG와 Task의 차이, 순차 실행 관계를 익힌다.
# 핵심: @task.bash가 반환한 문자열을 Bash 셸에서 실행하며, 함수 호출 시 Task를 등록하는 패턴 습득.
# 실행 흐름: date → sleep 5 → echo
# 확인 포인트: Graph의 Task 3개와 각 Task 로그를 확인한다. sleep은 현재 Task의 실행만 5초 지연한다.
# 공통 원칙: DAG 파싱은 그래프를 구성하고, Task 런타임은 실제 업무를 실행한다.
# 비교 학습: 동일 주제의 _operator 버전과 4~5번 코드를 비교한다.
# =============================================================================
# 1. 모듈 가져오기
# 시간 간격을 표현하는 표준 라이브러리. retry_delay 값을 생성할 때 사용한다.
from datetime import timedelta

import pendulum  # 시간대가 있는 날짜·시간 객체를 생성하여 DAG 시간대를 명시한다.
# 공개 Task SDK에서 DAG 작성용 @dag와 TaskFlow의 @task 데코레이터를 가져온다.
from airflow.sdk import dag, task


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
    dag_id="01_basics_bash_taskflow",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="Bash 명령 실행 및 순차 의존성 (TaskFlow)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["bash", "basic", "taskflow"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def basics_bash():
    # 4. Task 정의: 반환 문자열이 실제 Bash 명령
    # TaskFlow의 Bash 데코레이터. 함수 반환 문자열을 Bash 명령으로 실행하며 task_id는 DAG 안의 고유 Task ID다.
    @task.bash(task_id="date-print")
    # Worker에서 실행할 날짜 조회 Bash 명령을 반환하는 Python 함수를 정의한다.
    def date_print():
        return "date"  # Python에서 date를 실행하는 것이 아니라, Worker가 실행할 Bash 명령 문자열을 반환한다.

    # TaskFlow의 Bash 데코레이터. 함수 반환 문자열을 Bash 명령으로 실행하며 task_id는 DAG 안의 고유 Task ID다.
    @task.bash(task_id="sleep")
    # Worker에서 5초 대기를 수행할 Bash 명령 문자열 생성 함수를 정의한다.
    def sleep():
        return "sleep 5"  # Bash가 실행할 5초 대기 명령을 반환한다.

    # TaskFlow의 Bash 데코레이터. 함수 반환 문자열을 Bash 명령으로 실행하며 task_id는 DAG 안의 고유 Task ID다.
    @task.bash(task_id="echo-print")
    # Worker에서 메시지를 출력할 Bash 명령 문자열 생성 함수를 정의한다.
    def echo_print():
        return 'echo "hello airflow task"'  # Bash가 화면/로그에 출력할 문자열을 포함한 명령을 반환한다.

    # 5. Task 생성 및 실행 순서 정의
    t1 = date_print()  # 데코레이터가 적용된 함수를 호출하여 date-print Task 및 출력 참조(XComArg)를 만든다. 실제 명령은 아직 실행되지 않는다.
    t2 = sleep()  # sleep Task를 DAG에 등록하고 출력 참조를 변수 t2로 받는다.
    t3 = echo_print()  # echo-print Task를 DAG에 등록하고 출력 참조를 변수 t3로 받는다.

    t1 >> t2 >> t3  # Task 실행 의존성을 t1 → t2 → t3으로 설정한다. 기본적으로 앞 Task 성공 후 다음 Task가 실행된다.


# 6. DAG 객체 생성
basics_bash_dag = basics_bash()  # 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
