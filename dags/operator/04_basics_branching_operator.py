"""Operator | 조건 분기 및 Trigger Rule"""
# =============================================================================
# 실습 방향성 / 학습 목표
# 작성 스타일: Operator 중심 + Task SDK
# 목표: 조건에 따라 경로를 선택하고, skipped 상태가 존재할 때 합류 Task의 실행 조건을 설정하는 방법을 익힌다.
# 핵심: BranchPythonOperator, PythonOperator, EmptyOperator, TriggerRule로 분기를 구현한다.
# 실행 흐름: start → branch → (process 또는 skip) → end
# 확인 포인트: Graph에서 선택한 경로(success), 미선택 경로(skipped), 합류 end(success)를 확인한다. 'skip'은 Task ID이다.
# 공통 원칙: DAG 파싱은 그래프를 구성하고, Task 런타임은 실제 업무를 실행한다.
# 비교 학습: 동일 주제의 _taskflow 버전과 4~5번 코드를 비교한다.
# =============================================================================
# 1. 모듈 가져오기
# 시간 간격을 표현하는 표준 라이브러리. retry_delay 값을 생성할 때 사용한다.
from datetime import timedelta
import random  # 예제에서 두 분기 중 하나를 무작위 선택한다. 실제 업무에서는 명확한 업무 조건을 사용한다.

import pendulum  # 시간대가 있는 날짜·시간 객체를 생성하여 DAG 시간대를 명시한다.
# DAG 정의와 상위 Task 상태에 따른 실행 조건을 공개 SDK에서 가져온다.
from airflow.sdk import dag, TriggerRule
# 실제 업무 처리를 하지 않는 Task. 시작·분기·합류 같은 그래프 구조 표현에 사용한다.
from airflow.providers.standard.operators.empty import EmptyOperator
# 일반 Python 작업과 반환 Task ID에 따라 실행 경로를 선택하는 분기 Operator를 가져온다.
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator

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
    dag_id="04_basics_branching_operator",  # Airflow UI 및 실행 API에서 DAG를 식별하는 고유 ID. 비교용으로 스타일 접미사를 붙인다.
    description="조건 분기 및 Trigger Rule (Operator)",  # DAG 목적을 UI에서 파악할 수 있도록 설명 문자열을 설정한다.
    default_args=default_args,  # 앞서 선언한 공통 인자를 DAG 내부 Task들에 적용한다.
    schedule="@daily",  # DAG 시간대 기준 일별 자동 실행 일정을 설정한다. 실제 실행 시각은 Timetable과 Scheduler에 따른다.
    # 시간대가 있는 스케줄 시작 기준점. Task가 반드시 이 시각에 실제 실행된다는 의미는 아니다.
    start_date=pendulum.datetime(2026, 6, 29, tz=KST),
    catchup=False,  # 스케줄러가 시작일 이후 누락된 과거의 모든 스케줄을 자동 소급 실행하지 않도록 한다.
    tags=["branch", "trigger_rule", "operator"],  # UI에서 DAG를 검색·필터링하기 위한 분류 태그. 스케줄과 실행에는 영향을 주지 않는다.
)
# DAG 팩토리 본문. 파싱 시 Task 객체 및 그래프를 구성한다. 내부에 정의한 업무 함수는 Task 런타임에 실행된다.
def basics_branching():
    # 4. Task 정의: 분기 함수는 다음에 실행할 task_id를 반환
    # BranchPythonOperator가 실행할 분기 판단 함수. 다음 Task ID를 반환해야 한다.
    def _branch_cb():
        # 두 후보 Task ID 중 하나를 무작위 선택한다. 선택은 DAG 파싱 때가 아닌 Task 실행 때 이루어진다.
        selected = random.choice(["process", "skip"])
        print(f"선택된 분기: {selected}")  # 실행 경로를 로그에 기록하여 Graph의 Task 상태와 비교한다.
        return selected  # 실행할 downstream Task의 정확한 task_id를 반환한다. 선택되지 않은 경로는 skipped 처리된다.

    # process 경로가 선택되었을 때 실행할 업무 콜백을 정의한다.
    def _process_cb():
        print("process Task 수행")  # process 경로의 실제 Task 실행 여부를 로그로 확인한다.

    start = EmptyOperator(task_id="start")  # 업무 로직 없이 워크플로우의 시작 노드를 표현한다.
    # 분기 판단 콜백과 branch Task를 연결한다. 반환 Task ID에 따라 하위 경로를 선택한다.
    branch = BranchPythonOperator(task_id="branch", python_callable=_branch_cb)
    # process 경로의 업무 Python Task를 생성한다.
    process = PythonOperator(task_id="process", python_callable=_process_cb)
    skip = EmptyOperator(task_id="skip")  # 업무 처리 없이 지나가는 경로를 표현한다. 선택되면 이 Task 자체는 success가 될 수 있다.
    # 분기 이후 합류 노드. 선택된 경로의 실행 결과에 따라 합류 조건을 검사한다.
    end = EmptyOperator(
        task_id="end",  # Operator가 생성할 Task의 DAG 내부 고유 식별자를 지정한다.
        # 직접 상위 Task 중 실패/upstream_failed가 없고 최소 하나가 success일 때 실행한다. 다른 분기는 skipped여도 된다.
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 5. 의존성 정의: 선택하지 않은 분기는 skipped
    start >> branch  # 업무 없는 시작 Task가 완료된 뒤 분기 판단 Task를 실행한다.
    branch >> [process, skip] >> end  # 분기 뒤 두 후보 Task를 정의하고 둘을 end에 연결한다. 분기 반환값에 따라 한 경로만 실행된다.


# 6. DAG 객체 생성
# 모듈 파싱 시 DAG 팩토리를 호출해 DAG 인스턴스를 생성·등록한다. Task의 실제 업무 함수는 실행되지 않는다.
basics_branching_dag = basics_branching()
