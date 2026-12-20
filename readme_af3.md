# 세팅
- 생성
```
    # 생성
    docker compose up -d --build
    # 로그
    docker compose logs -f airflow


    # 해제
    docker compose down

    # mysql 
    docker run -d --name mysql-local -e MYSQL_ROOT_PASSWORD=1234 -p 3306:3306 -v mysql-data:/var/lib/mysql mysql:8.4
```

- 접속
```
    http://localhost:8080
```

- 비번 확인
```
    docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

# airflow 특징
## 특징
```
구분	주요 특징
Airflow 1.x	Operator 중심의 DAG 작성
Airflow 2.x	TaskFlow API 도입, Python 함수 기반 DAG 작성
Airflow 3.x	Task SDK 도입, 공개 인터페이스 표준화, 실행 환경 분리
```
## TaskFlow API
- Python 함수 중심의 직관적인 코드 작성
- 반복적인 Operator 객체 생성 코드 감소
- 함수의 인자와 반환값을 활용한 데이터 전달
- XCom 자동 처리
- Task 간 의존성 자동 설정
- ETL 파이프라인의 가독성 및 유지보수성 향상

## 스타일
- Operator 방식: Airflow의 기본적인 Task 생성 원리 이해
- TaskFlow 방식: Python 함수 중심의 워크플로우 작성
```
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
```
- Task SDK 및 Hybrid 방식: Airflow 3의 공개 인터페이스 + 전용 Operator를 함께 활용
```
# 주요 import 경로 변경
# Airflow 2에서는 DAG, Task, Context 관련 기능을 서로 다른 모듈에서 가져왔지만, Airflow 3에서는 airflow.sdk라는 공개 인터페이스로 통합하여 제공
# Airflow 내부 구현이 변경되더라도 사용자가 작성한 DAG 코드에 미치는 영향을 최소화하고, 버전 간 호환성과 유지보수성을 높이는 것이 목적
# 정리하면 TaskFlow API는 Airflow 2.0에서 처음 도입되었고, Airflow 3.0에서는 Task SDK를 통해 DAG 작성과 Task 실행 인터페이스를 표준화
from airflow.sdk import dag, task, get_current_context
```

## 위치 변경
```
기능	        Airflow 2	                                    Airflow 3
DAG 클래스	    airflow.DAG	                                    airflow.sdk.DAG
DAG 데코레이터   airflow.decorators.dag	                         airflow.sdk.dag
Task 데코레이터	 airflow.decorators.task	                     airflow.sdk.task
Context 조회	airflow.operators.python.get_current_context	airflow.sdk.get_current_context
Variable	    airflow.models.Variable	                        airflow.sdk.Variable
Connection	    airflow.models.Connection	                    airflow.sdk.Connection
TriggerRule	    airflow.utils.trigger_rule.TriggerRule	        airflow.sdk.TriggerRule
```