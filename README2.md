# AI 캠퍼스 2기 — Airflow 3 실습 코드

대상: Apache Airflow 3.3.2, Python 기반 데이터 엔지니어링 수업

## 상세 주석판 안내

이번 추가본은 기존 실습 코드의 **실행 로직을 변경하지 않고** 주석을 확장한 강의용 버전이다.

- 18개 DAG의 파일 상단에 실습 방향성, 작성 스타일(Operator / TaskFlow / Hybrid), 목표, 실행 흐름, 확인 포인트, 비교 학습 내용을 추가했다.
- 기존 1~6번 주석 구조를 유지하고 각 의미 있는 Python 코드 줄에 대한 한국어 설명을 추가했다. 괄호 종료·빈 줄 등에는 불필요한 주석을 붙이지 않았다.
- 05~07의 공통 센서 ETL·API 업무 함수와 모의 서버 코드에도 상세 주석을 추가했다. SQL 문자열은 변경하지 않고 직전에 SQL 컬럼·파라미터·동작 의미를 설명한다.
- DAG ID, Task ID, 스케줄, 실행 순서, 데이터 흐름, 업무 로직, 환경 설정은 원래 버전과 같다.
- 원본 ZIP 대비 Python 구문 트리(AST)와 주석을 제외한 토큰을 비교하고, 7개 기존 테스트를 다시 통과했다. 실제 Airflow 및 MySQL 통합 실행은 별도 확인이 필요하다.
- 수업 활용: 1~3 및 6번 공통 패턴은 반복적으로 작성하고, 4~5번을 두 스타일로 비교한다. 01~04는 기본 개념 학습, 05~07은 응용·Hybrid 패턴을 학습한다.

## 1. 교육 목표

같은 워크플로우를 두 방식으로 작성하고 Airflow Graph와 실행 로그에서 결과를 비교한다.

- Operator 중심: Operator 객체, python_callable, 명시적인 XCom pull 및 의존성.
- TaskFlow 중심: `@dag`, `@task`, `@task.bash`, `@task.branch`, 함수 간 데이터 전달.
- Task SDK: Airflow 3의 공개 작성/실행 인터페이스인 `airflow.sdk`를 양쪽에서 사용한다. TaskFlow와 별개의 세 번째 DAG 작성 방식은 아니다.
- Hybrid: SQLExecuteQueryOperator, EmptyOperator, TriggerDagRunOperator처럼 목적이 명확한 전용 Operator는 TaskFlow 코드에도 그대로 사용한다.

매 예제는 **동일 Task ID, 동일 스케줄, 동일 업무 흐름**을 최대한 유지하고 DAG ID만 접미사로 구분한다. 01~04는 다른 업무 모듈 없이 파일 단독으로 학습할 수 있다. 05~07은 업무 로직을 공유하여 두 스타일의 차이에 집중한다.

## 2. 반복 학습용 코딩 루틴

| 순서 | 작성 영역 | 학습 포인트 |
|---|---|---|
| 1 | 모듈 가져오기 | SDK와 필요한 Provider만 import |
| 2 | 전역변수 및 Task 공통 기본값 | KST, owner, retries, retry_delay |
| 3 | DAG 정의 | dag_id, description, schedule, start_date, catchup, tags |
| 4 | Task 정의 | Operator 또는 데코레이터 |
| 5 | Task 생성 및 의존성 정의 | 명시적 순서 / 함수 인자와 XCom |
| 6 | DAG 객체 생성 | DAG 팩토리 호출, 파싱 시 DAG 발견 |

반복해 기억할 핵심: **1~3과 6은 공통, 4~5가 스타일 차이**.

```python
# Operator
@dag(...)
def workflow():
    def _extract():
        return [10, 20, 30]

    def _transform(**kwargs):
        rows = kwargs["ti"].xcom_pull(task_ids="extract")
        print(sum(rows))

    t1 = PythonOperator(task_id="extract", python_callable=_extract)
    t2 = PythonOperator(task_id="transform", python_callable=_transform)
    t1 >> t2

workflow()
```

```python
# TaskFlow
@dag(...)
def workflow():
    @task
    def extract():
        return [10, 20, 30]

    @task
    def transform(rows):
        print(sum(rows))

    data = extract()
    transform(data)

workflow()
```

위 두 코드는 패턴 설명용 발췌다. 전체 import와 설정은 실제 DAG 파일을 참고한다.
`extract()`는 DAG를 파싱하는 시점에 업무 함수를 실행하지 않는다. Task를 생성하며, 반환값을 참조하는 XComArg를 얻는다. 실제 데이터는 Task 실행 중 만들어진다.

## 3. 실습 순서 및 확인 항목

각 주제의 Operator 버전을 먼저 보여주되, 수강생에게 TaskFlow 버전으로 변환해 보도록 한다. 전반부에서 차이를 이해한 뒤 후반부의 기본 작성 스타일은 TaskFlow + Operator 혼용으로 전환한다.

| 단원 | DAG ID 공통 부분 | 수업 목표 | 실행 후 확인 |
|---|---|---|---|
| 01 | 01_basics_bash | Task, BashOperator, @task.bash | date → sleep 5 → echo 로그 |
| 02 | 02_basics_python | PythonOperator, @task, Context, XCom | extract의 return값과 transform 로그 |
| 03 | 03_basics_context_jinja | Jinja, Macro, Task SDK Context | ds, task_id, 일주일 전 날짜, 난수 |
| 04 | 04_basics_branching | Branch, skipped, TriggerRule | 두 분기 중 하나 실행 후 end 성공 |
| 05 | 05_mysql_etl | Extract → Transform → Load, Hook | 섭씨 20/25.5/30 → 화씨 68/77.9/86 |
| 06-1 | 06_multi_dag_1_extract | 공유 파일, TriggerDagRunOperator | sensor.json 생성, Transform DAG 실행 |
| 06-2 | 06_multi_dag_2_transform | dag_run.conf, JSON → CSV | sensor.csv 생성, Load DAG 실행 |
| 06-3 | 06_multi_dag_3_load | SQL, CSV → MySQL | sensor_readings 데이터 확인 |
| 07 | 07_api_server_used | DB 조회 → HTTP POST → 결과 업데이트 | 테스트 결과 점수 15, 35, 80 |

모든 DAG ID 및 파일명 끝에는 `_operator` 또는 `_taskflow`가 붙는다. 같은 스타일끼리 06의 세 DAG가 연결된다.

### 01~04: 기초 코딩 패턴

- 먼저 Graph에서 의존성을 확인하고 Task Logs를 열어 명령 결과를 확인한다.
- 02: TaskFlow에서 함수 결과를 다른 Task에 전달하면 해당 XCom과 실행 의존성이 연결된다. XCom은 작은 데이터/메타데이터에 사용한다.
- 03: 일반 `@task`의 Python 코드 문자열을 Jinja가 무조건 평가하는 것은 아니다. 여기서는 `@task.bash`의 반환 문자열과 BashOperator의 template field를 비교한다.
- 04: `skip`은 여기서 EmptyOperator의 task_id이다. 이 분기가 선택되면 skip Task 자체는 성공하며, 선택되지 않은 process Task가 skipped가 된다. end는 NONE_FAILED_MIN_ONE_SUCCESS 때문에 한 분기가 성공하고 다른 분기가 skipped여도 실행된다.
- 분기 결과는 무작위이므로 두 경우를 비교하고 싶다면 잠시 `selected = "process"` 또는 `selected = "skip"`으로 고정한다.

### 05: 단일 DAG ETL

```text
create_table → extract → transform → load
                    XCom      XCom
```

- ETL 공통 함수는 dags/course_shared/sensor.py에서 확인한다.
- 외부 센서 소스 원본이 없으므로 동일한 합성 센서 3건을 제공한다.
- 센서 timestamp는 UTC로 저장한다. MySQL DATETIME 자체는 시간대를 저장하지 않는다.
- 같은 센서·timestamp가 재처리되면 upsert한다. 두 버전은 같은 실습 테이블을 사용하므로 처리 시각이 같으면 일부 결과가 겹칠 수 있다.
- 핵심: SQL 작업에 전용 Operator를 쓰고 Python 업무는 TaskFlow로 작성하는 Hybrid 패턴.

### 06: 멀티 DAG ETL

```text
Extract DAG
  extract → trigger_transform
      JSON 경로를 conf로 전달
            ↓
Transform DAG
  transform → trigger_load
      CSV 경로를 conf로 전달
            ↓
Load DAG
  create_table → load
```

- 먼저 해당 스타일의 세 DAG를 모두 활성화한다.
- **Extract DAG만** Trigger한다. Transform, Load는 schedule=None이며 바로 앞 DAG의 Trigger가 필요하다.
- Trigger 단계의 wait_for_completion=False는 자식 DAG의 종료를 기다리지 않는다는 뜻이다. Extract가 성공해도 Load의 성공이 보장되지는 않는다.
- XCom은 DAG 내부에서 작은 데이터와 경로 전달에 사용하고, DAG 간에는 dag_run.conf로 경로를 전달한다.
- JSON 및 CSV는 COURSE_DATA_DIR 아래 실행별 폴더에 저장한다. Standalone 컨테이너의 named volume에서 유지된다.
- 분산 Worker에서는 로컬 파일을 각자 볼 수 없으므로 공유 파일 시스템 또는 S3 같은 객체 저장소로 대체해야 한다.
- 동일 부모 DAG run ID를 사용해 자식 DAG 중복 생성을 줄이는 skip_when_already_exists 설정을 추가했다. 이미 존재하는 자식 DAG가 실패했다면 해당 자식 Run의 실패 Task를 직접 확인하고 재실행한다.

### 07: 외부 서비스와 연결

```text
MySQL 더미 데이터 생성 → MySQL 조회 → HTTP POST /predict → MySQL UPDATE
```

사용자가 제공한 api_server/main.py(FastAPI)의 요청·응답 스키마에 맞춰 합성 고객 데이터와 모의 점수로 실습한다. 실제 고객 신용평가 또는 의사결정에는 사용하지 않는다.

API 요청 예:

```json
[{"user_id":"demo-1001","income":10000,"loan_amt":5000}]
```

API 응답 예:

```json
[{"user_id":"demo-1001","credit_score":519,"grade":"C"}]
```

FastAPI 응답은 난수 기반이므로 값은 매번 달라질 수 있다. course_shared/api.py가 demo_credit_users 테이블을 자동 생성하고 credit_score 및 grade를 갱신한다. 민감정보는 XCom 및 로그에 저장하지 않는다.

## 4. 시간과 스케줄 개념

- start_date: 스케줄 기준점이며 실제 Task 실행 시간과 다를 수 있다.
- @once: 한 번의 자동 실행을 예약한다.
- @daily: 매일 실행하며, 03의 `0 9 * * *`는 DAG 시간대(KST) 오전 9시 스케줄이다.
- None: 자동 스케줄 없음.
- catchup=False: 놓친 과거 스케줄을 전부 소급 실행하지 않는다. 수동 재실행 및 명시적인 Backfill과는 별개이다.
- Airflow 3에서는 Cron Trigger Timetable과 Cron Data Interval Timetable의 설정에 따라 logical_date의 의미가 달라진다. logical_date를 실행 시각이나 실제 수집 시간과 동일하다고 가정하지 않는다.
- 수동 실행에는 logical_date나 ds가 없을 수 있어 02~03에서 실행 시작일을 학습용 조회 기준으로 대체한다. 이 값은 실제 logical_date가 아니다.
- 실제 일별 수집 구간이 필요하면 data_interval_start 및 data_interval_end를 확인한다. UI가 표시하는 타임존도 확인한다.

## 5. 실행 환경 A — 기존 Airflow 환경 재사용

1. dags/operator 및 dags/taskflow와 dags/course_shared를 모두 기존 DAG 폴더로 복사한다. 01~04는 DAG 파일만으로 실습 가능하다.
2. 05~07에는 standard, common-sql, mysql Provider가 설치되어 있어야 한다.
3. MySQL 연결 ID를 `mysql_default`로 등록한다. 새 실습 DB를 사용한다(기존 운영 테이블 사용 금지).
4. 06은 COURSE_DATA_DIR를 올바른 공유 볼륨 경로로 지정한다.
5. 07은 api_server/main.py를 Compose의 ai-api-server 서비스로 실행한다. COURSE_API_URL은 http://ai-api-server:8000/predict를 사용한다. demo_api/server.py는 이전 버전 보관용이다.

## 6. 실행 환경 B — 제공된 Docker Compose 사용

이 프로젝트는 수업/로컬 실습용이다. Airflow의 메타데이터용 SQLite와 업무 데이터용 MySQL을 구분한다.

Windows PowerShell에서 프로젝트 루트로 이동한 후:

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose logs -f airflow
```

제공된 docker-compose.yaml은 로컬 실습 전용이다. 계정은 guest/guest, 업무 DB는 my_datawarehouse이며 AIRFLOW_CONN_MYSQL_DEFAULT에 같은 연결 정보가 설정되어 있다. 실제 환경에서는 강한 비밀번호와 비밀 관리 방식을 사용한다. 기존 MySQL 볼륨의 계정 정보가 다르면 삭제하지 말고 Compose 환경변수와 Connection 설정을 실제 값에 맞춘다. 8080 또는 3306/8000 포트가 충돌하면 기존 컨테이너나 호스트 포트를 점검한다.

- Airflow UI: http://localhost:8080 (호스트 루프백에만 공개)
- standalone 로그 또는 Airflow Home의 Simple Auth Manager 비밀번호 파일에서 초기 로그인 정보를 확인한다.
- MySQL은 Compose 내부의 mysql:3306, AI 모의 API는 ai-api-server:8000을 사용한다. 기존 수업 구성대로 호스트에 3306/8000 포트를 공개한다.
- 새 일반 DAG는 기본 paused로 등록되며, 06-2/06-3은 is_paused_upon_creation=False로 새로 등록할 때 활성화한다. 기존 메타데이터에 저장된 pause 상태는 UI 또는 CLI로 해제해야 한다. 일일 스케줄이 있는 DAG는 활성화 시 자동 스케줄도 실행될 수 있다. 처음에는 01~04 중 하나씩 비교한다.
- 06을 테스트할 때는 대상 Transform/Load DAG가 paused 상태가 아닌지 확인한다. fail_when_dag_is_paused=True로 설정해 정지된 대상은 Trigger Task 오류로 표시한다. 자세한 명령은 실행_가이드_06_07.md 참조.

### DAG import 확인

```powershell
docker compose exec airflow airflow version
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags show 05_mysql_etl_taskflow
```

DAG 목록이 비어 있으면 시작 직후일 수 있으므로 DAG Processor가 파싱할 시간을 두고 로그와 import error를 확인한다. Import error가 없어야 UI 실습을 진행한다.

### MySQL 데이터 확인

```powershell
docker compose exec mysql mysql -u guest -p my_datawarehouse
```

```sql
SELECT sensor_id, timestamp, temperature_c, temperature_f
FROM sensor_readings
ORDER BY timestamp DESC, sensor_id;

SELECT user_id, income, loan_amt, credit_score, grade
FROM demo_credit_users
ORDER BY user_id;
```

### 종료

```powershell
docker compose down
```

볼륨에 기록된 데이터는 유지된다. `docker compose down -v`는 실습 메타데이터와 MySQL 데이터까지 삭제하므로 초기화가 필요한 경우에만 실행한다.

## 7. 원본과 달라진 사항

- 원본의 9개 파일을 9개의 Operator DAG와 9개의 TaskFlow DAG로 구성했다.
- 01~04의 기존 명령, 스케줄, Task ID, 분기 구조를 유지했다.
- 모든 예제의 numbered comment를 1~6으로 통일했다.
- 복사 과정에서 두 스타일의 DAG ID가 충돌하지 않도록 접미사를 추가했다.
- 05~06은 합성 센서 데이터로 실습한다. 07은 제공된 FastAPI의 입출력 스키마와 호환되도록 합성 고객 DB 업무 함수를 구성했다.
- MySQL 재시도 중 중복 데이터를 방지하기 위해 sensor_id/timestamp 유일 키와 upsert를 도입했다. 기존 동일 이름 테이블에 자동으로 유일 키를 추가하지 않으므로 반드시 새 실습 DB에서 실행한다.
- 실습을 쉽게 반복할 수 있도록 05~07에서 공통 업무 함수를 분리하고, 초기 예제 01~04는 독립 파일로 유지했다.
- DataFrame/대량 데이터를 XCom으로 전달하지 않고, 06에서 파일과 경로를 전달하는 방식을 사용했다.
- SQLite 기반 Standalone은 학습 목적이며 운영 환경에서는 별도 메타데이터 DB, 분산 실행 구조, 인증 및 비밀관리 구성이 필요하다.

## 8. 검증

프로젝트 루트에서:

```powershell
python -m compileall -q dags api_server tests
python -m unittest discover -s tests -v
```

수정본에서 Python 문법 검사, 18개 DAG 정적 계약 검사, 실제 FastAPI HTTP 요청/응답, MySQL 바인딩 모의 검사 및 JSON/CSV 변환을 포함한 13개 단위 테스트와 Compose YAML 구문 검사를 통과했다. 이 환경에는 Docker, Airflow 및 MySQL이 설치되어 있지 않아 실제 Scheduler·MySQL과의 통합 실행은 사용자의 Compose 환경에서 확인해야 한다.

## 9. 참고 문서

- [Airflow 3.3.2 TaskFlow API](https://airflow.apache.org/docs/apache-airflow/3.3.2/tutorial/taskflow.html)
- [Airflow 3의 공개 인터페이스 및 Task SDK](https://airflow.apache.org/docs/apache-airflow/3.3.2/public-airflow-interface.html)
- [BashOperator / @task.bash](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/bash.html)
- [TriggerDagRunOperator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/trigger_dag_run.html)
- [MySQL Connection](https://airflow.apache.org/docs/apache-airflow-providers-mysql/stable/connections/mysql.html)
- [Docker 이미지 확장](https://airflow.apache.org/docs/docker-stack/build-extending.html)
