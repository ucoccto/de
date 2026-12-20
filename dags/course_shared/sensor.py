"""합성 센서 데이터 ETL. 두 방식에서 동일한 업무 로직을 사용한다."""
# =============================================================================
# 실습 방향성: Airflow orchestration(DAG, Task, 의존성)과 실제 센서 업무 로직을 분리한다.
# 적용 예제: Operator·TaskFlow 05 및 06(Extract/Transform/Load).
# 업무 흐름: 합성 센서 데이터 추출 → 섭씨를 화씨로 변환 → MySQL 적재.
# 멀티 DAG 흐름: JSON 저장 → JSON 읽기·CSV 저장 → CSV 읽기·MySQL 적재.
# 실습 포인트: 파라미터 바인딩, commit/rollback, upsert, 공유 디렉터리 경로 검증, 재시도에 대비한 안전한 파일 저장.
# 이 모듈 자체는 DAG를 정의하지 않는다. 함수가 호출되는 실제 Task 실행 시 업무 I/O가 발생한다.
# =============================================================================
# 표준 라이브러리에서 UTC 시간대 정보를 가져온다.
from datetime import timezone
# 문자열 조합 대신 OS에 맞는 경로 처리·파일 읽기·쓰기용 Path를 사용한다.
from pathlib import Path
import csv  # CSV 파일의 헤더와 행을 읽고 쓰기 위한 표준 라이브러리.
import hashlib  # DAG ID와 Run ID를 기반으로 실행별 경로의 고정 해시를 생성한다.
import json  # Python 데이터를 JSON으로 직렬화하거나 파일/응답의 JSON을 해석한다.
import os  # 환경변수에서 공유 저장소 또는 외부 API 주소를 가져온다.
import uuid  # 충돌 가능성이 낮은 임시 파일 이름을 생성한다.

# 1. 공통 설정 및 SQL (새로운 실습 DB에서 실행)
# 공유 데이터 경로를 환경변수에서 읽고 값이 없으면 컨테이너 기본 경로를 사용한다.
DATA_DIR = Path(os.environ.get("COURSE_DATA_DIR", "/opt/airflow/data"))
# 센서 테이블이 없을 경우 생성하는 SQL 문자열. SQLExecuteQueryOperator에서 실행한다.
# 컬럼 의미: id=자동 증가 기본키, sensor_id=센서 식별자, timestamp=UTC 측정 기준 시간, temperature_c/f=섭씨·화씨, created_at=생성 시각.
# UNIQUE KEY는 동일 센서·timestamp 중복을 방지하고 재시도 시 upsert할 수 있게 한다.
CREATE_SENSOR_TABLE = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    id INT AUTO_INCREMENT PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    timestamp DATETIME NOT NULL,
    temperature_c FLOAT NOT NULL,
    temperature_f FLOAT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uq_sensor_timestamp (sensor_id, timestamp)
);
"""
FIELDS = ["sensor_id", "timestamp", "temperature_c", "temperature_f"]  # CSV 파일에 기록할 컬럼명과 컬럼 순서를 고정한다.


# 2. Extract: 고정된 합성 데이터 생성 (외부 API 없이 실습 가능)
# Task Context를 받아 합성 센서 리스트를 생성하는 공통 추출 함수.
def extract_rows(context):
    # 논리 날짜가 없으면 DAG Run 시작일을 데이터용 기준 시간으로 사용한다.
    base = context.get("logical_date") or context["dag_run"].start_date
    # 기준 시간을 UTC로 변환하고 MySQL DATETIME용 문자열로 포맷한다. DATETIME 값 자체에는 시간대가 저장되지 않는다.
    timestamp = base.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    # 센서별 딕셔너리를 포함하는 3건의 합성 입력 리스트를 구성한다.
    rows = [
        # 센서 01의 기준 시각과 섭씨 20.0도를 기록한다.
        {"sensor_id": "demo-sensor-01", "timestamp": timestamp, "temperature_c": 20.0},
        # 센서 02의 기준 시각과 섭씨 25.5도를 기록한다.
        {"sensor_id": "demo-sensor-02", "timestamp": timestamp, "temperature_c": 25.5},
        # 센서 03의 기준 시각과 섭씨 30.0도를 기록한다.
        {"sensor_id": "demo-sensor-03", "timestamp": timestamp, "temperature_c": 30.0},
    ]
    print(f"Extract: {len(rows)}건 (UTC)")  # 추출 레코드 수와 시간대 기준을 로그에 출력한다.
    return rows  # 합성 입력 리스트를 반환한다. 소량의 직렬화 가능한 데이터이므로 실습 XCom에 적합하다.


# 3. Transform: 섭씨를 화씨로 변환
# 입력 센서 리스트를 받아 변환된 리스트를 반환하는 공통 Transform 함수.
def transform_rows(rows):
    result = []  # 원본을 수정하지 않고 변환된 레코드를 담을 새 리스트를 만든다.
    for row in rows:  # 입력 센서 레코드를 한 건씩 순회한다.
        c = float(row["temperature_c"])  # CSV 등에서 문자열로 읽은 값도 부동소수점 숫자로 변환하여 계산할 수 있게 한다.
        # 입력 레코드의 필요한 컬럼과 화씨 값을 새 딕셔너리로 구성하여 결과 리스트에 추가한다.
        result.append({
            "sensor_id": row["sensor_id"],  # 추출 단계의 센서 식별자를 유지한다.
            "timestamp": row["timestamp"],  # 측정 기준 UTC 시각을 유지한다.
            "temperature_c": c,  # 숫자 타입으로 변환된 섭씨 온도를 저장한다.
            "temperature_f": round(c * 9 / 5 + 32, 2),  # 화씨 = 섭씨 × 9/5 + 32 공식으로 계산하고 소수점 둘째 자리까지 반올림한다.
        })
    print(f"Transform: {len(result)}건")  # 변환 결과 레코드 수를 로그에 남긴다.
    return result  # 변환된 딕셔너리 리스트를 반환한다.


# 4. Load: MySQL Hook을 통해 parameter binding 및 트랜잭션 사용
# 리스트를 받아 MySQL 센서 테이블에 적재하는 공통 Load 함수.
def load_rows(rows):
    # MySQL Provider의 Hook을 함수 내부에서 가져온다. DB 연결은 이 업무 함수가 실행될 때 생성한다.
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    if not rows:  # 입력 리스트가 비었는지 확인한다. 불필요한 DB 연결이나 빈 batch 실행을 피한다.
        print("Load: 적재할 데이터 없음")  # 적재 대상이 없음을 로그에 기록한다.
        return  # 현재 함수에서 즉시 반환하여 해당 처리 흐름을 종료한다.
    # 파라미터 바인딩을 사용할 INSERT/UPDATE SQL을 준비한다.
    # VALUES의 4개 %s는 INSERT 값이며 ON DUPLICATE KEY UPDATE의 2개 %s는 기존 행 갱신 값이다.
    # 같은 센서·timestamp가 이미 존재하면 중복 행을 만드는 대신 해당 온도 컬럼을 갱신한다.
    sql = """
        INSERT INTO sensor_readings (sensor_id, timestamp, temperature_c, temperature_f)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE temperature_c=%s, temperature_f=%s
    """
    # 각 execute 호출에 전달할 6개 파라미터의 튜플 리스트를 생성한다.
    values = [
        # 4개 INSERT 파라미터: 센서 ID, 시간, 섭씨, 화씨를 SQL 순서대로 준비한다.
        (r["sensor_id"], r["timestamp"], float(r["temperature_c"]), float(r["temperature_f"]),
         # 2개 UPDATE 파라미터: 유일 키 충돌 시 덮어쓸 섭씨와 화씨 값이다.
         float(r["temperature_c"]), float(r["temperature_f"]))
        for r in rows  # 모든 입력 레코드에 대해 파라미터 튜플을 만든다.
    ]
    # Airflow Connection ID mysql_default의 설정을 이용해 MySQL DB-API 연결을 생성한다.
    conn = MySqlHook(mysql_conn_id="mysql_default").get_conn()
    # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
    try:
        cursor = conn.cursor()  # SQL 문 실행에 사용할 DB-API Cursor를 만든다.
        # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
        try:
            # MySQLdb의 executemany INSERT 최적화는 VALUES 밖의 placeholder를
            # 행별로 바인딩하지 못할 수 있다. 이 예제는 UPDATE 절도 바인딩하므로
            # 전체 SQL을 한 행씩 execute하여 파라미터 6개를 정확히 전달한다.
            for value in values:
                cursor.execute(sql, value)
            # 모든 행이 성공한 경우 한 번만 commit한다.
            conn.commit()  # 현재 트랜잭션의 정상적인 변경사항을 DB에 확정한다.
        # DB 실행 또는 commit 중 예외가 발생하면 rollback 후 다시 오류로 보고한다.
        except Exception:
            conn.rollback()  # 아직 commit되지 않은 트랜잭션 변경사항을 취소한다.
            raise  # 현재 예외를 다시 발생시킨다. Airflow가 Task 실패를 감지하고 Retry 설정에 따라 재시도할 수 있다.
        # 정상 종료와 오류 발생 여부에 관계없이 정리 작업을 수행한다.
        finally:
            cursor.close()  # SQL Cursor가 사용한 DB 자원을 해제한다.
    # 정상 종료와 오류 발생 여부에 관계없이 정리 작업을 수행한다.
    finally:
        conn.close()  # DB 연결을 닫아 연결 자원을 반환한다.
    print(f"Load: {len(values)}건 처리")  # 트랜잭션이 성공적으로 끝난 처리 건수를 기록한다.


# 5. multi-DAG: 공유 저장소에 JSON 저장 (실행별 경로 격리)
# 외부 conf에서 전달한 경로를 공유 저장소 범위와 확장자 기준으로 제한하는 내부 검증 함수.
def _checked_path(value, suffix):
    if not isinstance(value, str) or not value.strip():  # 경로 값이 문자열이 아니거나 공백만 포함하면 잘못된 입력으로 판단한다.
        raise ValueError("파일 경로가 비어 있습니다.")  # 유효하지 않은 경로에 대해 오류를 발생시켜 후속 처리를 중단한다.
    root = DATA_DIR.resolve()  # 공유 저장소 기준 경로를 절대 경로로 해석한다.
    path = Path(value).resolve()  # 입력 경로를 절대 경로로 해석하고 상대 요소와 심볼릭 링크를 해석한다.
    if not path.is_relative_to(root) or path.suffix != suffix:  # 지정 공유 디렉터리 아래의 파일인지, 기대한 확장자인지를 검사한다.
        raise ValueError(f"공유 저장소 내 {suffix} 파일만 허용합니다.")  # 허용하지 않은 경로를 거부한다.
    return path  # 검증이 끝난 Path 객체를 반환한다.


# 임시 파일에 먼저 데이터를 기록하고 완료 후 최종 파일로 교체하는 내부 함수.
def _write_atomic(path, write):
    # 동일 실행 재시도 또는 중단 시 불완전한 최종 파일을 남기지 않음
    path.parent.mkdir(parents=True, exist_ok=True)  # 최종 파일의 상위 폴더와 필요한 부모 폴더를 생성한다. 이미 존재하면 오류 없이 진행한다.
    # 원본 확장자에 UUID와 .tmp를 붙여 같은 디렉터리 안의 임시 경로를 생성한다.
    temp = path.with_suffix(path.suffix + "." + uuid.uuid4().hex + ".tmp")
    # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
    try:
        # UTF-8 임시 파일을 쓰기 모드로 열고 블록 종료 시 자동으로 닫는다.
        with temp.open("w", encoding="utf-8", newline="") as stream:
            write(stream)  # 전달받은 writer 콜백을 호출하여 JSON 또는 CSV를 기록한다.
        temp.replace(path)  # 완성된 임시 파일을 같은 디렉터리의 목표 경로로 교체한다. 중간 파일을 읽을 위험을 줄인다.
    # 정상 종료와 오류 발생 여부에 관계없이 정리 작업을 수행한다.
    finally:
        temp.unlink(missing_ok=True)  # 파일 교체 실패 등으로 남은 임시 파일을 정리한다. 이미 이동되어 없으면 오류를 무시한다.


# 입력 리스트를 DAG Run별 JSON 파일로 저장하고 경로만 반환하는 함수.
def save_json(rows, context):
    dag_id = context["dag"].dag_id  # 현재 DAG의 고유 ID를 Context에서 얻는다.
    # DAG ID와 Run ID를 합친 문자열의 SHA-256 해시를 만들어 실행별로 일정한 폴더 이름을 얻는다.
    key = hashlib.sha256(f"{dag_id}|{context['run_id']}".encode()).hexdigest()
    path = DATA_DIR.resolve() / key / "sensor.json"  # 공유 경로 아래 고정된 실행별 폴더에 JSON 파일 경로를 구성한다.
    # lambda writer로 JSON을 UTF-8에 기록한다. ensure_ascii=False는 한글 등 문자를 읽기 쉽게 유지한다.
    _write_atomic(path, lambda stream: json.dump(rows, stream, ensure_ascii=False))
    print(f"JSON 저장: {path}")  # 공유 저장소에 만들어진 JSON 경로를 로그에서 확인한다.
    return str(path)  # Path 객체를 직렬화 가능한 경로 문자열로 변환하여 다음 Task/DAG로 전달한다.


# 6. multi-DAG: conf 확인 → JSON 읽기 → CSV 저장
# DAG Run conf에서 필수 경로 항목을 조회하는 함수.
def required_conf(context, key):
    conf = context["dag_run"].conf or {}  # 현재 DAG Run의 conf 딕셔너리를 가져오며 비어 있으면 빈 딕셔너리로 처리한다.
    value = conf.get(key)  # 요청한 key(json_path 또는 csv_path)의 값을 조회한다.
    if not isinstance(value, str) or not value.strip():  # 경로 값이 문자열이 아니거나 공백만 포함하면 잘못된 입력으로 판단한다.
        # 키가 누락되거나 유효한 문자열이 아니면 Task가 실패하도록 명확한 오류를 발생시킨다.
        raise ValueError(f"dag_run.conf에 '{key}' 경로를 지정해야 합니다.")
    return value  # 후속 파일 처리에 필요한 경로 문자열을 반환한다.


# 상위 Extract DAG가 생성한 JSON을 읽고 변환한 CSV 파일로 저장한다.
def json_to_csv(json_path):
    path = _checked_path(json_path, ".json")  # 입력 JSON 파일 경로가 공유 저장소 범위와 .json 조건을 충족하는지 확인한다.
    with path.open(encoding="utf-8") as stream:  # UTF-8 JSON 파일을 읽기 모드로 열고 자동으로 닫도록 한다.
        rows = json.load(stream)  # JSON 파일 내용을 Python 리스트/딕셔너리로 역직렬화한다.
    rows = transform_rows(rows)  # 공통 센서 Transform 함수로 화씨 계산을 수행한다.
    csv_path = path.with_suffix(".csv")  # 같은 실행별 디렉터리에서 JSON 파일명의 확장자만 .csv로 변경한다.

    # CSV writer를 구성하고 스트림에 기록할 내부 콜백 함수를 정의한다.
    def write(stream):
        writer = csv.DictWriter(stream, fieldnames=FIELDS)  # 딕셔너리의 컬럼명과 순서를 FIELDS로 지정한 CSV writer를 생성한다.
        writer.writeheader()  # CSV 첫 줄에 FIELDS 컬럼명을 기록한다.
        writer.writerows(rows)  # 변환된 센서 데이터의 모든 행을 CSV에 기록한다.

    _write_atomic(csv_path, write)  # 콜백 함수를 사용해 임시 CSV를 완성한 뒤 목표 경로로 교체한다.
    print(f"CSV 저장: {csv_path}")  # CSV 결과 파일 경로를 로그에 기록한다.
    return str(csv_path)  # 다음 Load DAG에 전달하기 위해 CSV 경로를 문자열로 반환한다.


# 7. multi-DAG: CSV 읽기 및 MySQL 적재
# CSV 파일을 읽어 MySQL 적재까지 수행하는 Load 전용 함수.
def load_csv(csv_path):
    path = _checked_path(csv_path, ".csv")  # CSV 파일의 경로가 공유 디렉터리 범위와 확장자 검사에 통과하는지 확인한다.
    # CSV 파일을 읽기 모드로 열며 newline=''으로 CSV 모듈의 줄바꿈 처리를 맡긴다.
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))  # 헤더를 키로 사용해 레코드를 딕셔너리 리스트로 읽는다. CSV 값은 기본적으로 문자열이다.
    load_rows(rows)  # 공통 적재 함수를 호출한다. 온도 값의 숫자 변환과 DB 트랜잭션을 처리한다.
