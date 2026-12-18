"""합성 센서 데이터 ETL. 두 방식에서 동일한 업무 로직을 사용한다."""
from datetime import timezone
from pathlib import Path
import csv
import hashlib
import json
import os
import uuid

# 1. 공통 설정 및 SQL (새로운 실습 DB에서 실행)
DATA_DIR = Path(os.environ.get("COURSE_DATA_DIR", "/opt/airflow/data"))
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
FIELDS = ["sensor_id", "timestamp", "temperature_c", "temperature_f"]


# 2. Extract: 고정된 합성 데이터 생성 (외부 API 없이 실습 가능)
def extract_rows(context):
    base = context.get("logical_date") or context["dag_run"].start_date
    timestamp = base.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows = [
        {"sensor_id": "demo-sensor-01", "timestamp": timestamp, "temperature_c": 20.0},
        {"sensor_id": "demo-sensor-02", "timestamp": timestamp, "temperature_c": 25.5},
        {"sensor_id": "demo-sensor-03", "timestamp": timestamp, "temperature_c": 30.0},
    ]
    print(f"Extract: {len(rows)}건 (UTC)")
    return rows


# 3. Transform: 섭씨를 화씨로 변환
def transform_rows(rows):
    result = []
    for row in rows:
        c = float(row["temperature_c"])
        result.append({
            "sensor_id": row["sensor_id"],
            "timestamp": row["timestamp"],
            "temperature_c": c,
            "temperature_f": round(c * 9 / 5 + 32, 2),
        })
    print(f"Transform: {len(result)}건")
    return result


# 4. Load: MySQL Hook을 통해 parameter binding 및 트랜잭션 사용
def load_rows(rows):
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    if not rows:
        print("Load: 적재할 데이터 없음")
        return
    sql = """
        INSERT INTO sensor_readings (sensor_id, timestamp, temperature_c, temperature_f)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE temperature_c=%s, temperature_f=%s
    """
    values = [
        (r["sensor_id"], r["timestamp"], float(r["temperature_c"]), float(r["temperature_f"]),
         float(r["temperature_c"]), float(r["temperature_f"]))
        for r in rows
    ]
    conn = MySqlHook(mysql_conn_id="mysql_default").get_conn()
    try:
        cursor = conn.cursor()
        try:
            cursor.executemany(sql, values)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
    finally:
        conn.close()
    print(f"Load: {len(values)}건 처리")


# 5. multi-DAG: 공유 저장소에 JSON 저장 (실행별 경로 격리)
def _checked_path(value, suffix):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("파일 경로가 비어 있습니다.")
    root = DATA_DIR.resolve()
    path = Path(value).resolve()
    if not path.is_relative_to(root) or path.suffix != suffix:
        raise ValueError(f"공유 저장소 내 {suffix} 파일만 허용합니다.")
    return path


def _write_atomic(path, write):
    # 동일 실행 재시도 또는 중단 시 불완전한 최종 파일을 남기지 않음
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + "." + uuid.uuid4().hex + ".tmp")
    try:
        with temp.open("w", encoding="utf-8", newline="") as stream:
            write(stream)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def save_json(rows, context):
    dag_id = context["dag"].dag_id
    key = hashlib.sha256(f"{dag_id}|{context['run_id']}".encode()).hexdigest()
    path = DATA_DIR.resolve() / key / "sensor.json"
    _write_atomic(path, lambda stream: json.dump(rows, stream, ensure_ascii=False))
    print(f"JSON 저장: {path}")
    return str(path)


# 6. multi-DAG: conf 확인 → JSON 읽기 → CSV 저장
def required_conf(context, key):
    conf = context["dag_run"].conf or {}
    value = conf.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"dag_run.conf에 '{key}' 경로를 지정해야 합니다.")
    return value


def json_to_csv(json_path):
    path = _checked_path(json_path, ".json")
    with path.open(encoding="utf-8") as stream:
        rows = json.load(stream)
    rows = transform_rows(rows)
    csv_path = path.with_suffix(".csv")

    def write(stream):
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    _write_atomic(csv_path, write)
    print(f"CSV 저장: {csv_path}")
    return str(csv_path)


# 7. multi-DAG: CSV 읽기 및 MySQL 적재
def load_csv(csv_path):
    path = _checked_path(csv_path, ".csv")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    load_rows(rows)
