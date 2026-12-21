from datetime import timezone
from pathlib import Path
import json
import os

import pandas as pd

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


def extract_rows(context):
    base = context.get("logical_date") or context["dag_run"].start_date
    timestamp = base.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    return [
        {"sensor_id": "demo-sensor-01", "timestamp": timestamp, "temperature_c": 20.0},
        {"sensor_id": "demo-sensor-02", "timestamp": timestamp, "temperature_c": 25.5},
        {"sensor_id": "demo-sensor-03", "timestamp": timestamp, "temperature_c": 30.0},
    ]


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

    return result


def load_rows(rows):
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    sql = """
        INSERT INTO sensor_readings (sensor_id, timestamp, temperature_c, temperature_f)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE temperature_c=%s, temperature_f=%s
    """

    hook = MySqlHook(mysql_conn_id="mysql_default")

    for row in rows:
        c = float(row["temperature_c"])
        f = float(row["temperature_f"])
        hook.run(sql, parameters=(row["sensor_id"], row["timestamp"], c, f, c, f))

    print(f"Load: {len(rows)}건 처리")


def save_json(rows, context):
    path = DATA_DIR / context["dag"].dag_id / context["run_id"] / "sensor.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2), encoding="utf-8")

    print(f"JSON 저장: {path}")
    return str(path)


def json_to_csv(json_path):
    json_path = Path(json_path)
    rows = json.loads(json_path.read_text(encoding="utf-8"))
    rows = transform_rows(rows)

    csv_path = json_path.with_suffix(".csv")
    pd.DataFrame(rows, columns=FIELDS).to_csv(csv_path, index=False)

    print(f"CSV 저장: {csv_path}")
    return str(csv_path)


def load_csv(csv_path):
    rows = pd.read_csv(Path(csv_path)).to_dict("records")
    load_rows(rows)


def required_conf(context, key):
    return context["dag_run"].conf[key]
