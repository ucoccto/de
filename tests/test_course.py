"""표준 라이브러리로 실행할 수 있는 정적 구조 및 공통 로직 테스트."""
import ast
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import csv
import json
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
sys.path.insert(0, str(ROOT))
from course_shared import sensor
from course_shared import api
from demo_api.server import predict


TOPICS = {
    "01_basics_bash": ({"date-print", "sleep", "echo-print"}, "@daily"),
    "02_basics_python": ({"extract_task", "transform_task"}, "@once"),
    "03_basics_context_jinja": ({"jinja_used_task", "jinja_macro_task", "jinja_python_task"}, "0 9 * * *"),
    "04_basics_branching": ({"start", "branch", "process", "skip", "end"}, "@daily"),
    "05_mysql_etl": ({"create_table", "extract", "transform", "load"}, "@daily"),
    "06_multi_dag_1_extract": ({"extract", "trigger_transform"}, "@daily"),
    "06_multi_dag_2_transform": ({"transform", "trigger_load"}, None),
    "06_multi_dag_3_load": ({"create_table", "load"}, None),
    "07_api_server_used": ({
        "task_create_dummy_data", "task_extract_data",
        "task_api_service_data", "task_load_users_data"}, "@daily"),
}


class DagContract(unittest.TestCase):
    def test_all_files(self):
        for style in ("operator", "taskflow"):
            for topic, (expected_tasks, schedule) in TOPICS.items():
                dag_id = f"{topic}_{style}"
                with self.subTest(dag=dag_id):
                    text = (ROOT / "dags" / style / f"{dag_id}.py").read_text(encoding="utf-8")
                    tree = ast.parse(text)
                    values = {}
                    for n in ast.walk(tree):
                        if isinstance(n, ast.keyword) and isinstance(n.value, ast.Constant):
                            values.setdefault(n.arg, []).append(n.value.value)
                    self.assertEqual(values["dag_id"], [dag_id])
                    self.assertEqual(set(values["task_id"]), expected_tasks)
                    self.assertEqual(values["schedule"], [schedule])
                    self.assertEqual(values["catchup"], [False])
                    self.assertEqual(len(values["task_id"]), len(expected_tasks))
                    for step in range(1, 7):
                        self.assertIn(f"# {step}.", text)
                    if topic.endswith("1_extract"):
                        self.assertEqual(values["trigger_dag_id"], [f"06_multi_dag_2_transform_{style}"])
                    if topic.endswith("2_transform"):
                        self.assertEqual(values["trigger_dag_id"], [f"06_multi_dag_3_load_{style}"])


class SensorETL(unittest.TestCase):
    def setUp(self):
        self.context = {
            "logical_date": datetime(2026, 6, 29, tzinfo=timezone.utc),
            "run_id": "manual__test",
            "dag": SimpleNamespace(dag_id="test"),
            "dag_run": SimpleNamespace(
                start_date=datetime(2026, 6, 29, tzinfo=timezone.utc),
                conf={},
            ),
        }

    def test_transform(self):
        raw = sensor.extract_rows(self.context)
        rows = sensor.transform_rows(raw)
        self.assertEqual([row["temperature_f"] for row in rows], [68.0, 77.9, 86.0])
        self.assertNotIn("temperature_f", raw[0])

    def test_json_csv_roundtrip(self):
        with TemporaryDirectory() as temp, patch.object(sensor, "DATA_DIR", Path(temp)):
            json_path = sensor.save_json(sensor.extract_rows(self.context), self.context)
            csv_path = sensor.json_to_csv(json_path)
            with open(csv_path, newline="", encoding="utf-8") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0]["temperature_f"], "68.0")
            # 동일 DAG run의 재시도에서는 같은 파일 경로를 사용한다.
            self.assertEqual(json_path, sensor.save_json(sensor.extract_rows(self.context), self.context))
            self.context["run_id"] = "manual__other"
            self.assertNotEqual(json_path, sensor.save_json(sensor.extract_rows(self.context), self.context))
            with self.assertRaises(ValueError):
                sensor.json_to_csv("../outside.json")

    def test_required_conf(self):
        with self.assertRaises(ValueError):
            sensor.required_conf(self.context, "json_path")
        self.context["dag_run"].conf = {"json_path": "/example.json"}
        self.assertEqual(sensor.required_conf(self.context, "json_path"), "/example.json")

    def test_no_logical_date(self):
        self.context["logical_date"] = None
        self.assertEqual(sensor.extract_rows(self.context)[0]["timestamp"], "2026-06-29 00:00:00")


class DemoAPI(unittest.TestCase):
    def test_contract(self):
        users = [{"user_id": x[0], "feature_value": x[1]} for x in api.DUMMY_USERS]
        results = predict(users)
        self.assertEqual([r["demo_score"] for r in results], [15, 35, 80])

        class Response:
            def __enter__(self): return self
            def __exit__(self, *args): return None
            def read(self): return json.dumps({"predictions": results}).encode()

        with patch.object(api, "urlopen", return_value=Response()) as request:
            self.assertEqual(api.call_demo_api(users), results)
            req = request.call_args.args[0]
            self.assertEqual(req.method, "POST")
            self.assertEqual(json.loads(req.data), {"users": users})
        bad = [{"user_id": 123, "demo_score": 0}]
        results[:] = bad
        with patch.object(api, "urlopen", return_value=Response()):
            with self.assertRaises(ValueError):
                api.call_demo_api(users)

    def test_empty(self):
        self.assertEqual(api.call_demo_api([]), [])


if __name__ == "__main__":
    unittest.main()
