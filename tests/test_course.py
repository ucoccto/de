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
import io
import os
import socket
import threading
import time
from urllib.error import HTTPError
from unittest.mock import MagicMock
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
sys.path.insert(0, str(ROOT))
from course_shared import sensor
from course_shared import api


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
                    if topic.endswith(("2_transform", "3_load")):
                        self.assertEqual(values["is_paused_upon_creation"], [False])
                    if topic.endswith(("1_extract", "2_transform")):
                        self.assertEqual(values["fail_when_dag_is_paused"], [True])
                        self.assertEqual(values["logical_date"], [None])
                        self.assertEqual(values["wait_for_completion"], [False])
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
    def setUp(self):
        self.users = [
            {"user_id": uid, "income": income, "loan_amt": loan}
            for uid, income, loan in api.DUMMY_USERS
        ]
        self.results = [
            {"user_id": user["user_id"], "credit_score": score, "grade": grade}
            for user, score, grade in zip(self.users, (519, 650, 990), ("C", "B", "A"))
        ]

    def test_contract(self):
        with patch.object(api, "urlopen", return_value=io.BytesIO(json.dumps(self.results).encode())) as request:
            self.assertEqual(api.call_demo_api(self.users), self.results)
            req = request.call_args.args[0]
            self.assertEqual(req.method, "POST")
            self.assertEqual(json.loads(req.data), self.users)
            self.assertEqual(req.get_header("Content-type"), "application/json")

    def test_invalid_response(self):
        for response in ([{"user_id": "wrong", "credit_score": 0, "grade": "C"}],
                         {"predictions": self.results}, [self.results[0]] * 3,
                         [dict(self.results[0], credit_score=True), *self.results[1:]],
                         [dict(self.results[0], grade="Z"), *self.results[1:]]):
            with self.subTest(response=response):
                with patch.object(api, "urlopen", return_value=io.BytesIO(json.dumps(response).encode())):
                    with self.assertRaises(ValueError):
                        api.call_demo_api(self.users)

    def test_reject_old_xcom(self):
        with patch.object(api, "urlopen") as request:
            with self.assertRaises(ValueError):
                api.call_demo_api([{"user_id": 1001, "feature_value": 15}])
            request.assert_not_called()

    def test_http_error_visible(self):
        error = HTTPError(api.API_URL, 422, "Unprocessable Entity", {}, io.BytesIO(b'{"detail":"invalid"}'))
        with patch.object(api, "urlopen", side_effect=error), patch("builtins.print") as log:
            with self.assertRaises(HTTPError):
                api.call_demo_api(self.users)
            log.assert_called_once_with('API HTTP 422: {"detail":"invalid"}')

    def test_empty(self):
        self.assertEqual(api.call_demo_api([]), [])
        with self.assertRaises(ValueError):
            api.call_demo_api(None)

    def test_actual_fastapi_http(self):
        # 제공받은 api_server/main.py를 그대로 구동하여 실제 HTTP 요청/응답을 검사한다.
        try:
            import uvicorn
            from api_server.main import app
        except ImportError:
            self.skipTest("FastAPI/Uvicorn이 설치된 환경에서 실행하세요.")
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started:
                if time.monotonic() > deadline or not thread.is_alive():
                    self.fail("테스트 API 서버를 시작하지 못했습니다.")
                time.sleep(0.02)
            results = api.call_demo_api(self.users, f"http://127.0.0.1:{port}/predict")
            self.assertEqual([r["user_id"] for r in results], [u["user_id"] for u in self.users])
            for r in results:
                self.assertEqual(r["grade"], "A" if r["credit_score"] >= 800 else "B" if r["credit_score"] >= 600 else "C")
        finally:
            server.should_exit = True
            thread.join(timeout=5)
            sock.close()


class DatabaseBinding(unittest.TestCase):
    def test_api_prepare_extract_load(self):
        hook_class = MagicMock()
        hook = hook_class.return_value
        hook.get_records.return_value = api.DUMMY_USERS
        conn = hook.get_conn.return_value
        cursor = conn.cursor.return_value
        with patch.dict(sys.modules, {"airflow.providers.mysql.hooks.mysql": SimpleNamespace(MySqlHook=hook_class)}):
            api.create_dummy_data()
            users = api.extract_user_data()
            self.assertEqual(len(users), 3)
            for call in hook.run.call_args_list[1:]:
                self.assertEqual(call.args[0].count("%s"), len(call.kwargs["parameters"]))
            results = [{"user_id": u["user_id"], "credit_score": 650, "grade": "B"} for u in users]
            api.load_user_results(results)
            sql, values = cursor.executemany.call_args.args
            self.assertEqual(sql.count("%s"), 3)
            self.assertEqual(values, [(650, "B", u["user_id"]) for u in users])
            conn.commit.assert_called_once()
            cursor.close.assert_called_once()
            conn.close.assert_called_once()

    def test_sensor_file_to_mysql(self):
        context = {
            "logical_date": datetime(2026, 6, 29, tzinfo=timezone.utc),
            "run_id": "manual__test", "dag": SimpleNamespace(dag_id="test"),
            "dag_run": SimpleNamespace(conf={}),
        }
        hook_class = MagicMock()
        conn = hook_class.return_value.get_conn.return_value
        cursor = conn.cursor.return_value
        with TemporaryDirectory() as tmp, patch.object(sensor, "DATA_DIR", Path(tmp)), patch.dict(
            sys.modules, {"airflow.providers.mysql.hooks.mysql": SimpleNamespace(MySqlHook=hook_class)}
        ):
            json_path = sensor.save_json(sensor.extract_rows(context), context)
            context["dag_run"].conf = {"json_path": json_path}
            csv_path = sensor.json_to_csv(sensor.required_conf(context, "json_path"))
            context["dag_run"].conf = {"csv_path": csv_path}
            sensor.load_csv(sensor.required_conf(context, "csv_path"))
            self.assertEqual(cursor.execute.call_count, 3)
            for call in cursor.execute.call_args_list:
                sql, params = call.args
                self.assertEqual(sql.count("%s"), len(params))
            conn.commit.assert_called_once()


if __name__ == "__main__":
    unittest.main()
