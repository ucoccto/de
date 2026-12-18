"""합성 고객 데이터와 테스트 API 연계용 업무 로직. 실제 신용평가가 아니다."""
import json
import os
from urllib.request import Request, urlopen

# 1. 수업용 API 주소와 합성 데이터
API_URL = os.environ.get("COURSE_API_URL", "http://ai-api-server:8000/predict")
CREATE_USERS = """
CREATE TABLE IF NOT EXISTS demo_users (
    user_id INT PRIMARY KEY,
    feature_value INT NOT NULL,
    demo_score INT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
"""
DUMMY_USERS = [(1001, 15), (1002, 35), (1003, 80)]


# 2. 더미 테이블 및 데이터 생성 (재실행 시 기존 행 유지)
def create_dummy_data():
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    hook = MySqlHook(mysql_conn_id="mysql_default")
    hook.run(CREATE_USERS)
    for user in DUMMY_USERS:
        hook.run(
            "INSERT INTO demo_users (user_id, feature_value) VALUES (%s, %s) "
            "ON DUPLICATE KEY UPDATE feature_value=%s",
            parameters=(user[0], user[1], user[1]),
        )
    print("합성 고객 데이터 3건 준비")


# 3. MySQL에서 테스트 대상 조회
def extract_user_data():
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    hook = MySqlHook(mysql_conn_id="mysql_default")
    rows = hook.get_records(
        "SELECT user_id, feature_value FROM demo_users "
        "WHERE user_id IN (1001, 1002, 1003) ORDER BY user_id"
    )
    users = [{"user_id": int(uid), "feature_value": int(feature)} for uid, feature in rows]
    print(f"조회: {len(users)}건")
    return users


# 4. HTTP POST로 외부 예측 서비스 호출 및 응답 검증
def call_demo_api(users, url=None):
    if not users:
        return []
    payload = json.dumps({"users": users}).encode("utf-8")
    request = Request(
        url or API_URL, data=payload,
        headers={"Content-Type": "application/json"}, method="POST",
    )
    with urlopen(request, timeout=10) as response:
        data = json.load(response)
    results = data["predictions"]
    expected_ids = {u["user_id"] for u in users}
    actual_ids = {r["user_id"] for r in results}
    if len(results) != len(users) or actual_ids != expected_ids:
        raise ValueError("API 응답 고객 ID가 요청과 일치하지 않습니다.")
    for result in results:
        score = result["demo_score"]
        if type(score) is not int or not 0 <= score <= 100:
            raise ValueError("API 응답 demo_score는 0~100 정수여야 합니다.")
    print(f"API 응답: {len(results)}건")
    return results


# 5. 결과 MySQL 업데이트 (실제 사람에 대한 평가/결정에는 사용하지 않음)
def load_user_results(results):
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    if not results:
        print("업데이트할 결과 없음")
        return
    conn = MySqlHook(mysql_conn_id="mysql_default").get_conn()
    try:
        cursor = conn.cursor()
        try:
            cursor.executemany(
                "UPDATE demo_users SET demo_score=%s WHERE user_id=%s",
                [(r["demo_score"], r["user_id"]) for r in results],
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
    finally:
        conn.close()
    print(f"테스트 결과 업데이트: {len(results)}건")
