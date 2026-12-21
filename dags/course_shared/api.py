"""합성 고객 데이터와 수업용 FastAPI 연계 업무 로직. 실제 신용평가용이 아니다."""
# =============================================================================
# 실습 방향성: MySQL과 외부 FastAPI 서비스를 연결하는 업무 로직을 DAG에서 분리한다.
# 적용 예제: Operator·TaskFlow 07_api_server_used.
# 실행 흐름: 테이블 및 합성 데이터 준비 → 조회 → HTTP POST → 응답 검증 → MySQL UPDATE.
# 확인 포인트: API 요청/응답 스키마, XCom, MySQL Hook, 파라미터 바인딩, 트랜잭션.
# =============================================================================

# 1. 모듈 가져오기 및 환경 설정
import json  # Python 리스트와 딕셔너리를 JSON으로 변환하고 응답 JSON을 해석한다.
import os  # 환경변수에서 API 주소를 읽는다.
from urllib.error import HTTPError  # 서버가 반환한 HTTP 오류 본문을 확인한다.
from urllib.request import Request, urlopen  # HTTP 요청 구성 및 전송을 위한 표준 라이브러리.

# Compose 내부에서 API 서버의 서비스명과 컨테이너 포트를 사용한다.
API_URL = os.environ.get("COURSE_API_URL", "http://ai-api-server:8000/predict")
MYSQL_CONN_ID = "mysql_default"  # Airflow에 등록한 MySQL Connection ID.

# 2. 합성 고객 테이블 정의 및 테스트 데이터 생성
# 이전 demo_users 테이블과 스키마가 충돌하지 않도록 별도 테이블을 사용한다.
CREATE_USERS = """
CREATE TABLE IF NOT EXISTS demo_credit_users (
    user_id VARCHAR(50) PRIMARY KEY,
    income INT NOT NULL,
    loan_amt INT NOT NULL,
    credit_score INT NULL,
    grade VARCHAR(1) NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
"""

# API 요청 스키마: user_id는 문자열, income과 loan_amt는 정수.
# 모든 값은 교육용 합성 데이터이며 실제 고객 자료가 아니다.
DUMMY_USERS = [
    ("demo-1001", 10000, 5000),
    ("demo-1002", 35000, 10000),
    ("demo-1003", 70000, 20000),
]


def create_dummy_data():
    # Task 런타임에 MySQL Hook을 구성한다.
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    hook.run(CREATE_USERS)  # 테이블이 없을 때 자동으로 생성한다.

    for user_id, income, loan_amt in DUMMY_USERS:
        # 같은 고객 ID가 존재하면 입력 데이터만 갱신한다.
        # 기존 모의 결과는 다음 Load Task가 성공할 때까지 유지한다.
        hook.run(
            "INSERT INTO demo_credit_users (user_id, income, loan_amt) "
            "VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE income=%s, loan_amt=%s",
            parameters=(user_id, income, loan_amt, income, loan_amt),
        )

    print(f"합성 고객 데이터 {len(DUMMY_USERS)}건 준비")


# 3. MySQL에서 API 호출 대상 조회
def extract_user_data():
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    # 교육용 고객 3건만 조회하며 정렬 순서를 고정한다.
    rows = hook.get_records(
        "SELECT user_id, income, loan_amt FROM demo_credit_users "
        "WHERE user_id IN (%s, %s, %s) ORDER BY user_id",
        parameters=tuple(user[0] for user in DUMMY_USERS),
    )

    # FastAPI의 List[ReqData]에 맞는 딕셔너리 리스트로 변환한다.
    users = [
        {"user_id": str(uid), "income": int(income), "loan_amt": int(loan_amt)}
        for uid, income, loan_amt in rows
    ]

    print(f"조회: {len(users)}건")
    return users  # 반환값은 다음 Task의 입력(XCom)이 된다.


# 4. FastAPI 호출 및 JSON 응답 검증
def call_demo_api(users, url=None):
    request = Request(
        url or API_URL,
        data=json.dumps(users).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with urlopen(request, timeout=10) as response:
        return json.load(response)
# def call_demo_api(users, url=None):
#     # 누락된 XCom은 빈 정상 데이터로 처리하지 않는다.
#     if not isinstance(users, list):
#         raise ValueError("API 입력은 고객 리스트여야 합니다.")
#     if not users:
#         return []

#     # 이전 Run의 XCom 또는 다른 API 규격이 전달되는 문제를 요청 전에 확인한다.
#     for user in users:
#         if (
#             not isinstance(user, dict)
#             or not isinstance(user.get("user_id"), str)
#             or type(user.get("income")) is not int
#             or type(user.get("loan_amt")) is not int
#         ):
#             raise ValueError(
#                 "API 요청에는 문자열 user_id, 정수 income 및 loan_amt가 필요합니다. "
#                 "기존 XCom을 재사용하지 말고 새 DAG Run을 실행하세요."
#             )

#     # 서버의 predict(users: List[ReqData])는 최상위 JSON 배열을 받는다.
#     # {"users": users}로 감싸지 않고 리스트 자체를 JSON으로 직렬화한다.
#     payload = json.dumps(users).encode("utf-8")
#     request = Request(
#         url or API_URL,
#         data=payload,
#         headers={"Content-Type": "application/json"},
#         method="POST",
#     )

#     # HTTP 오류, 연결 실패, timeout 등은 Task 실패로 전파되어 재시도할 수 있다.
#     try:
#         with urlopen(request, timeout=10) as response:
#             results = json.load(response)  # List[ResData]를 Python 리스트로 변환한다.
#     except HTTPError as exc:
#         # 이 예제는 합성 데이터 전용이다. FastAPI 검증 오류 내용을 Task 로그에 남긴다.
#         detail = exc.read().decode("utf-8", errors="replace")
#         print(f"API HTTP {exc.code}: {detail[:2000]}")
#         raise

#     # 서버 응답은 {"predictions": [...]}가 아니라 최상위 JSON 배열이다.
#     if not isinstance(results, list):
#         raise ValueError("API 응답은 결과 리스트여야 합니다.")

#     expected_ids = {user["user_id"] for user in users}
#     actual_ids = set()

#     for result in results:
#         if not isinstance(result, dict):
#             raise ValueError("API 응답 항목은 JSON 객체여야 합니다.")

#         user_id = result.get("user_id")
#         score = result.get("credit_score")
#         grade = result.get("grade")

#         # 요청한 고객에 대한 결과인지 확인하고 중복 응답을 검사한다.
#         if not isinstance(user_id, str) or user_id not in expected_ids or user_id in actual_ids:
#             raise ValueError("API 응답 고객 ID가 잘못되었거나 중복되었습니다.")
#         actual_ids.add(user_id)

#         # 서버가 반환하는 점수 및 등급의 데이터 규격을 확인한다.
#         if type(score) is not int or not 0 <= score <= 1000:
#             raise ValueError("credit_score는 0~1000 사이의 정수여야 합니다.")
#         if grade not in ("A", "B", "C"):
#             raise ValueError("grade는 A, B, C 중 하나여야 합니다.")

#     # 요청한 모든 고객의 응답이 존재하는지 확인한다.
#     if len(results) != len(users) or actual_ids != expected_ids:
#         raise ValueError("API 응답 고객 ID가 요청과 일치하지 않습니다.")

#     print(f"API 응답: {len(results)}건")
#     return results  # 검증된 리스트를 다음 Load Task로 전달한다.


# 5. API 결과를 MySQL에 적재
def load_user_results(results):
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    if not isinstance(results, list):
        raise ValueError("적재할 결과는 리스트여야 합니다.")
    if not results:
        print("업데이트할 결과 없음")
        return

    conn = MySqlHook(mysql_conn_id=MYSQL_CONN_ID).get_conn()

    try:
        cursor = conn.cursor()
        try:
            # SQL의 placeholder 순서: credit_score, grade, user_id.
            # 사용자 ID를 기준으로 해당 행의 모의 점수와 등급을 수정한다.
            sql = (
                "UPDATE demo_credit_users "
                "SET credit_score=%s, grade=%s WHERE user_id=%s"
            )
            values = [
                (row["credit_score"], row["grade"], row["user_id"])
                for row in results
            ]
            cursor.executemany(sql, values)  # 각 튜플은 3개 placeholder에 대응한다.
            conn.commit()  # 모든 UPDATE를 하나의 트랜잭션으로 확정한다.
        except Exception:
            conn.rollback()  # 실패한 트랜잭션의 변경을 취소한다.
            raise  # Airflow가 실패를 감지하고 설정에 따라 재시도한다.
        finally:
            cursor.close()  # SQL 실행 자원 반환.
    finally:
        conn.close()  # DB 연결 자원 반환.

    print(f"테스트 결과 업데이트: {len(results)}건")
