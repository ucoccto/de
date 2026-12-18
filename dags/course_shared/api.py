"""합성 고객 데이터와 테스트 API 연계용 업무 로직. 실제 신용평가가 아니다."""
# =============================================================================
# 실습 방향성: 데이터 파이프라인에서 MySQL과 외부 HTTP 서비스를 연결하는 업무 로직을 분리한다.
# 적용 예제: Operator·TaskFlow 07_api_server_used.
# 업무 흐름: 합성 사용자 테이블 준비 → 대상 조회 → HTTP POST → JSON 검증 → 결과 UPDATE.
# 실습 포인트: DB Connection, HTTP 요청과 응답, timeout, 데이터 검증, Parameter binding, 트랜잭션.
# 합성 데이터와 모의 점수만 사용하며 실제 신용평가 또는 고객 의사결정은 수행하지 않는다.
# =============================================================================
import json  # Python 데이터를 JSON으로 직렬화하거나 파일/응답의 JSON을 해석한다.
import os  # 환경변수에서 공유 저장소 또는 외부 API 주소를 가져온다.
# 표준 라이브러리로 HTTP 요청 객체를 구성하고 실제 요청을 보내기 위한 함수를 가져온다.
from urllib.request import Request, urlopen

# 1. 수업용 API 주소와 합성 데이터
# 외부 서비스 주소를 환경변수로 설정하며 Compose 내부 서비스명과 포트를 기본값으로 사용한다.
API_URL = os.environ.get("COURSE_API_URL", "http://ai-api-server:8000/predict")
# 합성 사용자 테이블 생성 SQL이다. 실제 신용평가 정보를 포함하지 않는다.
# user_id=합성 고객 고유 ID, feature_value=임의 입력, demo_score=모의 API 결과(NULL 허용), updated_at=변경 시각 자동 갱신.
CREATE_USERS = """
CREATE TABLE IF NOT EXISTS demo_users (
    user_id INT PRIMARY KEY,
    feature_value INT NOT NULL,
    demo_score INT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
"""
DUMMY_USERS = [(1001, 15), (1002, 35), (1003, 80)]  # 각 튜플은 합성 사용자 ID와 테스트 feature 값이다. 실제 개인 정보가 아니다.


# 2. 더미 테이블 및 데이터 생성 (재실행 시 기존 행 유지)
# 테스트 테이블과 합성 데이터 3건을 준비하는 함수.
def create_dummy_data():
    # MySQL Provider의 Hook을 함수 내부에서 가져온다. DB 연결은 이 업무 함수가 실행될 때 생성한다.
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    # Airflow Connection ID의 연결 설정을 사용하는 MySQL Hook을 구성한다.
    hook = MySqlHook(mysql_conn_id="mysql_default")
    hook.run(CREATE_USERS)  # Hook으로 CREATE TABLE SQL을 실행한다.
    for user in DUMMY_USERS:  # 합성 사용자 튜플을 순회하며 각 행을 생성 또는 갱신한다.
        # SQL과 parameters를 분리해 MySQL에 실행한다.
        hook.run(
            # 합성 사용자 ID 및 feature 값 2개의 parameter placeholder를 지정한다.
            "INSERT INTO demo_users (user_id, feature_value) VALUES (%s, %s) "
            # 동일 user_id가 이미 있을 경우 새 행을 만들지 않고 feature 값을 업데이트한다.
            "ON DUPLICATE KEY UPDATE feature_value=%s",
            # INSERT용 ID/feature와 중복 행 UPDATE용 feature를 순서대로 바인딩한다.
            parameters=(user[0], user[1], user[1]),
        )
    print("합성 고객 데이터 3건 준비")  # 실습 데이터 준비 완료를 로그에 기록한다.


# 3. MySQL에서 테스트 대상 조회
# MySQL에서 모의 API에 전달할 합성 사용자 리스트를 가져오는 함수.
def extract_user_data():
    # MySQL Provider의 Hook을 함수 내부에서 가져온다. DB 연결은 이 업무 함수가 실행될 때 생성한다.
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    # Airflow Connection ID의 연결 설정을 사용하는 MySQL Hook을 구성한다.
    hook = MySqlHook(mysql_conn_id="mysql_default")
    # SELECT SQL을 실행하고 조회 결과 행들을 가져온다.
    rows = hook.get_records(
        "SELECT user_id, feature_value FROM demo_users "  # 테스트 사용자 테이블에서 API에 필요한 두 컬럼을 읽는다.
        "WHERE user_id IN (1001, 1002, 1003) ORDER BY user_id"  # 실습용 세 ID로 범위를 제한하고 순서를 고정한다.
    )
    # 조회 결과 튜플을 JSON 직렬화 가능한 사용자 딕셔너리 리스트로 변환한다.
    users = [{"user_id": int(uid), "feature_value": int(feature)} for uid, feature in rows]
    print(f"조회: {len(users)}건")  # 응답/요청 대상을 확인하기 위해 건수만 로그에 남긴다.
    return users  # 합성 사용자 리스트를 반환하여 다음 API Task에 전달한다.


# 4. HTTP POST로 외부 예측 서비스 호출 및 응답 검증
# 사용자 리스트를 HTTP POST로 전송하고 모의 API 응답을 검사하는 함수. 테스트에서 URL을 재정의할 수 있다.
def call_demo_api(users, url=None):
    if not users:  # 빈 입력이면 API를 호출하지 않아도 되는지 검사한다.
        return []  # 빈 응답 리스트를 반환하여 외부 API 호출을 생략한다.
    # 요청 스키마에 맞게 users를 JSON 문자열로 직렬화한 후 UTF-8 바이트로 변환한다.
    payload = json.dumps({"users": users}).encode("utf-8")
    # HTTP 요청 메서드, 주소, 본문 및 헤더를 지정한 Request 객체를 구성한다. 아직 전송하지 않는다.
    request = Request(
        # 함수 인자로 URL을 받았다면 사용하고, 그렇지 않으면 환경변수의 기본 URL을 사용한다. JSON 바이트를 본문으로 지정한다.
        url or API_URL, data=payload,
        # 요청 본문의 MIME 타입을 JSON으로 명시하고 HTTP 메서드를 POST로 설정한다.
        headers={"Content-Type": "application/json"}, method="POST",
    )
    # 요청을 실제 전송하고 소켓 작업의 timeout을 10초로 설정한다. 실패 시 예외가 Task에 전파된다.
    with urlopen(request, timeout=10) as response:
        data = json.load(response)  # HTTP 응답 본문의 JSON을 Python 데이터로 변환한다.
    results = data["predictions"]  # 모의 API 응답 스키마에서 predictions 배열을 꺼낸다.
    expected_ids = {u["user_id"] for u in users}  # 요청 데이터에서 예상 사용자 ID 집합을 생성한다.
    actual_ids = {r["user_id"] for r in results}  # 응답 데이터의 실제 사용자 ID 집합을 생성한다.
    # 응답 개수와 사용자 ID 집합이 요청과 일치하는지 확인한다. 다른 사람의 행 갱신을 방지한다.
    if len(results) != len(users) or actual_ids != expected_ids:
        raise ValueError("API 응답 고객 ID가 요청과 일치하지 않습니다.")  # 검증에 실패하면 후속 DB 적재가 진행되지 않도록 오류를 발생시킨다.
    for result in results:  # 모의 응답의 모든 레코드를 순회하며 demo_score 값을 검증한다.
        score = result["demo_score"]  # 응답에서 검증할 모의 숫자 값을 가져온다.
        # bool을 포함한 다른 타입을 허용하지 않고 0~100 범위의 정수인지 검사한다.
        if type(score) is not int or not 0 <= score <= 100:
            raise ValueError("API 응답 demo_score는 0~100 정수여야 합니다.")  # 응답 데이터 규격을 위반했을 경우 오류를 일으킨다.
    print(f"API 응답: {len(results)}건")  # 응답의 세부 입력이나 결과가 아니라 통과한 데이터 건수만 로그에 기록한다.
    return results  # 검증된 모의 API 결과 리스트를 반환해 Load Task에 전달한다.


# 5. 결과 MySQL 업데이트 (실제 사람에 대한 평가/결정에는 사용하지 않음)
# 검증된 합성 사용자 응답을 MySQL 테이블에 갱신하는 함수.
def load_user_results(results):
    # MySQL Provider의 Hook을 함수 내부에서 가져온다. DB 연결은 이 업무 함수가 실행될 때 생성한다.
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    if not results:  # 갱신할 행이 있는지 검사한다.
        print("업데이트할 결과 없음")  # 업데이트할 행이 없음을 로그에 남긴다.
        return  # 현재 함수에서 즉시 반환하여 해당 처리 흐름을 종료한다.
    # Airflow Connection ID mysql_default의 설정을 이용해 MySQL DB-API 연결을 생성한다.
    conn = MySqlHook(mysql_conn_id="mysql_default").get_conn()
    # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
    try:
        cursor = conn.cursor()  # SQL 문 실행에 사용할 DB-API Cursor를 만든다.
        # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
        try:
            # 여러 합성 사용자 결과에 동일한 UPDATE SQL을 적용한다.
            cursor.executemany(
                # 사용자 ID로 행을 선택하고 해당 모의 점수 컬럼을 갱신하는 SQL을 지정한다.
                "UPDATE demo_users SET demo_score=%s WHERE user_id=%s",
                # 각 결과의 점수·ID를 SQL placeholder 순서로 구성한 파라미터 리스트를 전달한다.
                [(r["demo_score"], r["user_id"]) for r in results],
            )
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
    print(f"테스트 결과 업데이트: {len(results)}건")  # commit이 성공한 모의 결과 처리 건수를 로그에 출력한다.
