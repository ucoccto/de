"""HTTP/JSON 연계 연습용 모의 API (실제 AI 모델 또는 신용평가가 아님)."""
# =============================================================================
# 실습 방향성: 외부 AI 서비스를 모의하는 독립 HTTP 서버를 구축하고 요청·응답 규격을 이해한다.
# 적용 예제: 07_api_server_used의 외부 서비스 컨테이너.
# 실행 흐름: POST /predict 요청 → JSON 해석 → 모의 응답 생성 → JSON 응답.
# 실습 포인트: HTTP Method, Path, Status Code, Content-Type, Content-Length, JSON 직렬화.
# 실제 AI 모델은 없다. 예측 함수의 숫자는 HTTP 연계 실습만을 위한 단순한 합성 값이다.
# =============================================================================
# HTTP 요청을 처리하는 Handler 기반 클래스와 요청별 Thread를 사용하는 테스트 HTTP 서버를 가져온다.
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json  # Python 데이터를 JSON으로 직렬화하거나 파일/응답의 JSON을 해석한다.


# 1. 동일 입력에 동일한 가상의 응답을 반환
# 실제 AI 모델 대신 입력 숫자로 재현 가능한 모의 결과를 생성하는 함수.
def predict(users):
    # 각 합성 사용자에 대한 결과 딕셔너리 리스트를 반환한다.
    return [
        # 입력 ID를 보존하고 feature의 101 나머지를 0~100 범위 모의 점수로 만든다. 실제 신용평가가 아니다.
        {"user_id": int(u["user_id"]), "demo_score": int(u["feature_value"]) % 101}
        for u in users  # 요청 users 배열에서 각 사용자에 대해 결과를 만든다.
    ]


# 2. POST /predict 요청과 JSON 응답
# 내장 HTTP 요청 핸들러를 확장하여 모의 API의 동작을 정의한다.
class Handler(BaseHTTPRequestHandler):
    # HTTP POST 요청이 수신될 때 서버가 호출하는 메서드.
    def do_POST(self):
        if self.path != "/predict":  # 지원하는 엔드포인트가 /predict인지 검사한다.
            self.send_error(404)  # 지원하지 않는 경로에 HTTP 404 Not Found 오류를 반환한다.
            return  # 현재 함수에서 즉시 반환하여 해당 처리 흐름을 종료한다.
        # 이 블록에서 오류가 발생해도 정리 또는 예외 처리 코드가 실행될 수 있게 한다.
        try:
            # 요청 Content-Length 헤더를 정수로 변환하여 읽을 본문 크기를 확인한다.
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:  # 요청 본문이 비어 있거나 64 KiB를 초과하는 경우를 거부한다.
                raise ValueError("잘못된 요청 크기")  # 허용 범위에 맞지 않는 입력 크기를 오류로 처리한다.
            request = json.loads(self.rfile.read(size))  # 헤더에 지정된 크기만큼 요청 본문을 읽고 JSON을 Python 객체로 변환한다.
            # 요청 users로 모의 결과를 만들고 응답 스키마에 맞춘 JSON을 UTF-8 바이트로 직렬화한다.
            response = json.dumps({"predictions": predict(request["users"])}).encode()
        # JSON 형식, 타입, 필수 키 또는 숫자 변환 문제를 포착한다.
        except (ValueError, TypeError, KeyError, OverflowError):
            self.send_error(400)  # 잘못된 클라이언트 요청에 HTTP 400 Bad Request를 반환한다.
            return  # 현재 함수에서 즉시 반환하여 해당 처리 흐름을 종료한다.
        self.send_response(200)  # 정상적인 모의 응답의 HTTP 상태를 200 OK로 설정한다.
        self.send_header("Content-Type", "application/json")  # 응답 본문이 JSON임을 Content-Type 헤더에 지정한다.
        self.send_header("Content-Length", str(len(response)))  # 전송할 바이트 수를 Content-Length 헤더에 지정한다.
        self.end_headers()  # HTTP 응답 헤더 작성 완료를 알린다.
        self.wfile.write(response)  # 직렬화한 JSON 응답 바이트를 클라이언트로 전달한다.


# 3. 컨테이너 내부 8000 포트에서 서버 시작
if __name__ == "__main__":  # 서버 파일이 직접 실행될 때만 리스닝한다. 테스트에서 import할 때는 서버를 시작하지 않는다.
    # 컨테이너 내부 모든 인터페이스의 8000 포트를 수신하고 종료될 때까지 HTTP 요청을 처리한다. Compose에서 호스트에 포트를 공개하지 않는다.
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
