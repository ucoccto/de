"""HTTP/JSON 연계 연습용 모의 API (실제 AI 모델 또는 신용평가가 아님)."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json


# 1. 동일 입력에 동일한 가상의 응답을 반환
def predict(users):
    return [
        {"user_id": int(u["user_id"]), "demo_score": int(u["feature_value"]) % 101}
        for u in users
    ]


# 2. POST /predict 요청과 JSON 응답
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/predict":
            self.send_error(404)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:
                raise ValueError("잘못된 요청 크기")
            request = json.loads(self.rfile.read(size))
            response = json.dumps({"predictions": predict(request["users"])}).encode()
        except (ValueError, TypeError, KeyError, OverflowError):
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


# 3. 컨테이너 내부 8000 포트에서 서버 시작
if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
