# 세팅
- 생성
```
    # 생성
    docker compose up -d --build
    # 로그
    docker compose logs -f airflow


    # 해제
    docker compose down
```

- 접속
```
    http://localhost:8080
```

- 비번 확인
```
    docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```