FROM apache/airflow:3.3.2

USER airflow

# 실습에 필요한 추가 패키지 목록
COPY requirements.txt /requirements.txt

# 추가 패키지를 설치할 때 Airflow 버전 유지
RUN pip install --no-cache-dir "apache-airflow==3.3.2" -r /requirements.txt
