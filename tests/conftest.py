"""전체 테스트 공통 설정."""

import os

# DB_PASSWORD는 필수 설정이다. DB에 붙지 않는 테스트도 Settings()를 만들 수 있게 더미 값을 둔다.
# 환경변수가 .env보다 우선하므로 테스트는 실제 비밀번호를 쓰지 않는다.
# (통합 테스트는 Testcontainers 값을 Settings에 직접 넣는다)
os.environ.setdefault("DB_PASSWORD", "unit-test-dummy")

# 실제 lifespan을 띄우는 테스트가 로컬 Kafka(localhost:9092)에 실제 Consumer Group으로 붙지 않도록
# Kafka 런타임을 기본으로 끈다. Kafka 통합 테스트는 Testcontainers 브로커로 런타임을 직접 만든다.
os.environ.setdefault("KAFKA_CONSUMERS_ENABLED", "false")
