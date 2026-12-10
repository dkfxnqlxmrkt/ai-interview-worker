"""전체 테스트 공통 설정."""

import os

# DB_PASSWORD는 필수 설정이다. DB에 붙지 않는 테스트도 Settings()를 만들 수 있게 더미 값을 둔다.
# 환경변수가 .env보다 우선하므로 테스트는 실제 비밀번호를 쓰지 않는다.
# (통합 테스트는 Testcontainers 값을 Settings에 직접 넣는다)
os.environ.setdefault("DB_PASSWORD", "unit-test-dummy")
