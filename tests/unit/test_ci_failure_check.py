"""AIS-65 CI 실패 확인용 임시 테스트. 바로 revert한다."""


def test_ci_must_fail() -> None:
    assert 1 == 2, "CI 실패 확인용 (AIS-65)"
