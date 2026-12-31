# Contributing Guide

프로젝트의 Git 형상관리 및 협업 규칙 원문은 아래 문서를 참고한다. 이 파일은 레포에서 바로 참고할 수 있도록 핵심 규칙을 요약한 것이며, 원문이 바뀌면 함께 갱신한다.

- Git 형상관리 규칙: https://dkfxnqlxmrkt.atlassian.net/wiki/x/AYD0AQ

## 초기 설정

레포를 clone한 뒤 한 번 실행한다. (로컬 git 설정이라 저장소에 포함되지 않는다.)

```bash
git config core.hooksPath .githooks     # 커밋 메시지 형식 검사 훅 활성화
git config commit.template .gitmessage.txt
```

## Branch

| 브랜치 | 용도 | 분기 기준 | 병합 대상 |
| --- | --- | --- | --- |
| `main` | 최종 안정 버전 | - | - |
| `develop` | 개발 기능 통합 | - | `main` |
| `feature/*` | 신규 기능 | `develop` | `develop` |
| `fix/*` | 버그 수정 | `develop` | `develop` |
| `chore/*` | 설정 및 유지보수 작업 | `develop` | `develop` |
| `hotfix/*` | 운영 긴급 수정 | `main` | `main`, `develop` |

- 영문 소문자, 단어 구분은 하이픈(`-`)
- 이슈 번호가 있다면 포함 (예: `feature/ais-19-kafka-producer`)
- `main`, `develop`에 직접 커밋하지 않는다. (`.githooks/pre-push`가 두 브랜치로의 직접 Push를 차단한다.)

## Commit Convention

Conventional Commits 규칙을 따른다. `.githooks/commit-msg`가 제목 형식을 검사한다.

```
<type>(<scope>): <subject>

<body>

<footer>
```

| type | 의미 |
| --- | --- |
| `feat` | 새로운 기능 추가 |
| `fix` | 버그 수정 |
| `refactor` | 코드 구조 개선 |
| `docs` | 문서 수정 |
| `test` | 테스트 추가 및 수정 |
| `chore` | 설정 및 기타 유지보수 |
| `build` | 빌드, 의존성 변경 |
| `ci` | CI/CD 변경 |
| `perf` | 성능 개선 |
| `style` | 코드 스타일 수정 |
| `revert` | 이전 커밋 되돌리기 |

- scope는 선택이며 영문 소문자 (예: `auth`, `interview`, `db`)
- subject는 한국어 명령형으로 간결하게 (`추가`, `수정`, `삭제`)
- 하나의 커밋에는 하나의 논리적 변경만 담는다.
- body에는 필요할 때 변경 이유와 주요 변경 사항을 적는다.
- footer에는 관련 Jira 이슈를 적는다. (예: `Refs: AIS-19`)
- 호환되지 않는 변경은 `feat(api)!:` 또는 footer의 `BREAKING CHANGE:`로 표시한다.
- 훅 검사를 건너뛰는 `--no-verify`는 사용하지 않는다.

예시:

```
feat(auth): JWT 로그인 기능 추가

- Access Token 발급 기능 구현
- Refresh Token 재발급 API 추가

Refs: AIS-17
```

## Pull Request

- 작업 브랜치 → `develop`으로 PR을 생성한다.
- `.github/pull_request_template.md` 항목(작업 목적, 주요 변경 사항, 테스트 및 검증 결과, 관련 이슈)을 모두 채운다.
- PR 제목은 Conventional Commits 형식으로 작성한다. (예: `feat(auth): JWT 로그인 기능 추가`)
- 작업 브랜치 → `develop`은 Squash Merge, `develop` → `main`은 Merge Commit을 사용한다.
- 병합 후 작업 브랜치는 삭제한다.

GitHub 저장소 설정 (레포 파일이 아니라 Settings → General → Pull Requests에서 관리):

- Squash 커밋 제목 기본값: PR 제목 → PR 제목이 그대로 `develop` 커밋 제목이 된다.
- Squash, Merge commit만 허용 (Rebase 비활성화)
- 병합 후 브랜치 자동 삭제

## 코드 스타일

- Ruff로 Python 코드를 포맷·린트한다. (`ruff format`, `ruff check`, 설정은 `pyproject.toml`)
- CI(GitHub Actions `.github/workflows/ci.yml`, 체크 이름 `test`)에서 `ruff format --check`, `ruff check`, `pytest`가 실패하면 `develop` 병합이 막힌다(필수 체크).
- 커밋 전에 `ruff format . && ruff check --fix .`로 포맷을 적용한다.

## 의존성 버전

`pyproject.toml`에는 직접 의존성의 하한만, `constraints.txt`에는 개발용·간접 의존성까지 실제 설치 버전을 적는다. 로컬·CI·이미지가 모두 `pip install -c constraints.txt`로 설치한다. 의존성을 추가하거나 버전을 올리는 절차:

1. 새 의존성이면 `pyproject.toml`에 추가한다.
2. `.venv`를 현재 고정 버전에 맞춘다(설치 명령은 `CLAUDE.md` "주요 명령어").
3. 올릴 패키지만 `-c` 없이 설치한다. torch는 CPU 인덱스에서만 받는다(CUDA 휠 방지).
   ```bash
   pip install -U <패키지>                                                  # 새 의존성은 pip install -e ".[dev]"
   pip install -U torch --index-url https://download.pytorch.org/whl/cpu   # torch를 올릴 때
   ```
4. `pip check && pip freeze --exclude-editable > constraints.txt` 실행 후 `git diff constraints.txt`로 의도한 패키지만 바뀌었는지 확인한다.
5. 검증 명령과 `docker build`를 통과시킨 뒤 PR을 만든다.

CI의 "의존성 고정 확인" 단계는 설치 결과가 `constraints.txt`와 한 줄이라도 다르면 실패한다.

## 보안

- 비밀번호, API Key, Secret 등 민감 정보는 커밋하지 않고 환경변수로 주입한다.
- 면접 DB 스키마는 `ai-interview-backend`의 Flyway 마이그레이션이 원본이다. 이 레포의 마이그레이션은 AI Worker 전용 DB용 Alembic(`migrations/`)만 둔다.
