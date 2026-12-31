# E2E용 LLM 모드별 worker 기동

frontend Playwright E2E는 worker의 LLM 모드별로 나뉜다(AIS-59). 이 문서는 모드별 기동 방법과 확인 방법, 장애 모드에서 예상되는 시간을 정리한다.

| 모드 | 용도 | 결과 |
| --- | --- | --- |
| fake | 흐름 검증(꼬리질문·채점·리포트) | `FakeLLMAdapter`가 매번 같은 결과를 돌려준다. 게이트 대기(delay·quiet)가 0이다 |
| outage(장애) | LLM 장애 시나리오 | 꼬리질문은 MAIN으로 대체된다. 채점은 재시도 뒤 DLQ로 가고, 실패 결과를 받은 Core API가 세션을 `FAILED`로 바꾼다 |
| real | 실제 Ollama(수동 실행, 느림) | 실측 꼬리질문은 7~13초, 채점은 9~22초다 |

## 확인 엔드포인트

`/ai/v1` 내부 계약 밖이다. Core API는 이 엔드포인트를 호출하지 않는다.

| 경로 | 응답(항상 200) | 외부 호출 |
| --- | --- | --- |
| `GET /health` | `{"status":"UP","llmProvider":"fake"}` | 없음(liveness) |
| `GET /health/llm` | `{"llmProvider":"ollama","reachable":false}` | fake면 없음(`reachable: true`). ollama면 Ollama `GET /api/tags`를 1초 타임아웃으로 호출한다 |

- `llmProvider`: `"fake"` \| `"ollama"` (`LLM_PROVIDER` 값)
- `reachable`: Ollama `/api/tags`가 2xx면 `true`다. 연결 거부·타임아웃·HTTP 오류·잘못된 URL이면 `false`다(오류 응답이 아니다). 모델이 pull돼 있는지는 확인하지 않는다.
- 응답에는 Ollama URL·모델 이름·비밀값을 넣지 않는다.

E2E 시작 점검 기준:

| 모드 | `/health` `llmProvider` | `/health/llm` `reachable` |
| --- | --- | --- |
| fake | `fake` | `true` |
| outage | `ollama` | `false` |
| real | `ollama` | `true` |

## 모드별 기동

공통 조건은 다음과 같다. infra docker compose(PostgreSQL·Kafka)가 떠 있고, infra `.env`에 `DB_PASSWORD` 등이 채워져 있어야 한다. 명령은 레포 루트에서 venv를 활성화한 상태로 실행한다. 환경변수는 `.env` 값보다 우선한다.

```bash
# fake
LLM_PROVIDER=fake uvicorn app.main:app --port 8000

# outage: ollama 모드인데 접속할 수 없는 주소(닫힌 포트, 연결이 즉시 거부된다)
LLM_PROVIDER=ollama OLLAMA_BASE_URL=http://127.0.0.1:1 uvicorn app.main:app --port 8000

# real: 먼저 `ollama pull qwen2.5:3b && ollama serve`
LLM_PROVIDER=ollama uvicorn app.main:app --port 8000
```

확인:

```bash
curl -s localhost:8000/health       # {"status":"UP","llmProvider":"fake"}
curl -s localhost:8000/health/llm   # {"llmProvider":"fake","reachable":true}
```

2026-12-11에 실제로 기동해 확인한 결과는 아래와 같다. `KAFKA_CONSUMERS_ENABLED=false`로 띄웠고, 응답 시간은 curl `time_total` 값이다.

| 모드 | `/health` | `/health/llm` |
| --- | --- | --- |
| fake | `{"status":"UP","llmProvider":"fake"}` | `{"llmProvider":"fake","reachable":true}` (2ms) |
| outage | `{"status":"UP","llmProvider":"ollama"}` | `{"llmProvider":"ollama","reachable":false}` (34ms) |
| real | `{"status":"UP","llmProvider":"ollama"}` | `{"llmProvider":"ollama","reachable":true}` (26ms) |

- outage 모드에서는 기동 중 LLM 워밍업이 실패하지만 기동은 막히지 않는다. `LLM 워밍업 실패`(`llmOutcome: "unavailable"`, 11ms) WARNING 로그를 남기고 `lifespan startup complete`까지 진행한다(`app/llm/factory.py` `warm_up_llm_adapter`, `OllamaAdapter.warm_up`).
- 같은 PC에 다른 worker가 떠 있으면 `KAFKA_CONSUMERS_ENABLED=false`로 띄워 Consumer Group 파티션을 나눠 갖지 않게 한다. 단, 이렇게 띄우면 채점·리포트가 동작하지 않는다. E2E용 worker는 하나만 Consumer를 켠다.

## outage 모드 예상 시간

기본 설정과 `http://127.0.0.1:1`처럼 연결이 즉시 거부되는 주소를 전제로 한다. 각 LLM 호출은 수 ms 안에 `LLMUnavailableError`로 실패한다.

### 꼬리질문: 즉시 MAIN으로 대체

`/ai/v1/questions/next`는 Ollama 연결이 거부되자마자 본질문으로 대체한다. 꼬리질문 타임아웃(11초)까지 기다리지 않는다. 실측(2026-12-11, outage 모드)은 `questionType: "MAIN"`, `fallback: true`, 응답 0.13초였다.

### 채점(`scoring.requested`): 문항마다 약 8~10초 뒤 FAILED

1. 마지막 꼬리질문 호출 뒤 5초(`LLM_BACKGROUND_QUIET_SECONDS`)가 지나야 호출한다. 고정 지연은 없다.
2. 호출이 즉시 실패하면 1초, 2초, 4초 간격으로 재시도한다.
3. 재시도를 모두 쓰면 `scoring.requested.dlq`(`X-Retry-Count: 3`, 사유 `RETRIES_EXHAUSTED`)로 보내고 `scoring.finished`(`FAILED`)를 발행한다.

같은 세션의 채점은 같은 파티션이라 하나씩 처리한다.

### 종료부터 세션 FAILED까지

세션 상태는 Core API가 결과를 받아 바꾼다. 면접 중에 실패한 문항은 종료할 때 한 번 더 채점을 요청하고, 종료 뒤에 요청한 채점이 하나라도 최종 실패하면 세션을 `FAILED`로 바꾼다(나머지 문항은 아직 `ANALYZING`일 수 있다). 채점이 끝나지 않으므로 `report.requested`는 나가지 않는다.

| 상황 | 종료 → 세션 `FAILED` | 환경 |
| --- | --- | --- |
| frontend 장애 E2E 시나리오 3 | 11.3초 (테스트 표시 13.3초) | k3d `local-outage`, 1회 |
| frontend 장애 E2E 시나리오 3 | 11초 | infra compose, worker 1개, 1회 |
| 쉬지 않고 답하는 API 면접 | 44초, 51초 | infra compose, worker 1개 |

- 2026-12-31 실측이다(AIS-106·AIS-107). 답이 빠를수록 앞 문항의 채점이 파티션에 밀려 종료 뒤 대기가 길어진다.
- 장애 E2E 전체(21개)는 k3d에서 97초 걸렸다. E2E의 세션 대기 한도는 120초다.
- `FAILED` 직후 재분석하면 앞서 남은 요청이 먼저 처리돼 다시 실패하기까지 40초가 걸렸다.
- 연결이 거부되지 않고 응답이 없는 주소를 쓰면(예: 방화벽에 막힌 원격 IP) 호출마다 채점 타임아웃 60초를 기다린다. 시간이 수 분으로 늘고, 자리 대기까지 겹치면 처리 예산(480초)이 먼저 끝날 수 있다(사유 `BUDGET_EXCEEDED`). 장애 E2E에는 `http://127.0.0.1:1`을 쓴다.
