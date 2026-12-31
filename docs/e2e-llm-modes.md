# E2E용 LLM 모드별 worker 기동

frontend Playwright E2E는 worker의 LLM 모드별로 나뉜다(AIS-59). 이 문서는 모드별 기동 방법과 확인 방법, 장애 모드에서 예상되는 시간을 정리한다.

| 모드 | 용도 | 결과 |
| --- | --- | --- |
| fake | 흐름 검증(꼬리질문·채점·리포트) | `FakeLLMAdapter`가 매번 같은 결과를 돌려준다. 게이트 대기(delay·quiet·세션 대기)가 0이다 |
| outage(장애) | LLM 장애 시나리오 | 꼬리질문은 MAIN으로 대체된다. 리포트는 재시도 뒤 DLQ로 가고 세션이 `FAILED`가 된다 |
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

아래는 옛 흐름(`answer.submitted`·`interview.completed`) 기준이다. 새 흐름(AIS-106)이 켜진 환경의 시간은 아직 재지 않았다.

이 계산은 기본 설정과 `http://127.0.0.1:1`처럼 연결이 즉시 거부되는 주소를 전제로 한다. 각 LLM 호출은 수 ms 안에 `LLMUnavailableError`로 실패한다.

예상 시간은 worker 1개 기준이다. 여러 Pod여도 세션 대기는 DB 상태로 풀리므로(AIS-64) 시도마다 30초씩 기다리지 않는다. 늘어나는 시간은 다른 Pod가 받은 종료·다음 질문을 확인하는 간격(최대 1초)과 실행 자리를 얻는 시간(호출마다 1~2초 안팎, 다른 세션이 함께 돌면 그 호출이 끝날 때까지)이다. HPA 증설로 처리 중 리밸런스가 일어나면 메시지를 처음부터 다시 처리하므로 그만큼 더 걸린다. 다중 Pod의 전체 시간은 아직 실측하지 않았다.

| 설정 | 기본값 |
| --- | --- |
| 메시지 재시도 `KAFKA_RETRY_*` | 1s → 2s → 4s, 최대 3회(첫 시도 포함 4번) |
| 리포트 레이스 가드 `REPORT_PENDING_WAIT_SECONDS` / `_POLL_SECONDS` | 60s / 2s |
| 백그라운드 고정 delay `LLM_BACKGROUND_DELAY_SECONDS` | 3s (리포트 워커 직접 채점·리포트 호출마다, 선점 재시도 제외) |
| quiet `LLM_BACKGROUND_QUIET_SECONDS` | 5s (마지막 꼬리질문 호출이 끝난 뒤) |
| 세션 대기 `LLM_BACKGROUND_SESSION_WAIT_SECONDS` | 30s (답변 채점이 다음 질문 응답 또는 면접 종료를 기다리는 상한) |
| 메시지 처리 예산 `KAFKA_MESSAGE_BUDGET_SECONDS` | 480s |

### 꼬리질문: 즉시 MAIN으로 대체

`/ai/v1/questions/next`는 Ollama 연결이 거부되자마자 본질문으로 대체한다. 꼬리질문 타임아웃(11초)까지 기다리지 않는다. 실측(2026-12-11, outage 모드)은 `questionType: "MAIN"`, `fallback: true`, 응답 0.13초였다.

### 답변 채점(`answer.submitted`): 문항 FAILED

1. 세션 대기: 그 세션의 다음 질문 응답이 끝나거나 면접이 종료될 때까지 기다린다(상한 30s). 마지막 답변은 `interview.completed`를 받거나 DB 세션 상태가 바뀐 것을 확인하면 풀린다.
2. quiet: 마지막 `/next` 응답 뒤 5s가 지나야 호출한다.
3. 호출이 즉시 실패하면 1s, 2s, 4s 간격으로 재시도한다. 재시도마다 1~2단계를 다시 확인하지만, 이미 풀려 있으면 바로 진행한다.
4. 재시도를 모두 쓰면 `answer.submitted.dlq`로 보내고 DLQ 훅이 문항을 `FAILED`로 바꾼다.

다음 질문 응답이 끝난 뒤 문항이 FAILED가 되기까지 약 5~12초(quiet + 7s)가 걸린다.

### 리포트(`interview.completed`): 세션 FAILED

1. 첫 시도의 레이스 가드는 `PENDING`·`ANALYZING` 문항이 없어질 때까지 2s 간격으로 확인한다. 마지막 답변이 위 절차로 FAILED가 되면 끝나므로 약 7~12초가 걸린다(상한 60s).
2. 직접 채점: 첫 FAILED 문항을 채점하려면 delay 3s를 기다려야 하고, 호출은 즉시 실패한다. 문항을 다시 FAILED로 표시하고 예외를 낸다.
3. 재시도 1·2·3회차는 레이스 가드 대기 없이 바로 직접 채점한다(문항이 모두 FAILED). 회차마다 3s delay 뒤 실패한다.
4. 재시도를 모두 쓰면 `interview.completed.dlq`로 보낸다. DLQ 훅이 세션을 `FAILED`로 바꾸고 `report.generated`(`status: FAILED`)를 발행한다.

| 구간 | 시간 |
| --- | --- |
| 레이스 가드(첫 시도) | 약 7~12s (상한 60s) |
| 시도 4번 × delay 3s | 12s |
| 재시도 백오프 1+2+4 | 7s |
| **`interview.completed` 처리 시작부터 세션 FAILED까지** | **약 25~30초** (상한은 레이스 가드 60s + quiet 대기를 더해 약 85초) |

처리 예산(480s)에는 걸리지 않는다. 사유는 `RETRIES_EXHAUSTED`, `X-Retry-Count: 3`이다. E2E 대기 한도는 여유를 두어 90~120초를 권장한다.

주의할 점:

- 연결이 거부되지 않고 응답이 없는 주소를 쓰면(예: 방화벽에 막힌 원격 IP) 호출마다 채점 타임아웃 60s를 기다린다. 이때는 처리 예산(480s)이 먼저 끝나 사유가 `BUDGET_EXCEEDED`가 되고, 시간도 수 분으로 늘어난다. 장애 E2E에는 `http://127.0.0.1:1`을 쓴다.
- 처리 시간은 `interview.completed`를 받은 때부터 잰다. Core API가 이벤트를 발행하기까지 걸리는 시간은 포함하지 않는다.
