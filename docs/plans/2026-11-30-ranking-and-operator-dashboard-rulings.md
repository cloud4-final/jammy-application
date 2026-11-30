# 검토 반영 결정 (2026-11-30)

이 문서는 계획서 `2026-11-30-ranking-and-operator-dashboard.md`보다 우선한다. 검토: Codex(제어 안전성), agy(범위, 보안).

## 열린 질문 확정
Q1~Q10은 계획서의 권장 기본값으로 확정한다. 단 Q2의 순번 회전 기준은 아래 R1을 따른다.

## 반드시 반영
- R1. 순번 1순위는 지시 `received_at`이 아니라 그 지시에서 처음 `acked`된 시각이다. 동률은 `instruction_id`, 누적 kW, `asset_id COLLATE "C"` 순.
- R2. ranking 계산과 claim은 transaction 안에서 generation, epoch, lease freshness를 다시 확인한 뒤 쓰고 commit한다. 불일치면 rollback. SQL 실행 시간을 `statement_timeout`으로 제한한다. 기존 전송 전 검사 2회는 유지한다.
- R3. 제외 사유, 순번, 배분 가능 출력은 한 번의 snapshot에서 계산한다. 미래 시각 telemetry는 허용 clock skew를 넘으면 제외한다. missing, stale, future test를 둔다.
- R4. 이상 판정: incident는 solar만. drop은 그 command의 `sent_at` 이후 구간과 비교한다. 최신 command는 `sent_at IS NOT NULL`만 보고 안정적인 tie-break를 둔다.
- R5. ranking mode에서는 앞선 `dispatched`/`partially_dispatched` 지시의 유효 구간이 남아 있으면 새 지시를 claim하지 않는다. 대기 지시는 이후 claim하거나 만료한다.
- R6. 누적 감축량 column은 제한 없는 `numeric`.
- R7. `refresh_ranking()`은 `ALLOCATION_MODE=ranking`일 때만 실행한다. proportional mode에는 추가 DB 부하가 없어야 한다.
- R8. 재시도 test: gateway 수신 후 DB ACK 전에 재시작해도 같은 `command_id`와 같은 배분이 유지된다.
- R9. CSRF: `urlsplit(origin).netloc == host`, POST에 Origin이 없거나 `null`이면 거부, media type은 `;` 앞만 비교, body 64KiB 제한.
- R10. dashboard Service는 ClusterIP만 허용. dashboard DB pool은 `default_transaction_read_only=on`. HMAC key id는 `dashboard` 고정.
- R11. 지시 상세 route는 `/api/instructions/{id:path}`. 최신성 기준은 `ALLOCATION_STATE_MAX_AGE`(기본 120s)를 읽는다. `instruction_id`의 NUL 검사를 instruction-api와 같게 한다.

## 제외
- overview의 60분 합계 그래프. 출력 그래프는 발전소 상세에만 둔다.

## 보고에 남길 것
- 관측 감축량은 plantsim이 계측에 영향을 주지 않으면 fixture data임을 UI와 문서에 표시한다.
