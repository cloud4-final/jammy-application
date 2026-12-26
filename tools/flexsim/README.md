# 운영 지시 리허설

```sh
go test ./tools/flexsim
go run ./tools/flexsim -input tools/flexsim/testdata/operating-day.json > rehearsal.json
```

입력은 고정된 계량·예측과 운영권 변경 시점, 승인 여부가 포함된 지시 전달
기록이다. 외부 서비스에 연결하지 않는다. 결과는 사업자 포털 정산 리포트
형식의 tenant 범위 JSON이다. `report.sample_only`는 항상 `true`다. 기존
태양광 정산 API와 CSV 형식은 유지한다.

- A에서 승인한 지시가 B에도 도착한 경우 수신 기록은 따로 남기고, 같은
  ID와 본문으로는 실행 근거를 한 건만 생성한다.
- ESS 출력과 충전율, 데이터센터 마감, 지시의 유효기간과 거점의 운영권을
  확인한다. ESS 모델은 손실을 가정하지 않은 시험용 계산이다.
- 정산 화면은 수신·ACK와 동작 근거를 별도 표로 표시한다. ESS는 충·방전량과
  종료 충전율, 데이터센터는 실행 시각과 마감 준수를 표시한다.
- 예측 비교는 기존 시작 시각과 예측 피크를 낮추는 시각을 비교한다.
  추천은 작업별로 독립이며 다른 작업의 기존 일정을 고정한다. 선택한
  두 시각을 같은 모의 계량으로 다시 비교한다. 포털은 추천에 운영자
  승인이 필요함을 표시한다.

설비의 운영 이행을 표시하기 전에 실제 계량 시각, 설비별 기준선, ESS
충·방전 효율과 품질 코드, 데이터센터 작업 완료 이벤트를 합의해야 한다.
운영권이 바뀌어도 지시가 한 번만 수행되는지는 공용 전달 경로와 영속
처리 기록에서 별도로 검증한다.

## 분석 근거 기록

PyArrow와 PyIceberg의 SQL 카탈로그를 이용해 모의 이행 기록을 Iceberg에
보관한다. 같은 보고서 해시는 새로운 스냅샷을 생성하지 않는다. 이전 버전은
스냅샷 ID로 다시 읽을 수 있다. 이 디렉터리는 시험 결과 전용이다.

```sh
python tools/flexsim/analyze.py rehearsal.json ./rehearsal-analysis --spark --mlflow
```

- `--spark`에는 PySpark 4.1과 Java 17 이상이 필요하다. Iceberg에서 선택한
  스냅샷의 Parquet를 읽어 지시 유형별 실행 건수를 대조한다. 처리량 비교는
  별도의 다일 입력으로 실행한다.
- `--mlflow`는 MLflow Tracking, 예측 버전, 피크·마감·ESS 검증 수치와 입력
  파일을 연결한다. SQLite Tracking을 위해 Alembic·SQLAlchemy가 필요하다.
- OpenLineage START·COMPLETE 이벤트는 별도 이름 공간의 NDJSON에 기록한다.
  입력 해시, Iceberg 스냅샷, MLflow 실행 ID가 계보에서 이어진다. 공용
  OpenMetadata에 시험 결과가 자동 발행되지는 않는다.

`--bedrock-model-id`는 이행·추천을 설명하기 위한 Converse 요청 파일만 만든다.
Bedrock 모델 호출, 권한 부여, 거점 전환 또는 설비 지시는 이 도구에 들어 있지
않다. Flow Panel에는 운영 수신·저장·ACK 지표가 들어오면 그 지표로 경로
상태를 표시한다. 개별 지시의 모의 근거는 이 정산 리포트에서 조회한다.
## 접속점 송수전 시험

`python3 tools/flexsim/pcc_trial.py --output /tmp/pcc-trial.json`으로 태양광·ESS·데이터센터 모의 설비를 접속점 계량으로 검증한다. 기본 실행은 시간 가속 방식이다. 실제 시간 간격으로 수집하려면 `--realtime`을 추가한다.

순수전은 양수, 순송전은 음수로 기록한다. 준비 응답 60초, 유지 15분, 회복 15분, 계량 주기 5초로 시험한다. 송전 목표는 0.50 kW ±0.05 kW이고 보호 상한은 0.60 kW다. 수전 증대 지시는 기준선 대비 +0.50 kW ±0.05 kW다. 두 수전 시험에서 상한은 11.00 kW이며 초과 허용량은 0 kW다. 유지 구간은 180개 슬롯 모두가 기준을 충족해야 한다. 계량 누락·중복, ESS 예비 용량 위반, 데이터센터 복귀 에너지 부족, 회복 구간 피크에 따라 실패 또는 보류한다.

이 실행기는 모의 설비의 전력수지와 판정 규칙을 시험한다. 전력 지시 API와 실제 계량·정산 DB에 접근하는 기능은 없다.

`flexsim -listen 127.0.0.1:18317`를 실행하면 동일 시나리오를 `POST /v1/rehearsals`로 시험한다. HTTP 경로는 `tenant-demo`를 사용하며 루프백에서만 열린다. 응답은 기존 모의 설비의 지시 결과와 ACK 이력을 제공한다.

### 데이터센터 시험 작업 스케줄러

`jammy-load`에서 `datacenter_scheduler.py`, `testdata/operating-day.json`을 기존 `~/jammy-virtual-resource-control` 아래에 놓는다. 제공한 service와 timer를 같은 계정의 `~/.config/systemd/user`에 설치한 뒤 `systemctl --user daemon-reload` 및 `systemctl --user enable --now jammy-datacenter-demo.timer`를 실행한다. 신규 네트워크 리스너는 없다.

1. `python3 datacenter_scheduler.py queue RUN START DEADLINE`으로 정해진 시험 입력을 처리할 작업 한 건을 예약한다. 시각은 시간대가 있는 ISO 8601을 사용하고 시작은 분 경계에 맞춘다.
2. `python3 datacenter_scheduler.py move RUN SCENARIO.json`은 같은 작업을 대상으로 한 `tenant-demo`의 단일 승인 지시를 기존 모의 설비의 루프백 API에서 검증한다. 모의 ACK, 작업 시작 시각과 마감 검증이 일치하면 예약을 갱신한다. 같은 지시의 재시도는 `duplicate`를 반환한다.
3. `python3 datacenter_scheduler.py status RUN`에서 원래 시각과 이동 시각, 실제 시작·완료, 입력 해시와 처리 건수를 조회한다. 실행 시한이 지나면 작업을 만료 처리한다. SQLite 기록은 `~/.local/state/jammy-datacenter-demo`에 보존되고, 작업은 고정한 시험 파일만 처리한다.

원복은 `systemctl --user disable --now jammy-datacenter-demo.timer`로 새 작업 실행만 중단한다. 큐 파일은 증빙으로 보존한다. 운영 서명 지시와 고객 작업 스케줄러는 이 시험 경로의 대상 범위 밖이다.
