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
