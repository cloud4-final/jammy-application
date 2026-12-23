# archiver Rust 설계

## 유지하는 계약

- 객체 key, Parquet schema, manifest, seal, `raw-late/` 규칙과 export manifest는 Go와 같다. Go가 쓴 파일을 Rust가 이어받고, 되돌릴 때 Go가 Rust 파일을 이어받는다.
- 순서는 stage, 검사, upload, read-back SHA-256 확인, manifest, ACK다. 확인이 끝나기 전에는 ACK하지 않는다.
- 일시 오류는 3번 시도한 뒤 지연 NAK한다. 영구 오류만 `TERM permanent_error`로 끝낸다.
- Pod이 manifest를 쓰기 전에 죽으면 다음 process가 Parquet footer의 `jammy.jetstream` 정보로 manifest를 복구한다.
- `seal` 부속 명령, direct-DB export, secondary S3 복제를 모두 유지한다.

## 직렬 구간과 병렬화

Go의 `persist`는 mutex 하나를 잡고 upload와 read-back까지 끝낸다. 한 flush 안의 파일도 하나씩 처리한다.

| 구간 | Go | Rust |
|---|---|---|
| Decode | 한 goroutine | blocking pool에서 묶음을 나눠 병렬로 |
| 한 flush의 파일 | 순서대로 | 동시에 최대 4개 |
| 여러 stream | 전역 mutex로 한 줄 | owner가 다르면 동시에 |
| 색인 계산과 기록 | 전역 mutex | 색인 mutex. S3 upload 중에는 풀어 둔다 |
| Seal | 전역 mutex | owner lock을 가진 쪽만 |

Owner lock이 필요한 이유는 seal이다. 파일을 올리는 중에 다른 작업이 같은 owner의 시간을 seal하면 그 파일이 seal 목록에서 빠진다. 잠그는 순서는 owner 이름순, 그다음 색인이다.

현재 Site A는 stream마다 pod이 하나다. 그래서 전역 mutex를 없앤 효과는 여러 stream을 한 pod이 맡을 때만 나타난다. 지금 배포에서 효과가 있는 부분은 한 flush 안의 파일 병렬 처리와 병렬 decode다.

Flush 중에 다음 묶음을 미리 받는 구조는 넣지 않는다. 메모리가 stream마다 `ARCHIVE_FLUSH_BYTES`만큼 더 필요하므로 먼저 위 변경의 효과를 측정한다.

## 스레드

Decode, Parquet encode, zstd, 파일 검사는 blocking pool에서 돈다. I/O thread는 ACK 연장과 S3 전송을 계속 처리한다. 긴 압축이 `+WPI` 전송을 막지 않는다.

## Read-back

Go는 내려받은 파일을 디스크에 다시 쓴 뒤 footer를 연다. Rust는 내려받으면서 SHA-256만 계산한다. Stage 파일의 footer는 upload 전에 검사했으므로 hash가 같으면 내용도 같다. Stage 디스크 쓰기가 절반으로 준다.

## TLS

Garage 인증서는 `CA:TRUE`인 자체 서명 인증서다. Go는 받아들이지만 rustls는 `CaUsedAsEndEntity`로 거절한다. `AWS_CA_BUNDLE`이 있을 때만, 서버 인증서가 bundle 안의 인증서와 byte 단위로 같고 이름과 유효 기간이 맞으면 허용한다. 다른 검사는 그대로다. 이 bundle은 S3 연결에만 쓴다. Secondary 연결은 공개 root만 쓴다.
