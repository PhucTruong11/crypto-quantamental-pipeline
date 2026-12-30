# Phương án D · sự kiện sau khi công bố Serving (Transactional Outbox + Claim-Check)

**AWS v0.0.1** chạy batch trực tiếp. [Sơ đồ Lightsail](diagrams/aws-v0.0.1.svg) không có broker, relay hay consumer. P6.3 là tính năng đã kiểm chứng trong môi trường cô lập.

## P6.3 · Chính sách phân phối

Batch vẫn ghi Bronze trực tiếp. Khi bật sự kiện, WAP ghi con trỏ và Outbox trong một giao dịch. Relay chuyển sự kiện lên `serving.release.v1`. Web tiếp tục đọc Serving độc lập với broker. Không chèn Kafka vào đường ingest.

| Scope | Consumer kiểm tra | Lý do |
|---|---|---|
| Hourly, Ops | Release PostgreSQL theo ID, kiểm checksum và số dòng | Tránh tạo gói mỗi giờ. Cần đọc trước khi release bị dọn |
| Daily, History | Manifest và Parquet bất biến theo ID, SHA-256, TTL | Cho phép phát lại ngoài cửa sổ PostgreSQL khi gói còn hạn |

Giữ batch trực tiếp mặc định. Chế độ chọn lọc phải kiểm cả hai đường, chặn ACK nếu thiếu gói bắt buộc. Không phát hồi tố cho release cũ. Tách nhóm consumer khi đổi chính sách. Trước khi dừng relay cần kiểm backlog, lỗi DLQ và offset. Giữ kho gói và volume để phục hồi.

**Đã triển khai & kiểm chứng cô lập ngày 29/12/2026 ([004_serving_outbox.sql](../sql/serving/004_serving_outbox.sql), [src/load/outbox.py](../src/load/outbox.py), [src/load/wap.py](../src/load/wap.py), [src/load/cli.py](../src/load/cli.py)).** Broker Redpanda giữ ở trạng thái tùy chọn (mặc định tắt cho đến khi bật consumer thật của [Harness P9](ai_ml_harness.md)). Airflow vẫn chạy batch và ghi Bronze trực tiếp; Web Dashboard đọc PostgreSQL `serving.*` ngay cả khi broker tắt hoặc mất kết nối.

```mermaid
flowchart LR
  A[Hourly / Daily / History] --> B[dbt + tests] --> C[WAP Staging & 2-Way Audit]
  C -->|P6.3 · Daily / History| S[(ZSTD Parquet Claim-Check + SHA-256)]
  C -->|Một giao dịch 1-TX| D[(Pointer + audit + state.serving_outbox)]
  D -->|Serving chỉ đọc| E[QuantVision & Streamlit]
  D -->|Sau commit · DISTINCT ON scope| F[outbox-relay] -->|key=scope · P0..P3| G[serving.release.v1]
  G --> H[outbox-consume]
  D -.->|Hourly / Ops · to_release_id| H
  S -.->|Kiểm SHA-256 & TTL| H
  H -->|Lỗi dữ liệu / hết hạn| Q[serving.dlq.v1 + tạm dừng riêng scope lỗi]
```

## Quyết định CDC cho AWS v0.0.1

Giữ batch và WAP. Binance, OKX và DefiLlama cung cấp API, không cấp nhật ký thay đổi của cơ sở dữ liệu nguồn. CDC trên PostgreSQL chỉ nhìn thấy điều Quant đã ghi. Nó không phát hiện nến đến muộn ở sàn. Mỗi lần huấn luyện hay cập nhật cache cần biết **bản nào đã qua kiểm tra và được công bố**, kể cả rollback. Theo dõi thay đổi từng dòng staging dễ phát tín hiệu trước khi đủ các scope.

1. Với web và Copilot theo yêu cầu, đọc release hiện hành. Không cần broker thường trực. Khi có consumer chạy nền, thử outbox và relay hiện có trước. Đo p95 từ commit đến lúc consumer xác nhận, tuổi sự kiện cũ nhất và chi phí truy vấn.
2. Chỉ đánh giá CDC nếu cần đồng bộ thay đổi từng dòng từ một hệ thống giao dịch có quyền đọc log, hoặc relay không đạt mục tiêu độ trễ đã đo. Với trường hợp thứ hai, thử [Debezium Outbox Event Router](https://github.com/debezium/debezium/blob/main/documentation/modules/ROOT/pages/transformations/outbox-event-router.adoc) trên PostgreSQL riêng. Chỉ lấy sự kiện mới từ outbox, không phát lại do cập nhật trạng thái gửi. Giữ hợp đồng thứ tự, chống trùng, rollback, TTL và hoàn tất đa scope ở consumer.
3. Chạy thử mất kết nối, phát trùng và quay lại relay từ mốc đối soát. Không để hai publisher cùng phát vào topic thật. Theo dõi [WAL bị giữ bởi replication slot](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html), thử giới hạn đĩa và phục hồi trước quyết định. Không thay wal_level hay tạo slot trên cụm dùng chung LapLapTech.

## Chế độ phát sự kiện sau P5.1–P5.3

Mặc định WAP chỉ ghi Serving và audit. Đặt `SERVING_OUTBOX_ENABLED=1` trong **tiến trình publish và rollback** để tạo sự kiện tham chiếu PostgreSQL, hoặc cấu hình `SERVING_CLAIM_CHECK_DIR` / `--claim-check-dir` để bật cả outbox lẫn Parquet. Các lần công bố khi tắt không được phát hồi tố. Trước khi bật consumer lần đầu, công bố một bộ mốc đủ scope và kiểm tra thứ tự.

Khi đã bật, lỗi broker vẫn để lại `PENDING`. Không xóa hàng chờ để giải phóng ổ đĩa. Theo dõi tuổi hàng chờ, dung lượng, hạn gói, chạy relay và kiểm tra lag trước khi tắt. Đổi chế độ không xóa sự kiện cũ. Cấu hình chạy thử [P5 có Kafka](rehearsal-p5-20261229.md) tách khỏi mạng dùng chung.

## 1. Hợp đồng kiến trúc & 5 chốt an toàn đã triển khai

1. **Transactional Outbox tách rời bảng audit (`1-TX` cùng WAP):**
   - Khi bật sự kiện, `publish_scope` và `rollback_scope` đổi `state.serving_active_release` và ghi `state.serving_outbox` trong **cùng một giao dịch PostgreSQL** dưới khóa `crypto_quant:serving_publish`.
   - `state.serving_outbox` **không gắn `ON DELETE CASCADE`** tới `state.serving_releases`; dọn bản cũ không bao giờ làm mất lịch sử hoặc sự kiện chờ phát. Ngoài ra `prune_releases` tự động ghim mọi `to_release_id` còn `PENDING` trong outbox hoặc còn hạn trong `state.serving_release_leases`.
   - Nếu `publish_scope` lỗi ở bước Write hoặc Audit, giao dịch không commit → `0` dòng sinh ra trong `state.serving_outbox`, `scope_seq` không tăng và thư mục Claim-Check nháp được dọn sạch.
2. **Thứ tự đơn điệu không khe hở (`scope_seq`) & rào chắn đa scope (`batch_scopes`):**
   - Thứ tự từng scope được cấp từ bảng đếm `state.serving_scope_seq` ngay dưới advisory lock của WAP (không dùng `SERIAL`/`SEQUENCE` tự do để tránh lỗ hổng thứ tự dưới `READ COMMITTED`).
   - Mỗi lần publish nhiều scope trong một giao dịch (ví dụ `daily + ops` hoặc `all`) dùng chung `tx_id` và mảng chuẩn hóa `batch_scopes` (ví dụ `["daily", "ops"]`), giúp consumer biết chính xác khi nào toàn bộ lô phát hành đã hội tụ (`batch_complete = true`).
   - Message gửi lên `serving.release.v1` với `key = scope` và ánh xạ cố định 4 scope → 4 partition (`hourly=0`, `daily=1`, `history=2`, `ops=3`) để tránh va chạm hash và cô lập hoàn toàn từng scope. Không chứa dòng dữ liệu, đường dẫn máy chủ hay thông tin kết nối; `event_id` là SHA-256 của toàn bộ phong bì JSON chuẩn hóa.
3. **Immutable Claim-Check (`parquet_bundle_v1`) & bảo toàn `DECIMAL(38, 18)`:**
   - Sự kiện nhỏ mang trực tiếp `row_counts`, `as_of_utc`, `source_hourly_release_id` và `checksum_sha256`.
   - Khi đặt `SERVING_CLAIM_CHECK_DIR` (hoặc `--claim-check-dir`), WAP xuất gói bất biến `releases/<scope>/<release_id>/<table>.parquet` (nén ZSTD, ngữ cảnh `Decimal` 38–50 chữ số bảo toàn cả khối lượng token > 28 chữ số, số âm L2 và `NULL != 0`) kèm `manifest.json` chứa SHA-256 từng tệp và hạn `expires_at_utc`.
   - Consumer kiểm chống leo thư mục/symlink, kiểm SHA-256 của manifest + từng tệp Parquet + digest dòng chuẩn hóa khớp `checksum_sha256`. Nếu gói thiếu hoặc quá hạn `expires_at_utc`, nâng lỗi `MissingReleaseSnapshotError` / `ExpiredReleaseSnapshotError` và **tuyệt đối không đọc bản hiện hành từ `serving.*` để thế vào**.
4. **Relay theo đầu hàng từng scope & Consumer idempotent / Rollback:**
   - `relay_pending_outbox` giữ khóa riêng `crypto_quant:serving_outbox_relay` (không chặn WAP), chỉ lấy `PENDING` có `scope_seq` nhỏ nhất của mỗi scope (`DISTINCT ON (scope)`), nên một scope đang backoff không bao giờ bị sự kiện sau nhảy cóc và không chặn 3 scope còn lại. Chỉ đánh dấu `ACKED` sau khi nhận broker delivery ACK hợp lệ (`partition >= 0`, `offset >= 0`).
   - `consume_release_events` kiểm `event_id` trong `state.serving_consumer_events`, ghi bền kết quả cùng `state.serving_consumer_state` trong **1 giao dịch PostgreSQL trước khi `consumer.commit(asynchronous=False)`**. Khi nhận `ROLLBACK`, toàn bộ kết quả `APPLIED` của bản bị gỡ được chuyển sang `INVALIDATED` và `active_release_id` lùi về bản đích.
5. **Cô lập DLQ (`serving.dlq.v1`) và CLI gỡ tắc có kiểm toán:**
   - Khi một sự kiện lỗi dữ liệu/checksum/hết hạn, consumer gửi thông báo chẩn đoán sang `serving.dlq.v1` (có ACK), ghi `OPEN` vào `state.serving_consumer_dlq` và đặt `blocked_seq` cho đúng `(consumer_group, scope)` đó. Các sự kiện kế tiếp của scope bị lỗi sẽ dừng lại (seek/pause riêng partition đó), trong khi 3 scope khác trên các partition còn lại vẫn xử lý bình thường.
   - Người vận hành khôi phục bằng `python -m src.load.cli outbox-dlq --group <grp> --event-id <id> --action replay` (sau khi sửa/khôi phục snapshot) hoặc `--action skip --reason "..."` (bắt buộc có lý do kiểm toán), đồng thời giám sát độ trễ tồn đọng qua `python -m src.load.cli outbox-status`.

Khi các partition về đồng thời, consumer lấy khóa giao dịch theo nhóm và `tx_id` trước khi xác định lô đã đủ. Mỗi lần đọc bản tin bắt đầu bằng payload riêng. Nếu không đọc được phong bì, DLQ ghi topic, partition và offset của bản tin hiện tại. Rollback có Claim-Check luôn xuất gói mới từ đúng release đích trong PostgreSQL, dùng thư mục có hậu tố `~<uuid>` và hạn mới. Gói đã phát trước đó không bị ghi đè.

## 2. P6.3 · Bật có chủ đích

- Dùng cùng phiên bản code và `SERVING_SELECTIVE_CLAIMS=1` cho publish, rollback, consume và replay DLQ. Publisher cần `SERVING_CLAIM_CHECK_DIR` ghi được. Thư mục này đã bật Outbox. Consumer chỉ cần đọc gói. Bỏ `--require-claim-check` trong chế độ hỗn hợp vì cờ đó bắt buộc gói cho cả bốn scope.
- Với Airflow của Quant, `CRYPTO_QUANT_SELECTIVE_EVENTS=1` khi parse DAG chọn image `crypto-quant-runtime:p63` và mount `.local/claims` chỉ ở task publish. Cần tạo thư mục và migrate Serving trước. Rollback chạy ngoài DAG cần mount cùng kho cho phép ghi. Không dùng image cũ để rollback khi đã bật Outbox.
- Sau khi kiểm tra topic và quyền, dùng service `events` của [Compose local](../compose.yaml) để chạy từng lệnh. Đây là CLI chạy một lần. Khi dùng thường xuyên cần điều phối relay và consumer riêng. Không bật lịch qua các lệnh này.

```powershell
docker compose run --rm --no-deps events python -m src.load.cli outbox-relay
docker compose run --rm --no-deps events python -m src.load.cli outbox-consume --group quant-selective-v1 --timeout 6
docker compose run --rm --no-deps events python -m src.load.cli outbox-status
```

Trước khi chuyển từ P5-D, xả hết backlog và kiểm tra sequence từng scope. Nhóm mới cần lịch sử từ sequence 1 hoặc mốc khởi tạo đã đối soát. Không đổi nhóm để bỏ qua khoảng trống. Theo dõi lag cả sau ACK của broker. Khi release PostgreSQL bị dọn, consumer Hourly/Ops phải chặn scope nếu chưa xác minh. TTL gói mặc định 168 giờ. Xem [phép thử cô lập](p6-local.md#p63).

## 3. CLI cũ · gói cho mọi scope

```bash
# Publish kèm xuất gói Claim-Check bất biến (TTL mặc định 168 giờ)
python -m src.load.cli publish --scope daily --claim-check-dir /tmp/serving-claims

# Quét và đẩy outbox đã commit lên Kafka (serving.release.v1)
python -m src.load.cli outbox-relay --bootstrap crypto-quant-redpanda:9092

# Tiêu thụ idempotent + kiểm định Claim-Check SHA-256
python -m src.load.cli outbox-consume --group quant-harness-v1 \
  --bootstrap crypto-quant-redpanda:9092 --claim-check-dir /tmp/serving-claims --require-claim-check

# Kiểm tra tuổi backlog SLA và các scope đang tạm dừng do DLQ
python -m src.load.cli outbox-status --max-pending-age-seconds 900

# Phát lại hoặc bỏ qua có lý do một sự kiện trong DLQ
python -m src.load.cli outbox-dlq --group quant-harness-v1 --event-id <sha256> --action replay \
  --claim-check-dir /tmp/serving-claims --require-claim-check
```

## 4. Bằng chứng nghiệm thu cô lập (29/12/2026)

Đã kiểm chứng bằng unit test offline ([test_serving_outbox.py](../tests/unit/test_serving_outbox.py)), integration test trên PostgreSQL 16 ([test_serving_wap_postgres.py](../tests/integration/test_serving_wap_postgres.py), gồm kiểm `crypto_quant_reader` bị từ chối `SELECT` trên cả 6 bảng `state.serving_*` mới) và diễn tập E2E Docker cô lập (`quant-p5d-lab`: PostgreSQL 16 + Redpanda `v24.3.1` + `confluent-kafka 2.12.2` + bản sao chỉ đọc catalog Gold thật 50 mã / `19.450` dòng giá ngày):

| Hạng mục đo / kịch bản lỗi | Kết quả thực tế |
|---|---|
| Publish `all` (4 scope, 14 bảng) + xuất Claim-Check ZSTD Parquet khi broker tắt | **`5,12s`** · `6,78 MiB` (`7.108.139 B`) cho đủ 14 bảng · Serving vẫn đọc bình thường |
| Relay 4 sự kiện qua `serving.release.v1` (`partitions 0..3`, `acks=all`, idempotent) | **`886,5 ms`** · backoff đúng khi broker từ chối kết nối, không đảo thứ tự `scope_seq` |
| Consume 4 scope + kiểm SHA-256 từng tệp Parquet & digest `DECIMAL(38,18)` | **`3,08s`** · hội tụ `batch_complete = true` đúng ở scope thứ 4 của cùng `tx_id` |
| Tiêm lỗi giữa publish / crash sau ACK / crash trước commit offset / gửi trùng | `0` outbox rác khi publish lỗi; `0` nhân đôi trạng thái khi phát trùng hoặc crash |
| Rollback `daily` qua Kafka + sửa 1 byte Parquet → `serving.dlq.v1` → `replay` | Bản `v2` chuyển `INVALIDATED`; `daily` dừng tại `seq=4` nhưng `hourly` (`P0`) vẫn tiến; sau `replay` đạt `TOTAL-LAG = 0` trên cả 4 partition (`offsets 2, 6, 1, 1`) |
| Tài nguyên container diễn tập (`docker stats`) | Redpanda `v24.3.1`: **`101,9 MiB` / `640 MiB`** (`0,38%` CPU, `4` PIDs); PostgreSQL 16: **`61,7 MiB` / `256 MiB`** |
| **P6.3 A/B chọn lọc (`quant-p63a` vs `quant-p63b`, 30/12/2026)** | `13/13` view khớp, `186 FRESH`; `0` Parquet cho Hourly/Ops (`pg_release`), `4,39 MiB` Daily + `0,22 MiB` History (`claim_check`); DLQ thiếu gói `history` replay thành công (`TOTAL-LAG = 0`, offsets `1/1/1/2`); broker `+163–170 MiB` RAM (`~168,8 MiB`), `broker+events` `2,40–3,72` CPU-giây ([chi tiết A/B](p6-local.md#p63)) |

## 5. Lịch sử

Thiết kế WebSocket 5 phút đã nghỉ ngày 28/12/2026. Kết quả thử nghiệm cũ nằm trong [HISTORY](../HISTORY.md). P5-C (Claim-Check sau Raw) được giữ làm bài lab đối chứng trong [kế hoạch Batch + Kafka](../tasks/batch-kafka-plan.md); hai DAG thật vẫn ghi Bronze trực tiếp và chỉ phát sự kiện sau Serving theo Phương án D khi bật relay. [Runbook Docker](docker-local.md#broker-kafka-tùy-chọn) mô tả cấu hình broker.
