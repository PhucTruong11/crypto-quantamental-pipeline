# P4 · Diễn tập Production Readiness, Phục hồi và Benchmark 4 GiB / 2 CPU · 29/12/2026

[Profile Compact P3](compact.md) · [So sánh P1 → P2](batch-runtime-p2-20261229.md) · [Kế hoạch AWS](deployment.md#4-cloud-staging--phase-3-dự-kiến) · [Roadmap](../tasks/roadmap.md)

## Phạm vi và cô lập môi trường

**Cập nhật sau P4.** Bản sao P4 chỉ có danh mục Bronze và một phần lake. Không dùng bản đó để phục hồi toàn bộ Raw và Bronze. [P5](rehearsal-p5-20261229.md) kiểm lại với manifest v2 và bổ sung broker vào ngân sách.

Mục tiêu của P4 là kiểm chứng **phục hồi sau lỗi, tính toàn vẹn bản sao lưu, khôi phục PostgreSQL và hiệu năng toàn bộ stack trong trần cứng 4 GiB RAM / 2 CPU** trên một bản sao hoàn toàn cô lập ([infra/rehearsal/compose.yaml](../infra/rehearsal/compose.yaml), mạng riêng `quant-p4`, thư mục `.local/p4`).

- **Không chạm hệ thống dùng chung:** `airflow-platform-airflow-scheduler-1` tắt xuyên suốt; 6 DAG `crypto_quant_*` và `laplaptech_pipeline` trên platform dùng chung giữ nguyên `paused`; `0` lỗi import, `0` run/task tồn. Ba dịch vụ giám sát P3 (`quant-compact-{exporter,prometheus,grafana}`) được tạm dừng trong lúc đo để nhường RAM Windows và đã bật lại ngay sau khi dừng `quant-p4`.
- **Ngân sách cứng toàn stack (không swap, tổng đúng `4.096 MiB` và `2,00` CPU khi có 1 task chạy):**

| Container trong `quant-p4` | RAM cứng (MiB) | CPU cứng | Ghi chú |
| --- | ---: | ---: | --- |
| `metadata` (PostgreSQL 16 `airflow_meta`) | 160 | 0,06 | Tách riêng metadata Airflow |
| `warehouse` (PostgreSQL 16 `quant-p4`) | 384 | 0,13 | Chứa `state` và `serving` |
| `api` (Airflow API Server) | 512 | 0,10 | 1 worker |
| `processor` (Airflow DAG Processor) | 512 | 0,08 | 1 process, mount seed RO |
| `cli` (Airflow CLI `dags test`) | 640 | 0,35 | Chạy thủ công, không chạy scheduler |
| `1 task runtime` (`BudgetDockerOperator`) | 1.024 | 1,00 | Chạy tuần tự 1 task/lần |
| `web` (QuantVision FastAPI `:13011`) | 256 | 0,08 | `reader` RO, `read_only: true` |
| `exporter` (Prometheus Exporter) | 96 | 0,04 | `reader` RO, không có `docker.sock` |
| `prometheus` (`:19090`) | 192 | 0,06 | `GOMEMLIMIT=135MiB` |
| `grafana` (`:13012`) | 320 | 0,10 | `GOMEMLIMIT=220MiB` |
| **Tổng cộng** | **4.096** | **2,00** | **Đúng trần 4 GiB / 2 CPU** |

## 1. Diễn tập phục hồi, sao lưu và đối soát dữ liệu

1. **Khởi tạo bản sao cô lập ([prepare.py](../infra/rehearsal/prepare.py)):** Sao chép lake và DuckDB đã checkpoint sang `.local/p4`, tái tạo `197` watermark từ Bronze đã kiểm toán, khởi chạy `migrate` và `publish --scope all` tại mốc `2026-12-29T04:00:00Z` (`hourly`, `daily`, `history`, `ops`). Đối soát `14/14` view Serving khớp hoàn toàn kho gốc trước khi thử lỗi.
2. **Tiêm lỗi WAP, tranh chấp writer và rollback ([recovery.py](../infra/rehearsal/recovery.py)):**
   - Giữ PostgreSQL `pg_advisory_lock` từ phiên thứ hai → writer bị chặn đúng quy tắc (`owns the advisory lock`).
   - Tiêm lỗi giữa lượt publish `daily` sau bảng `fact_price_daily` (`p4-ea470048e9f942ab94554f3fb083e3f1` ghi nhận `FAILED`) → `crypto_quant_reader` tiếp tục thấy trọn bộ bản cũ.
   - Retry cùng `release_id` thành công; replay lại lần nữa trả `already_published`, không trùng khóa; rollback về `daily-20261229T040000Z-c358aa61d291` bảo toàn đủ `19.450` khóa giá ngày.
   - Xác nhận `crypto_quant_reader` bị từ chối `USAGE` trên schema `state`.
3. **Kiểm định sao lưu SHA-256, phát hiện sửa 1 byte và mở lại DuckDB ([maintenance.py](../src/ops/maintenance.py)):**
   - Phát hiện và vá lỗi `verify_backup_dir` trước đây chưa chặn manifest có `files: []`, đường dẫn trùng/traversal (`..`), lệch kích thước hoặc thiếu thành phần bắt buộc (`duckdb`, `bronze_inventory.json`, `lake/.lake-id`). Đã thêm unit test hồi quy trong [test_ops_cli.py](../tests/unit/test_ops_cli.py).
   - Bản sao lưu `backup_20261229T054446377936Z` (`84,7 MB` DuckDB, `879` tệp Bronze, `4.632` tệp Raw) vượt qua kiểm định, mở đọc lại đủ `7` schema DuckDB ở bản sao tạm và phát hiện chính xác khi cố tình làm hỏng 1 byte.
4. **Khôi phục PostgreSQL sang database mới ([restore.py](../infra/rehearsal/restore.py)):**
   - Chạy sau khi cả Hourly và Daily hoàn tất trên `quant-p4` (trần `warehouse = 0,13 CPU / 384 MiB`): `pg_dump -Fc | pg_restore -1` sang database mới `restore_bf06416ab5c2` mất **`41,81` giây** (**`49,70` giây** gồm đối soát MD5 toàn bộ `14` view dữ liệu + `4` con trỏ `serving_releases`).
   - Khớp 100% số dòng, khóa phân biệt và checksum (`16.800` giá giờ, `19.450` giá ngày, `4.500` lịch sử DeFi, `350` snapshot, `200` Ops); đã xóa database tạm ngay sau kiểm tra.

## 2. Benchmark toàn stack 4 GiB / 2 CPU có tải API

Chạy nối tiếp `crypto_quant_batch_hourly` rồi `crypto_quant_batch_daily` ở chế độ Compact (`CRYPTO_QUANT_COMPACT=1`, `9` task/DAG) tại cùng mốc `2026-12-29T04:00:00Z` (replay cùng mốc đã đóng với dữ liệu sàn thật để đối chứng trực tiếp P3). Đồng thời luồng tải gọi `GET http://127.0.0.1:13011/api/dashboard` (gzip, timeout `20s`) mỗi `3` giây.

| Chỉ số đo thực tế (`quant-p4`, trần 4 GiB / 2 CPU) | Hourly P4 | Daily P4 |
| --- | ---: | ---: |
| Task hoàn tất | 9 / 9 | 9 / 9 |
| Từ task đầu đến hết publish (s) | 79,01 | 140,78 |
| Tổng thời gian cả CLI (s) | 138,38 | 199,07 |
| Kết quả dbt test | 99/99 PASS + 34/34 Ops | 330/332 PASS (2 WARN cũ) |
| Đỉnh tổng 10 container đồng thời (MiB) | 1.412,40 | 1.558,65 |
| Đỉnh 1 task nghiệp vụ / CLI (MiB) | 175,85 / 323,36 | 252,77 / 320,16 |
| Đỉnh `api` / `processor` (MiB) | 265,16 / 215,82 | 264,99 / 337,89 |
| Đỉnh `warehouse` / `metadata` (MiB) | 58,86 / 51,28 | 60,18 / 51,53 |
| Đỉnh `web` / `grafana` / `prometheus` / `exporter` (MiB) | 91,6 / 208,3 / 32,6 / 26,2 | 118,0 / 204,9 / 42,9 / 26,2 |
| CPU task / CLI / 8 dịch vụ nền (CPU-s) | 43,59 / 20,82 / 13,07 | 59,59 / 20,62 / 28,50 |
| CPU Windows trung bình / đỉnh (%) | 31,7 / 60,2 | 30,3 / 59,8 |
| RAM Windows khả dụng thấp nhất (MiB) | 771 | 672 |
| Mẫu đủ 10 container / tổng mẫu | 69 / 104 *(thiếu ~35s đầu CLI)* | 129 / 202 *(đủ trọn kỳ)* |
| OOM / Restart trên toàn bộ `quant-p4` | 0 / 0 | 0 / 0 |
| `/api/dashboard` (mỗi 3s, timeout 20s) | 40/40 HTTP 200 | 50/51 HTTP 200 (1 timeout >20s) |
| API toàn kỳ `p50` / `p95` / `max` (s) | 1,180 / 1,387 / 12,733 | 1,102 / 10,985 / 13,303 |
| API warm cache `p50` / `p95` (s) | 1,180 / 1,384 *(38 mẫu)* | 1,098 / 1,272 *(47 mẫu)* |
| API cold cache refresh (chu kỳ 60s, s) | 12,733 · 12,001 | 13,303 · 10,985 · 13,274 |

**Ghi chú về phép đo:**
- Trong lượt Hourly, Docker Desktop báo lỗi named pipe khi đọc song song nhiều container nên đã chuyển sang lấy mẫu tuần tự trước khi task đầu tiên chạy; phần ~35 giây khởi tạo ban đầu của CLI Hourly không có mẫu (`hourly.extra` bắt đầu từ `05:47:53Z` đến `05:49:36Z`, đủ cả `9` task container). Lượt Daily có đủ trọn `202` mẫu từ đầu đến cuối (`daily.jsonl`).
- Phía server `quant-p4-web-1` ghi nhận `92/92` request trả `200 OK` (`0` lỗi 5xx). Lần `timed out` duy nhất ở đầu lượt Daily là client cắt sau 20 giây khi container `web` đang bị ghim cứng `0,08 CPU` phải đọc lại toàn bộ Serving (`warehouse` ghim `0,13 CPU`) và nén gzip `8.400` dòng Radar.

## 3. Đối soát dữ liệu và giám sát sau hai lượt chạy

- **Release hiện hành trên `quant-p4`:**
  - `hourly`: `hourly-20261229T040000Z-5562a7cef1d8`
  - `daily`: `daily-20261229T040000Z-4e7d2b80bf05` (tham chiếu đúng `source_hourly_release_id = hourly-20261229T040000Z-5562a7cef1d8`)
  - `ops`: `ops-20261229T040000Z-94f1bfbd6c06`
  - `history`: `history-20261229T040000Z-c707cb168fd7` (giữ nguyên)
- **Đối soát 2 chiều (`crypto_quant_reader`):** So sánh `quant-p4-warehouse-1` với kho gốc `warehouse-laplaptech` cho thấy **`14/14` view khớp tuyệt đối** số dòng, số khóa phân biệt (`0` trùng khóa) và checksum MD5 nội dung nghiệp vụ (bỏ 3 cột thời điểm nạp/công bố `_ingested_at`, `latest_ingested_at`, `published_at`).
- **Ops & Freshness:** `HEALTHY`, `186 FRESH`, `0 WARN`, `0 STALE`, `14 NOT_CONFIGURED`, `15` cặp ngoại lệ OKX, `0` lệch watermark trên `186` chuỗi có cấu hình, `30` mã `RANKED` / `20` `PARTIAL` / `0` stale fundamental.
- **Prometheus & Grafana:** `up{job="quant"} = 1`, lưu đủ `21` điểm đo tài nguyên trong cửa sổ chạy (`quant_compact_cpu_cores` đỉnh `0,948` lõi; `quant_compact_memory_bytes` đỉnh `1.398,1 MB`); toàn bộ `10/10` panel Grafana hoạt động đúng (2 panel tài nguyên tự ẩn sau `30s` ngừng sampler theo thiết kế [exporter.py](../infra/compact/exporter.py)).

## 4. Kết luận cho cấu hình AWS 4 GB / 2 vCPU (P6)

1. **RAM 4 GB dư dả cho cả 10 container:** Đỉnh thực tế toàn stack chỉ **`1,56 GiB`** (`38%` của `4 GiB`), `0` OOM, `0` restart. Không cần tăng RAM lên 8 GB chỉ để chạy batch + web + giám sát.
2. **Không nên chia cứng CPU quá mảnh cho `web` và `warehouse`:** Ghim cứng `web = 0,08 CPU` và `warehouse = 0,13 CPU` tạo nghẽn giả tạo ngay cả khi phần lớn 2 vCPU đang nhàn rỗi, đẩy `p50` warm cache lên `~1,1s` và cold refresh lên `11–13,3s` (có 1 lượt vượt `20s`). Khi triển khai trên VM AWS 2 vCPU thật:
   - Nên để `web` và `warehouse` được burst CPU (ví dụ cap mềm `0,5–1,0 CPU` qua `cpu_shares` thay vì CFS hard cap `0,08`), chỉ giữ cap cứng `1,0 CPU / 1.024 MiB` cho task batch nặng.
   - Cân nhắc cache sẵn payload gzip trong `web/backend/main.py` để loại bỏ chi phí nén lặp lại trên mỗi request warm.
3. **Phần chưa kiểm ở P4:** Chưa bật `airflow-scheduler` chạy tự động 24–48 giờ, chưa chạy `History` cùng lúc, chưa đo nhiều người dùng web song song và chưa bật `Kafka D`.
