# Batch + Kafka · kế hoạch thay luồng 5 phút

**30/12/2026 · [P6.3](../docs/kafka_streaming_design.md)** giữ đường ghi của phương án D. Mỗi release mới phát metadata khi bật Outbox. Daily và History có thêm tham chiếu Parquet, Hourly và Ops xác minh bản trong PostgreSQL. Xem [cách đo A/B](../docs/p6-local.md#p63). Sơ đồ Raw dưới đây là thử nghiệm cũ.

**29/12/2026 · Đã triển khai & nghiệm thu cô lập [D · sự kiện sau Serving](../docs/kafka_streaming_design.md).** Giữ ingest → Bronze → dbt → WAP trực tiếp. Outbox 1-TX (`state.serving_outbox`), Claim-Check ZSTD Parquet SHA-256 (`parquet_bundle_v1`), Relay theo thứ tự từng scope, Consumer idempotent và xử lý DLQ đã kiểm chứng trên PostgreSQL 16 + Redpanda `v24.3.1` cô lập (`101,9 MiB` RAM broker, `TOTAL-LAG = 0`). Giữ broker mặc định tắt cho đến khi bật consumer thật của Harness P9. Thử nghiệm C dưới đây đã kết thúc trên đích cô lập; không nối consumer Raw vào DAG thật.

**Mốc 28/12/2026.** Giữ batch Hourly và Daily làm nguồn công bố chính. Ngừng vận hành luồng 5 phút. Thử Kafka trên giao thức tương thích của Redpanda trước khi đưa lên AWS. Mục tiêu là học cách bàn giao công việc, phục hồi sau lỗi và chuyển cloud có kiểm chứng. Chưa có bằng chứng Kafka tiết kiệm tài nguyên ở quy mô 50 mã.

## Bước 0 · Dọn luồng cũ trước

| Phạm vi | Thay đổi | Nghiệm thu |
| --- | --- | --- |
| Compose, worker và topic | Gỡ producer, consumer, detector và script tạo topic 5m. Để broker ở profile tùy chọn, giữ volume cũ | Không thể khởi động worker cũ từ Compose. Broker tắt, không xóa offset |
| Kho dữ liệu | Ngừng tạo mới bảng 5m và dừng đọc chúng. Giữ file, bảng, view và migration lưu trữ cục bộ | Đối soát số khóa, thời gian, file trước và sau. Không DROP, không thay watermark |
| Web và Streamlit | Giữ Radar ở mức nền giờ 7 ngày từ asset_baseline_7d. Gỡ biểu đồ 5m, feed, node và cảnh báo cũ | Mở được Radar trên preview và Serving. API không phụ thuộc hai view cũ. Các màn hình Quant batch vẫn dùng được |
| Airflow | Giữ nguyên DAG, Cosmos, pool, khóa DuckDB, lịch tắt | Không trigger hoặc publish. Kiểm scheduler, DAG và bộ test hiện có |

## P5 · Thử nghiệm cũ, phương án C — chỉ bàn giao sau Raw

Airflow giữ lịch, cutoff UTC, retry và giới hạn nguồn. Đường mặc định vẫn ghi Bronze trực tiếp. Chỉ bật thử nghiệm khi có kho đích cô lập và một writer. Không có topic phân việc, không khôi phục luồng 5 phút.

```mermaid
flowchart LR
  A[Batch Hourly / Daily] --> R[Raw bất biến + manifest]
  R -->|mặc định| B[Validate + merge Bronze]
  R -->|P5| O[(PostgreSQL outbox)]
  O -->|ACK| K[raw.ready.v1]
  K --> C[Consumer kiểm tham chiếu và SHA-256]
  C --> B
  C -->|lỗi dữ liệu| D[raw.dlq.v1]
  B --> W[Kiểm đủ khóa và ghi watermark]
  W -->|P5| F[Commit offset]
```

| Bước | Tiêu chí |
| --- | --- |
| 0 · Đối chứng | Phát lại cùng archive đã đóng vào hai lake trống, cùng giới hạn CPU/RAM. Tách thời gian gọi API khỏi chi phí bàn giao. |
| 1 · Hợp đồng | Một sự kiện cho cả manifest để giữ cổng kiểm đủ batch. Khóa tương đối, phiên bản, định danh lake, cửa sổ và SHA-256 của manifest, context, báo cáo nguồn. Không gửi body, URL hay credential. |
| 2 · Outbox | Gắn trạng thái bàn giao với lần chạy trong một transaction. Khi chết trước giao dịch, phát lại từ archive hoàn chỉnh. Khi chưa xử lý xong, phục hồi đúng archive trước khi nhận batch khác. |
| 3 · Producer | Một partition, ACK bắt buộc. Gửi lại cùng ID sau lỗi. Giữ Raw lâu hơn thời hạn phục hồi. |
| 4 · Consumer | Kiểm tham chiếu từ kho tin cậy, dùng lại kiểm body, validator và merge. Chỉ commit sau khi ghi bền. DLQ phải có ACK, lỗi không được tính thành công. |
| 5 · Đối soát | So hai chiều khóa, giá trị, NULL và watermark theo mã/dataset. Giữ giờ mở nến UTC trong [start,end), lookback, quy tắc snapshot và dữ liệu hồi cứu riêng. |
| 6 · Phục hồi | Mất broker, Raw lỗi, giao trùng, dừng trước/sau Bronze và sau commit DB. Chạy lại cùng archive. Không thay offset cho watermark, không ghi hai writer. |
| 7 · Chi phí | Đo RAM đỉnh và CPU theo worker, broker và DB thử. Giữ batch mặc định đến khi có quyết định chuyển riêng. |

Không thay lịch, dbt, Serving hay quyền. Để quay lại batch, dừng thử nghiệm, giải quyết bản ghi chờ trong kho thử rồi dùng CLI mặc định trên đường chính. Không sao chép state thử sang kho thật.

### Kết quả P5 trên Docker ngày 28/12/2026

Đã so sáu cặp replay trên các đích trống và kiểm tra mất ACK, ngắt trước và sau ghi Bronze, ngắt trước commit offset, replay trùng, sai checksum và thiếu file. Sau phục hồi, dữ liệu và watermark khớp. Broker, DB thử nghiệm và đường xử lý lỗi được tách khỏi kho thật. [Số đo và giới hạn](../docs/batch-runtime-20261228.md) cho thấy chi phí tăng ở cả hai cửa sổ. Giữ đường trực tiếp cho DAG thật. Chưa đo HA, nhiều consumer hoặc mất cả máy.

## P7 · AWS trước, chuyển cloud có diễn tập

1. Kiểm credit thực, quyền dịch vụ, region truy cập API và trần chi. Đo máy 4 GB với batch trước. Thử lại với relay và broker trước khi bật D, cân nhắc 8 GB khi thiếu RAM. Không suy ra tải batch từ benchmark streaming.
2. Thử một VM AWS, Compose, IAM tối thiểu, S3 cho Raw và backup, cảnh báo chi phí và giám sát. Tách cấu hình môi trường, không gắn địa chỉ bucket cố định vào message. Lưu bản sao ngoài tài khoản và thử restore trước khi chuyển người dùng.
3. Dự kiến 5–6 tháng nếu credit đủ và còn hạn, chuyển sớm nếu ngân sách giảm nhanh. Chuẩn bị OCI từ tháng 4 khi còn đủ thời gian và credit cho hai môi trường. Dừng cấp việc, chờ xử lý xong, chốt manifest, outbox và watermark. Sao lưu PostgreSQL, đối soát object và chạy replay cô lập trên đích. Không sao chép offset giữa hai cluster độc lập.
4. Chỉ đổi traffic sau khi khóa, checksum, freshness và phiên bản Serving khớp. Một nơi được ghi ở mọi thời điểm. Khi rollback, đối soát phần phát sinh ở đích trước khi mở lại writer cũ. Harness dùng Serving đã kiểm chứng ở giai đoạn sau.
