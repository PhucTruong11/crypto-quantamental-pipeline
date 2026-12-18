# 07 · Kiểm tra độ đủ, đối soát và khôi phục

## Đọc kết quả nghiệm thu theo đúng cửa sổ

[Báo cáo ngày 05/12/2026](../../reports/phase-1a-acceptance-2026-12-05.md) lấy giờ từ 28/11/2026 02:00 đến trước 05/12/2026 02:00 UTC. Nến ngày từ 05/12/2025 đến trước 05/12/2026 theo UTC. Snapshot nhận ngày 05/12/2026.

| Dataset | Phép tính độc lập | Dòng |
| --- | --- | ---: |
| Binance 1h | 50 × 168 | 8.400 |
| Binance 1d | 50 × 365 | 18.250 |
| OKX 1d | 46 × 365 + 158 ngày TAO | 16.948 |
| DefiLlama | 50 × 1 snapshot | 50 |
| Tổng | 43.598 nến và 50 snapshot | 43.648 |

OKX chưa cấu hình CAKE, RUNE, FET. Với TAO có 207 ngày trước listing. Việc coi `50 × 365` là số dòng bắt buộc cho OKX sẽ tạo 1.302 cảnh báo thiếu sai. Ngày niêm yết đầu tiên có thể chỉ có một phần thời gian giao dịch.

```mermaid
flowchart TD
  A["200 task dự kiến"] --> B["3 chưa cấu hình"]
  A --> C["197 OK và 197 watermark"]
  C --> D["Audit file, khóa và ngày partition"]
  D --> E["300 ngày đủ 24 giờ · 0 lệch"]
  D --> F["16.948 cặp liên sàn · 11 vượt ngưỡng"]
  D --> G["350 ô metric · 243 đầy đủ"]
  F --> H["Nguồn còn cần review"]
  G --> H
```

## Đọc riêng ba loại trạng thái

1. **Tiến độ nạp** — [Runner](../../../src/ingestion/batch_runner.py) tính `100 × (ok + empty) / (expected − not_configured)`. Trong lần này 197/197 đạt. Ngưỡng cấu hình 90%. Lỗi, task ngoài nhóm hợp lệ hoặc thiếu ngưỡng vẫn có thể khiến run `partial`. Chỉ task `ok` có mốc hợp lệ mới tiến watermark. Khi không có task cấu hình, nhánh mặc định trả 100%, cần hiển thị cả số task.
2. **Tính nhất quán dữ liệu** — [Rollup](../../../src/providers/market.py) chỉ kiểm ngày có đủ 24 giờ và nến ngày tương ứng. Lấy open đầu, high lớn nhất, low nhỏ nhất, close cuối, cộng riêng volume gốc và quote. Lệch tuyệt đối trên `1e-8` mới tính mismatch. Cửa sổ bắt đầu 02:00 nên chỉ có 6 ngày trọn vẹn × 50 mã. Ngày thiếu giờ không được tính là đạt.
3. **Khả năng dùng cho phân tích** — 11/16.948 cặp vượt 1% cần xem xét. Rerun chỉ so 282 cặp và có 1 cặp vượt ngưỡng. Muốn kết luận 10 cặp đã hết lệch phải kiểm lại đúng khóa cũ. Giữ giá Binance, kiểm tra hai nguồn trước khi kết luận. Xét riêng [độ phủ từng metric](../02_Business_Questions_And_Insights/README.md).

## Điều tra theo dấu hiệu

| Dấu hiệu | Kiểm tra đầu tiên | Điều kiện đóng sự cố |
| --- | --- | --- |
| File mới nhưng state cũ | Xác minh lake, run, phân vùng và task. Có thể job dừng giữa replace và commit. | Retry cùng cửa sổ có đúng tập khóa, không trùng, audit đạt rồi mới xác nhận mốc. |
| Có giá mới nhất nhưng thiếu giờ giữa chuỗi | Dựng lưới giờ kỳ vọng sau listing. Kiểm cursor, quarantine và Raw. | Đối chiếu lại đúng khoảng, gồm hai biên. MAX timestamp một mình không chứng minh chuỗi đầy đủ. |
| Nến cũ hoặc thiếu snapshot | Đối chiếu [freshness](../../../src/ingestion/audit.py) với kỳ đã đóng và ngày UTC, xem cấu hình lag 3 giờ. | Nguồn đã đủ đúng kỳ và task phản ánh đúng trạng thái. Lần chạy lại hôm nay không làm nến cũ thành mới. |
| Hash file đổi khi chạy lại | So khóa, số và hash nghiệp vụ loại metadata. Phân biệt correction với refresh receipt. | Có thể giải thích từng sai khác và truy ngược được phản hồi. |
| Một metric partial | Mở thành phần thiếu và mapping trong snapshot. | Giữ NULL ở tổng, chỉ phục hồi metric sau khi đủ bằng chứng. |

**Thử lỗi đã ghi nhận** — Với BTC 4 giờ, sự cố sau ghi Bronze để lại 4 dòng bền vững và watermark NULL. Retry vẫn có 4 dòng, 0 trùng, sau đó mới xác nhận watermark. Với replay vào lake rỗng, 203 body qua checksum, gồm 3 phản hồi HTTP 429 trong lịch sử. Replay gọi 0 HTTP, khớp cả 4 hash nghiệp vụ và 197 watermark.

Ba test SQL bổ sung kiểm tra [khóa nến](../../../dbt/tests/assert_brz_candle_keys.sql), [khóa snapshot](../../../dbt/tests/assert_brz_snapshot_keys.sql) và [ngày phân vùng](../../../dbt/tests/assert_brz_partition_dates.sql). Khi đưa báo cáo vào sử dụng, nên kiểm thêm độ phủ riêng của báo cáo trước khi đổi phiên đọc.

[Toàn bộ case study](../README.md) · [Tiếp theo → Khi nào thay đổi](../08_When_To_Change/README.md)
