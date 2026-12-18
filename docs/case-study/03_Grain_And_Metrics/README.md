# 03 · Chọn grain trước khi ghép giá với dữ liệu giao thức

Tại 00:00 UTC có thể có đồng thời một dòng Binance 1h, một dòng Binance 1d và một dòng OKX 1d cho BTC. Nếu nối cả ba với một snapshot ngày, tổng phí có thể tăng gấp ba. Xác định một dòng đại diện cho điều gì trước khi chọn khóa.

```mermaid
flowchart LR
  A["Binance 1h"] --> B["24 giờ đủ → OHLCV ngày"]
  B -->|So cùng sàn| C["Binance 1d"]
  D["OKX 1Dutc"] -->|So cặp ngày| C
  C --> E["Một giá chính mỗi mã và ngày"]
  F["Snapshot DefiLlama"] --> G["Lọc trạng thái và thời điểm nhận"]
  E --> H["Đề xuất · bảng phân tích ngày"]
  G --> H
```

| Dữ liệu | Khóa hoặc phạm vi | Kiểm tra bắt buộc |
| --- | --- | --- |
| Nến | `symbol, venue, interval, bar_ts` với `bar_ts` là giờ mở UTC | Đóng nến rồi mới dùng. Giữ đơn vị tài sản gốc ở `volume` và USDT ở `quote_asset_volume`. |
| Snapshot | `symbol, snapshot_dt` | Một dòng rộng chứa 7 metric. Giữ `metrics_json` và `tvl_source_kind`. Khi chuyển thành dòng dọc cần thêm tên metric gồm kỳ. |
| Trạng thái nạp | `symbol, dataset` trong phạm vi lake và cấu hình state | Kiểm tra từng mã. Mốc mới nhất của BTC không đại diện cho ETH. |
| Kết quả báo cáo đề xuất | `symbol, report_date, as_of, version` | Chỉ một giá chính và tối đa một snapshot hợp lệ cho một lần công bố. Ghi riêng thời điểm hiệu lực và thời điểm nhận. |

### Tỷ trọng mua chủ động cần trọng số nào?

Tính trên Binance theo khối lượng định giá USDT. Hai giờ minh họa có 9/10 và 90/900. Trung bình hai tỷ lệ là 50%, còn tỷ trọng trên toàn bộ giao dịch là **99/910 ≈ 10,88%**. Giờ có khối lượng lớn quyết định hầu hết kết quả. Nếu mẫu số là 0, giữ NULL. Nếu thiếu đầu vào, công bố độ phủ cùng quy tắc xử lý.

```sql
WITH hourly(symbol, buy_quote, total_quote) AS (
  VALUES ('A', 9, 10), ('A', 90, 900), ('B', 0, 0),
         ('C', NULL, 100), ('C', 5, 10)
)
SELECT symbol, count(*) AS bars, count(buy_quote) AS observed,
       CASE WHEN count(buy_quote) = count(*) AND count(total_quote) = count(*)
            THEN round(100.0 * sum(buy_quote) / nullif(sum(total_quote), 0), 2)
       END AS buy_pct
FROM hourly GROUP BY symbol ORDER BY symbol
```

DuckDB trả A = 10,88%, B và C = NULL vì hai lý do khác nhau. Truy vấn giả định đã kiểm tra đủ mốc giờ trước đó. Một giờ mất cả dòng sẽ không được `count(*)` nhìn thấy. Trên OKX, giữ trống các trường taker không được nguồn cung cấp.

### So khớp giá và đo độ phủ là hai phép kiểm tra

[Hàm reconcile](../../../src/providers/market.py) so phần giao hai tập thời gian của từng mã. SQL minh họa dưới đây bổ sung các dòng một phía để người đọc thấy rõ mẫu số. Giả định hai đầu vào đều là giá đóng spot USDT dương, duy nhất theo mã và ngày UTC.

```sql
WITH bn(symbol, d, px) AS (
  VALUES ('A', DATE '2026-12-01', 100), ('B', DATE '2026-12-01', 100),
         ('C', DATE '2026-12-01', 100)
), okx(symbol, d, px) AS (
  VALUES ('A', DATE '2026-12-01', 101), ('B', DATE '2026-12-01', 98),
         ('D', DATE '2026-12-01', 102)
)
SELECT symbol, d, 100.0 * abs(bn.px - okx.px) / nullif(bn.px, 0) AS diff_pct,
       CASE WHEN bn.px IS NULL THEN 'missing_primary'
            WHEN okx.px IS NULL THEN 'missing_check'
            WHEN 100 * abs(bn.px - okx.px) > bn.px THEN 'review'
            ELSE 'within_threshold' END AS decision
FROM bn FULL OUTER JOIN okx USING (symbol, d)
ORDER BY symbol
```

A đúng 1% nên nằm trong ngưỡng. B lệch 2% cần xem xét. C và D thiếu một phía. Tỷ lệ vượt ngưỡng là **1/2 cặp đã khớp**. Muốn bắt cả ngày vắng hai sàn, tạo lịch kỳ vọng theo listing và mapping rồi nối trái vào hai nguồn.

Đối chiếu [schema](../../../src/ingestion/schemas.py), [view giá giờ](../../../dbt/models/bronze/brz_ohlcv_1h.sql), [view snapshot](../../../dbt/models/bronze/brz_defillama_daily.sql) và [ngưỡng cấu hình](../../../config/pipeline.yaml).

[Toàn bộ case study](../README.md) · [Tiếp theo → Lựa chọn công nghệ](../04_Tech_Stack/README.md)
