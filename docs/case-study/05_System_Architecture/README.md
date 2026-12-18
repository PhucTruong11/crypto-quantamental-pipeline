# 05 · Ai giữ dữ liệu, ai giữ trạng thái?

**Một file đã xuất hiện trong Bronze có đủ để cập nhật dashboard?** Writer thay file riêng lẻ, audit kiểm tra tập dữ liệu và PostgreSQL ghi nhận tiến độ theo task. Ba mốc đó có thể khác nhau khi xảy ra lỗi.

```mermaid
flowchart TB
  subgraph Source["Nguồn"]
    B["Binance · giờ và ngày"]
    K["OKX · ngày UTC"]
    D["DefiLlama · bốn phản hồi bulk"]
  end
  subgraph Job["Batch Python"]
    J["Chọn job, universe và cutoff"]
    P["Fetch hoặc replay"]
    V["Parse, kiểm tra khóa và thời gian"]
    W["Gộp theo dataset và ngày"]
    A["Audit và đối chiếu"]
  end
  subgraph Lake["Lake local"]
    R["Raw và manifest"]
    Q["Quarantine"]
    L["Bronze Parquet"]
  end
  S[("PostgreSQL · run, task, watermark")]
  B --> P
  K --> P
  D --> P
  S -->|Đọc tiến độ| J --> P
  P -->|Lưu trước khi parse| R
  R -->|Replay| P
  P --> V --> W --> L
  V -->|Dòng vi phạm| Q
  L --> A -->|Ghi trạng thái từng task| S
  L --> T["DuckDB · 4 view dbt Bronze"]
  T -.-> N["Đề xuất · Silver, Gold và phiên công bố"]
```

## Lần theo đường đọc và ghi

1. [Batch runner](../../../src/ingestion/batch_runner.py) chọn khoảng dữ liệu riêng cho mỗi cặp mã và dataset. Nhiều yêu cầu mạng có thể chạy song song. [Cấu hình](../../../config/pipeline.yaml) đặt tối đa 6 worker cho provider.
2. Writer phối hợp khóa file với khóa advisory theo phiên PostgreSQL và kiểm tra định danh lake. Mục tiêu là một writer cho phạm vi được bảo vệ. Hai tiến trình tự ghi Parquet bên ngoài cơ chế này có thể làm mất cập nhật của nhau.
3. [Lake writer](../../../src/common/lake_writer.py) gộp dữ liệu cùng `dataset × ngày UTC`, ghi file tạm, đồng bộ rồi thay `bronze/<dataset>/dt=YYYY-MM-DD/part-0.parquet`. Từng lần thay chỉ bảo vệ một file trên filesystem tương ứng.
4. Sau audit, [state store](../../../src/ingestion/state_store.py) ghi nhận task và tiến độ. Đọc [DDL](../../../sql/state/001_ingestion_state.sql) để hiểu vì sao ngày chốt job, thời điểm nhận và watermark có vai trò khác nhau.
5. [Macro đọc lake](../../../dbt/macros/read_lake_parquet.sql) giới hạn dataset và đọc phân vùng Hive. Bốn view chiếu cột rõ ràng. Reader truy cập trực tiếp có thể thấy file đã thay trước khi toàn bộ run kết thúc.

## Phân biệt lịch dự kiến với lịch đã triển khai

`hourly` lấy Binance 1h. `daily` lấy hai bộ nến ngày và snapshot. `all` kết hợp cả hai. `backfill` có phạm vi một dataset nến được chọn. Cấu hình ghi phút 05 mỗi giờ và 00:15 UTC hằng ngày. [DAG kiểm tra nền tảng](../../../infra/dags/crypto_quant_platform_check.py) đặt `schedule=None`. Chưa có bằng chứng ở phiên bản này về một DAG nạp tự động theo hai lịch trên.

## Nếu phải phục vụ báo cáo nhất quán

**Đề xuất** ghi vào đường dẫn có phiên bản bất biến, lưu manifest liệt kê chính xác các file, mapping, cutoff và kết quả kiểm tra. Sau khi đạt điều kiện của từng báo cáo, đổi một con trỏ phiên công bố trong giao dịch. Reader lấy mã phiên một lần và dùng xuyên suốt truy vấn. Giữ phiên trước để quay lại khi phát hiện sai.

Chỉ lưu `run_id` bên cạnh một đường dẫn luôn bị ghi đè sẽ không tái tạo được bản cũ. Với một nhà phân tích đọc sau khi batch hoàn thành, có thể bắt đầu bằng cách tách thời gian đọc và ghi, ghi rõ giới hạn này trong quy trình.

[Toàn bộ case study](../README.md) · [Tiếp theo → Ingestion và modeling](../06_Ingestion_And_Modeling/README.md)
