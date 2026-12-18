# 04 · Chọn stack cho 50 mã và một máy ghi

Bài toán hiện tại có hai kiểu tải khác nhau. Phiên nạp đầu đọc lịch sử dài, còn những lượt sau thường sửa một vài ngày gần đây. Chi phí của việc cập nhật một phân vùng, kiểm chứng và phát lại quan trọng hơn số dòng tổng cộng.

```mermaid
flowchart LR
  A["API phân trang, định dạng khác nhau"] --> B["Python và HTTPX"]
  B --> C["Raw · JSONL.gz"]
  B --> D["PyArrow · Decimal và Parquet"]
  D --> E["DuckDB và dbt · SQL kiểm tra"]
  F["PostgreSQL · khóa và watermark"] --> B
  D -->|Audit trước khi ghi nhận| F
```

## Mỗi công nghệ giải quyết ràng buộc nào?

| Quyết định hiện tại | Vì sao hợp với trường hợp này | Giá phải trả và phương án thay thế |
| --- | --- | --- |
| [Python và HTTPX](../../../src/providers/market.py) | Hai sàn có hướng phân trang và quy ước đóng nến khác nhau. Cần ghi cả phản hồi bị giới hạn tốc độ. | Phải tự quản retry và tiến độ cursor. Nếu dùng connector có sẵn, kiểm tra khả năng giữ receipt gốc và phát lại lỗi trước. |
| Raw nén và checksum | Điều tra lỗi parser sau khi API đã thay đổi. Replay dùng lại chính phản hồi ban đầu. | Mất thêm dung lượng. Chọn thời hạn lưu theo cửa sổ cần tái hiện. Chỉ giữ bảng cuối sẽ mất dấu dữ liệu đã sửa. |
| [PyArrow và Parquet](../../../src/common/lake_writer.py) | Ghi có kiểu, giữ độ chính xác số và đọc theo cột, tách theo ngày UTC. Nhiều mã cùng ngày dùng chung file. | Sửa một mã có thể phải ghi lại file của cả ngày. Đo byte ghi lại trên mỗi dòng thay đổi. |
| [DuckDB và dbt](../../../dbt/dbt_project.yml) | SQL đọc file ngay trên máy. View Bronze công bố tên cột cố định cho bước sau và test khóa. | View đọc lại file có thể tốn chi phí khi nhiều truy vấn lặp. Đo thời gian đọc và số phiên đồng thời trước khi vật hóa. |
| [PostgreSQL](../../../src/ingestion/state_store.py) | Cần trạng thái bền vững theo task, khóa phối hợp và lịch sử để phục hồi. | Có thêm dịch vụ phải vận hành. Với bản chạy một lần trên dữ liệu bất biến, manifest đơn giản có thể đủ. |

Kiểm tra [phụ thuộc](../../../requirements.txt) khi tái hiện. Một package có mặt trong danh sách cài đặt chưa chứng minh hệ thống đã dùng nó để phục vụ người đọc.

## Đọc benchmark theo tải

[Runbook ngày 13/12/2026](../../ingestion-runbook.md) so hai phiên bản trên BTC, ETH, SOL, AAVE và UNI trong môi trường riêng, runtime 1 CPU và 1 GiB RAM, PostgreSQL 17 giới hạn 384 MiB. Thời gian đo từ `run()` gồm cả HTTP, xử lý, file, audit và state.

| Luồng | Trước → sau | Cách dùng kết quả |
| --- | --- | --- |
| Nạp ban đầu | 30,529 → 33,697 giây | Chậm hơn 10,4%. Kiểm tra chi phí khởi tạo nếu thường xây lại lake. |
| Nạp thêm 3 giờ | 9,942 → 7,980 giây | Nhanh hơn 19,7%. Đây là luồng nên đo lặp nếu chạy mỗi giờ. |
| Backfill, trung vị 3 ngày thử riêng | 9,824 → 7,659 giây | Giảm 22%. Giữ kiểm tra watermark sau khi ghi dữ liệu cũ. |
| Replay lần cuối | 5,965 → 4,090 giây | Giảm 31,4%. Quan trọng hơn, state bản sửa ghi nhận đúng 0 dòng ghi mới. |

Hai bản cùng đạt 4.870 dòng cuối, 37.095 giá trị số khớp nguồn và 20 watermark sau kiểm tra. Mỗi cửa sổ chỉ đo một lượt mỗi bản, mạng có ảnh hưởng. Chưa có p95 của 50 mã hoặc thời gian toàn DAG. Khi quyết định tăng tài nguyên, đo tách thời gian HTTP, chờ khóa, ghi lại file, audit và SQL trên cùng tập Raw.

[Toàn bộ case study](../README.md) · [Tiếp theo → Kiến trúc](../05_System_Architecture/README.md)
