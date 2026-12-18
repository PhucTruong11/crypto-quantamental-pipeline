# 08 · Khi nào cần thay đổi kiến trúc?

Bước có giá trị gần nhất là hoàn thiện một đường đọc từ nến Binance và đối chiếu OKX đến báo cáo ngày có độ phủ. Với câu hỏi phân kỳ giá và phí, cần thêm lịch sử snapshot đúng thời điểm. Thêm tài nguyên tính toán không thể tạo lại một giá trị nguồn chưa từng được thu.

```mermaid
flowchart TD
  A["Báo cáo không đáp ứng yêu cầu"] --> B{"Vướng ở đâu?"}
  B -->|Thiếu bằng chứng| C["Sửa mapping, hợp đồng và lịch sử"]
  B -->|Nạp chậm| D["Tách thời gian mạng, ghi, audit"]
  B -->|Đọc chậm| E["Đo truy vấn và số phiên"]
  B -->|Đọc lẫn phiên| F["Công bố bản bất biến"]
  D --> G{"Tải vẫn vượt ngân sách?"}
  E --> G
  F --> G
  G -->|Có| H["Thử phương án thay thế trên cùng Raw"]
  G -->|Không| I["Giữ stack, theo dõi lại"]
```

## Bảng ra quyết định đề xuất

| Tín hiệu đã đo hoặc yêu cầu mới | Thử nhỏ trước | Chỉ mở rộng khi nào? |
| --- | --- | --- |
| Người đọc cần báo cáo đúng giờ, nhiều bước phụ thuộc | Ghi thời điểm nguồn sẵn sàng, thời điểm hoàn tất từng dataset và thời điểm báo cáo đọc được. | Cân nhắc DAG Airflow khi cần quản lý lịch, retry, backfill và phụ thuộc nhiều job. Giữ khóa writer, kiểm tra lại khả năng chạy lặp và chi phí dịch vụ. |
| HTTP 429 tăng khi mở rộng danh mục | Đo số request thành công trên từng endpoint, giảm đồng thời, dùng bulk và lưu lại Raw. | Đánh giá nguồn dữ liệu khác nếu hạn mức vẫn thấp hơn nhu cầu. Đối chiếu đơn vị, thời gian, quyền dùng và lịch sử trước khi chuyển. |
| Ghi lại file quá nhiều hoặc nhiều writer đụng cùng ngày | Gộp một lần cho mỗi ngày, đo thời gian chờ khóa, byte ghi lại và sự cố đọc lẫn phiên. | Thử Iceberg với catalog như Lakekeeper nếu cần nhiều writer hoặc lịch sử snapshot bảng. Vẫn cần quy tắc công bố nhất quán giữa nhiều bảng. |
| Phân tích ngày chậm | Đo scan theo ngày và cột, tạo bảng tổng hợp cho truy vấn lặp. | Thử ClickHouse cho tải đọc đồng thời. Thử Spark nếu phép biến đổi lớn vượt RAM hoặc thời hạn của một máy sau tối ưu. So cả chi phí vận hành. |
| Cần phát hiện bất thường trong vài giây | Xác minh nguồn có giao dịch theo sự kiện. Định nghĩa ID, thời gian sự kiện, độ trễ chấp nhận và cách sửa cảnh báo. | Thử Kafka hoặc Redpanda khi cần replay cho nhiều consumer. Đánh giá Flink khi cửa sổ có trạng thái và dữ liệu đến muộn vượt khả năng consumer hiện tại. |
| Muốn đưa feature vào ML | Lưu thời điểm thông tin khả dụng, phiên bản mapping, tập mã theo ngày và lịch sử correction. | Thử feature store khi nhiều mô hình cần chung định nghĩa offline và online. Chỉ đưa vào sử dụng sau khi kiểm tra cùng entity và mốc thời gian cho ra cùng feature. |

Các nhánh trên là tiêu chí thiết kế. Đối chiếu [kế hoạch Airflow](../../airflow_orchestration_design.md), [thiết kế streaming](../../kafka_streaming_design.md) và [hướng dẫn Silver](../../silver-implementation-guide.md) khi chọn phạm vi.

## Một phép thử trước khi thay stack

Giả sử người đọc cần phiên báo cáo trước **00:30 UTC**. Nếu job ngày bắt đầu 00:15 thì còn 15 phút cho cả thu thập, kiểm tra, tạo bảng và công bố. Đây là mục tiêu minh họa do người sử dụng cần chốt.

1. Đo theo nhiều ngày trên cùng danh mục, tách lần nạp đầu, incremental và backfill. Ghi p50, p95, tỷ lệ đúng hạn, RAM đỉnh và số phút cần can thiệp thủ công. Đánh dấu riêng ngày nguồn sẵn sàng muộn.
2. Phát cùng Raw qua hai thiết kế trong môi trường riêng để đo phần xử lý. Đo độ trễ thật của nguồn riêng vì replay không có mạng.
3. So tập khóa hai chiều, OHLCV, trạng thái metric, số ngày đủ điều kiện, cờ lệch sàn và watermark. Thử dừng sau thay file và trước ghi state. Giữ phiên cũ nếu lệch nghiệp vụ không giải thích được.
4. Với ML dự kiến, giả sử feature chốt 00:30 nhưng snapshot tới 00:40. Chỉ dùng phiên đã biết trước 00:30 và còn trong giới hạn tuổi dữ liệu, hoặc báo thiếu. Khi đánh giá theo thời gian, loại các mẫu train có cửa sổ nhãn chồng sang kỳ kiểm thử.

**Thứ tự thực hiện đề xuất** — Hoàn thành Silver 1d và kiểm tra grain, thêm bảng đối soát và báo cáo độ phủ, thu đủ hai kỳ phí, sau đó mới đánh giá tự động hóa và mô hình. Mỗi bước trả lời thêm một câu hỏi cụ thể cho người đọc.

[Toàn bộ case study](../README.md)
