# Crypto & DeFi · từ một nến đóng đến quyết định công bố báo cáo

**Giá tăng mà phí của giao thức lại giảm. Có nên đưa tài sản này vào danh sách cần nghiên cứu?** Trước khi tính điểm, hãy kiểm tra hai con số có cùng phạm vi, cùng kỳ và đã được biết tại thời điểm lập báo cáo chưa. Nếu nguồn chỉ trả phí của một phần giao thức, việc cần làm đầu tiên là xác minh độ phủ.

Thư mục local mang tên `Stock_Prediction`. [Dự án](../../README.md) đang xây dựng kho dữ liệu crypto và DeFi cho 50 tài sản thuộc 5 nhóm. Case này theo [phiên bản 3c2691c](https://github.com/PhucTruong11/crypto-quantamental-pipeline/tree/3c2691cef325082e836fb0e190a2894925fb0ee4). Liên kết tương đối mở file ở nhánh đang đọc.

```mermaid
flowchart TD
  A["01 · Tài sản, sàn, giao thức"] --> B["02 · Báo cáo nào có thể công bố?"]
  B --> C["03 · Khóa, cửa sổ và mẫu số"]
  C --> D["04 · Chọn công cụ theo tải"]
  D --> E["05 · API → Raw → Parquet → dbt Bronze"]
  E --> F["06 · Xử lý nến và snapshot"]
  F --> G{"07 · Đủ bằng chứng?"}
  G -->|Thiếu| H["Khoanh vùng và khôi phục"]
  G -.->|Đề xuất| I["Silver → Gold → báo cáo có độ phủ"]
  H --> F
  I --> J["08 · Đo chi phí và độ trễ trước khi mở rộng"]
```

| Chương | Quyết định cần đưa ra |
| --- | --- |
| [01 · Domain](01_Domain/README.md) | Token nào đại diện cho chain hoặc protocol nào? |
| [02 · Business question và insight](02_Business_Questions_And_Insights/README.md) | Tách biến động thật khỏi thay đổi phạm vi đo như thế nào? |
| [03 · Grain và metric](03_Grain_And_Metrics/README.md) | Ghép hai sàn và tính tỷ trọng mua chủ động ra sao? Có SQL mẫu. |
| [04 · Tech stack](04_Tech_Stack/README.md) | Phần nào cần PostgreSQL, phần nào đọc file là đủ? |
| [05 · System architecture](05_System_Architecture/README.md) | Tại sao có thể thấy file mới khi watermark còn cũ? |
| [06 · Ingestion và modeling](06_Ingestion_And_Modeling/README.md) | Lần theo BTC từ API đến view và thiết kế bảng phân tích. |
| [07 · Chất lượng và phục hồi](07_Quality_And_Recovery/README.md) | Đọc báo cáo 50 mã, phân loại lỗi và kiểm tra replay. |
| [08 · Khi nào thay đổi](08_When_To_Change/README.md) | Khi nào nên cần đến orchestration, bảng giao dịch, streaming hay ML? |

## Đọc đúng mức độ hoàn thiện

- **Có mã tại mốc trên** gồm [ingestion](../../src/ingestion/batch_runner.py), [ghi lake](../../src/common/lake_writer.py), [state](../../sql/state/) và [4 view Bronze](../../dbt/models/bronze/). Xem [runbook](../ingestion-runbook.md) để đối chiếu cách vận hành.
- **Đã đo trong quá khứ** gồm [nghiệm thu ngày 05/12/2026](../reports/phase-1a-acceptance-2026-12-05.md) và thử nghiệm hiệu năng riêng trong runbook. Đây là kết quả của những cửa sổ cụ thể. Không suy ra độ mới của dữ liệu hôm nay.
- **Thiết kế tiếp theo** gồm [4 file Silver](../../dbt/models/silver/) và [9 file Gold](../../dbt/models/gold/) còn trống ở mốc này. Kiểm tra [kế hoạch test](../dbt-silver-gold-test-freshness-plan.md) trước khi xây tiếp. Các ví dụ về báo cáo, xếp hạng và ML dưới đây là đề xuất, chưa có kết quả dự báo.

Nếu chỉ đang xử lý sự cố, mở chương 07 trước. Nếu đang cân nhắc thay stack, đọc số đo ở chương 04 rồi đối chiếu tiêu chí ở chương 08.
