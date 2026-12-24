# Dung lượng dữ liệu 50 mã · 24/12/2026

**139,27 MB đang lưu**, gồm **120,12 MB** cho lake và catalog Gold đang dùng, cộng **19,15 MB** cho catalog Silver riêng. Gold đã chứa cả model Silver. Khi tính dung lượng trên đĩa cần tính cả hai file, khi đếm bản ghi nghiệp vụ chỉ lấy một tầng.

## Số đo tại máy

Đếm byte theo kích thước file, kể cả thư mục ẩn, với 1 MB = 1.000.000 byte và 1 GB = 1.000 MB. Không đo số block cấp phát. Lake sử dụng là `.local/phase1a/2026-12-05/lake`. Hai catalog nằm trong `.local/duckdb/`.

| Thành phần | Byte | MB |
|---|---:|---:|
| Raw nén, 849 payload | 46.036.146 | 46,04 |
| `.runs` gồm bản phản hồi nén, manifest, context và báo cáo nguồn | 27.134.804 | 27,13 |
| Bronze Parquet, 798 file | 17.826.260 | 17,83 |
| Báo cáo, nghiệm thu, danh mục và trạng thái file khác | 2.373.339 | 2,37 |
| **Cộng lake** | **93.370.549** | **93,37** |
| `crypto_quant_gold.duckdb` | 26.750.976 | 26,75 |
| `crypto_quant_silver.duckdb` | 19.148.800 | 19,15 |
| **Cộng lake và hai catalog** | **139.270.325** | **139,27** |

Không cộng thư mục thử nghiệm, bản sao đối soát, môi trường Python, cache, volume Docker, PostgreSQL, log Airflow hay backup. Riêng `.local/defi-check-20261224` đã chiếm 274,87 MB ngoài tổng trên. Không xóa bản nào.

| Bronze | Dòng | Phạm vi UTC | MB |
|---|---:|---|---:|
| Binance 1h | 31.300 | 28/11/2026 02h – 24/12/2026 03h | 4,26 |
| Binance 1d | 19.200 | 05/12/2025 – 23/12/2026 | 7,30 |
| OKX 1d | 17.841 | Trong cùng cửa sổ ngày, tùy niêm yết | 6,18 |
| DefiLlama | 150 | 05, 12 và 24/12/2026 | 0,08 |
| **Tổng** | **68.491** | | **17,83** |

## Dự báo nếu chạy đủ lịch từ ngày đo

Trục ngang cách đều 30 ngày. Đường trên giữ cách lưu hiện tại. Đường dưới chỉ là kịch bản thử nghiệm nếu lưu được một bộ danh mục sàn mỗi ngày. Số liệu tại ngày 0 là số đo duy nhất trên biểu đồ.

```mermaid
xychart-beta
    title "Dung lượng lake và hai catalog DuckDB (GB)"
    x-axis "Ngày sau 24/12/2026" [0, 30, 60, 90, 120, 150, 180, 210, 240, 270, 300, 330, 360]
    y-axis "GB" 0 --> 24
    line [0.139, 1.976, 3.814, 5.651, 7.488, 9.325, 11.162, 13.000, 14.837, 16.674, 18.511, 20.348, 22.186]
    line [0.139, 0.752, 1.366, 1.979, 2.592, 3.205, 3.818, 4.432, 5.045, 5.658, 6.271, 6.884, 7.498]
```

| Mốc | Ngày | Giữ cách lưu hiện tại | Giả định một bộ danh mục/ngày |
|---|---|---:|---:|
| Đo thực tế | 24/12/2026 | 139,27 MB | 139,27 MB |
| 7 ngày | 31/12/2026 | 567,95 MB | 282,35 MB |
| 30 ngày | 23/01/2027 | 1.976,47 MB | 752,47 MB |
| 90 ngày | 24/03/2027 | 5,65 GB | 1,98 GB |
| 180 ngày | 22/06/2027 | 11,16 GB | 3,82 GB |
| 365 ngày | 24/12/2027 | **22,49 GB** | **7,60 GB** |

### Cách tính và giới hạn

- Giữ toàn bộ lịch sử, 50 mã, 24 lượt giờ và 1 lượt ngày kèm đúng 1 snapshot DeFi. Không tính retry, backfill lớn, bản xuất Serving hoặc streaming. Nếu máy tắt và không có lượt chạy, dung lượng không tự tăng theo mô hình này.
- Mỗi lượt giờ ước **1,92 MB** gồm 1,70 MB danh mục hai sàn, 0,057 MB cửa sổ nến ngắn và khoảng 0,165 MB metadata cùng báo cáo. Ghép mẫu nến lượt `20261205T030007` với chi phí cố định lượt `20261212T104401` để loại phần nến kéo bù. Daily ước **14,4 MB** dựa trên lượt `20261212T104427` gồm cả báo cáo. Riêng payload DeFi của lượt đó chiếm 12,03 MB khi cộng hai nơi lưu.
- Dự kiến thêm 1.347 dòng Bronze/ngày (1.200 giờ + 50 Binance ngày + 47 OKX ngày + 50 DeFi). Ước **0,23 MB/ngày** theo tỷ lệ byte/dòng từng nhóm Bronze, **0,53 MB/ngày** cho Gold theo tỷ lệ dung lượng catalog trên tổng dòng Bronze. Giữ nguyên file Silver riêng. DuckDB cấp phát theo khối, tăng trưởng thực có thể khác.
- Tổng dự phóng theo MB = `139,270325 + số ngày × (24 × 1,92 + 14,4 + 0,23 + 0,53)`. Tốc độ **61,24 MB/ngày** là ước lượng theo lịch trong [kế hoạch Airflow](plan.md), chưa có chuỗi đo liên tục cả tháng.
- [Provider](../../src/providers/market.py) lấy cả hai danh mục. [Lake writer](../../src/common/lake_writer.py) lưu Raw bên cạnh phản hồi trong `.runs`. Nếu tránh được trọn 24 bản danh mục giờ, mỗi ngày tiết kiệm tối đa 40,8 MB theo giả định này, còn **20,44 MB/ngày**. Đây là mức tham khảo lạc quan. Phải kiểm tra thay đổi niêm yết trong ngày, liên kết phiên bản với mỗi run và replay trước khi dùng lại dữ liệu. Không bỏ việc kiểm tra trạng thái giao dịch.
- Tạm dự trù **30 GB** cho riêng phạm vi đã đo trong một năm. Tách ngân sách cho bản sao, PostgreSQL, log, Docker và thời gian hai bản build cùng tồn tại. Đo lại cùng ba đường dẫn sau mỗi ngày trong 7 ngày chạy đủ lịch, ghi số lượt thành công, retry, backfill và số file. Dùng chênh lệch ngày bình thường để hiệu chỉnh. Không suy tốc độ tăng từ 384 ngày nến được kéo bù trong vài lượt.
