# Hourly và Daily trên Docker · 29/12/2026

Chạy thủ công bằng Airflow CLI, Hourly rồi Daily, mỗi task tối đa 1 CPU và 1.024 MiB. Giữ khóa DuckDB, từng node Cosmos và bước publish. Scheduler tắt, 7 DAG paused. Hai lượt dùng cùng mốc 03:00 UTC và cùng ngày chốt Daily 00:00 UTC.

| Chỉ số | Hourly P0 | Hourly P1 | Daily P0 | Daily P1 |
|---|---:|---:|---:|---:|
| Từ task đầu đến hết publish (s) | 109,6 | 107,1 | 265,6 | 222,0 |
| Riêng task dbt test (s) | 13,8 | 11,5 | 68,6 | 46,5 |
| Đỉnh một task (MiB) | 165,9 | 154,1 | 284,1 | 222,0 |
| Đỉnh tổng 7 container trong cùng mẫu (MiB) | 1.505,3 | 1.623,1 | 1.633,5 | 1.695,6 |
| CPU task cộng dồn quan sát được (s) | 64,5 | 65,7 | 145,8 | 129,1 |
| CPU Windows trung bình / đỉnh (%) | 33,3 / 58,7 | 33,9 / 56,7 | 33,8 / 78,2 | 34,4 / 73,4 |
| RAM Windows khả dụng thấp nhất (MiB) | 631 | 675 | 358 | 341 |
| Mẫu Windows / mẫu đủ 7 container | 130 / 66 | 126 / 84 | 279 / 233 | 240 / 190 |

**Giới hạn phép đo.** Mỗi cấu hình chạy một lần. P0 (`602ad7d5e857`) thêm 750 nến giờ, 50 nến ngày Binance, 47 nến OKX và 50 dòng snapshot. P1 (`430a1244ccb3`) đọc lại cùng mốc và dùng lại snapshot. Tải máy, cache và lượng việc khác nhau. Chưa có p95 thời gian DAG. Hourly vẫn vượt [mục tiêu 30 giây](requirements.md). Nên giữ chạy tuần tự.

Lấy mẫu khoảng mỗi giây, tính cả lúc CLI khởi động và thoát. CPU Windows gồm các ứng dụng khác. RAM Docker trừ `inactive_file`. Một số lần đọc thống kê bị ngắt, có thể bỏ sót đỉnh ngắn và phần CPU cuối task. Ở đỉnh Daily, warehouse tăng từ 142 lên 202 MiB và DAG processor từ 298 lên 379 MiB. Không thấy OOM trong sự kiện Docker còn lưu.

## Đối chứng cùng đầu vào

Hai image đọc cùng Bronze chỉ đọc, mạng tắt, mỗi lượt dùng DuckDB tạm. [Audit](../src/ingestion/audit.py) vẫn đọc đủ file, bỏ metadata trước khi chuyển sang đối tượng Python. Thời gian từ 14,32 xuống 12,03 giây, CPU từ 10,43 xuống 8,33 giây. Hash báo cáo trùng nhau.

[Kiểm tra cột bắt buộc](../dbt/tests/generic/test_required_columns.sql) gom 36 phép kiểm thành 4 lượt quét. Cả 36 trường hợp NULL riêng lẻ đều bị phát hiện. Dựng và kiểm tra Bronze giảm từ 44,65 xuống 19,08 giây, CPU từ 14,17 xuống 8,73 giây.

## Nghiệm thu

- Cả hai lượt đạt 15/15 task Hourly và 29/29 Daily. P1 đạt 99 test Hourly, 34 test Ops và 330 test Daily. Hai cảnh báo cũ gồm 15 cặp giá lệch trên 1% và 18 ngày thiếu snapshot. Cả 4 nguồn đạt freshness. Ops có 186 FRESH, 14 NOT_CONFIGURED, không WARN, STALE hay lệch watermark.
- 14 view Serving khớp số dòng công bố, không trùng khóa. Sau khi loại thời điểm nạp và công bố, 13 view khớp chính xác. Riêng order flow giờ, 83 z-score lệch tối đa 1,33 × 10⁻¹⁵. Tính lại với cửa sổ incremental ban đầu khôi phục đúng checksum. Kiểm độc lập 15.650 cửa sổ đủ 24 giờ đều đạt ngưỡng 10⁻⁹.
- Web cổng 3001 đọc Serving. Radar có đủ 8.400 khóa đến 02:00 UTC ngày 29/12. Giá ngày đến 28/12, snapshot đến 29/12. History chạy riêng, vẫn có 90 ngày đến 27/12. Cửa sổ web theo ngày giá giao với History còn 89 ngày.
