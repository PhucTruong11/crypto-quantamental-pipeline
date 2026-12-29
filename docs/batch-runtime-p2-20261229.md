# P2 · Gom model dbt sau Bronze trên Docker ngày 29/12/2026

[So sánh P0 → P1 lúc 03:00 UTC](batch-runtime-20261229.md) · [Đồ thị Airflow](airflow_orchestration_design.md) · [Roadmap](../tasks/roadmap.md)

## Phạm vi và cách đo

Chạy thủ công theo [runbook](docker-local.md#chạy-hai-batch-khi-scheduler-tắt) trên lake thật. P1 rồi P2, mỗi bản Hourly trước, Daily sau. Hourly lấy cutoff 04:00 UTC, Daily lấy cutoff 00:00 và as_of 04:00 UTC ngày 29/12. Không chạy History. Một lượt Hourly đầu đã đưa dữ liệu tới mốc này nhưng thiếu mẫu đo nên loại khỏi so sánh. Cả hai cặp đo đều chạy lại mốc đã đóng.

- Runtime P1 `430a1244ccb3`, build lại cho P2 `268878770198`. DAG gắn qua bind mount. Không đổi SQL, manifest, giới hạn một CPU và 1.024 MiB/task, pool, khóa DuckDB hay cách công bố.
- Giữ seed, snapshot và 1 hoặc 4 view Bronze trong Cosmos tùy DAG. Một lệnh run cho 6 hoặc 17 model tiếp theo, một luồng. Retry chạy lại cả nhóm, xem từng model trong log. Test giữ selector đầy đủ. Hourly vẫn làm mới hai model Ops riêng.
- Đo từ log bắt đầu task đầu tới hết publish. Phần dựng model tính đến lúc bắt đầu task test. Tổng CLI gồm thời gian khởi động và thoát. Lấy mẫu Docker/Windows khoảng mỗi giây. RAM Docker trừ inactive_file. Đỉnh tổng lấy trên cùng mẫu có đủ 5 dịch vụ nền, CLI và task. CPU task cộng số giây CPU cuối quan sát được của từng container. Không cộng CPU CLI vào CPU task.

## Kết quả

| Chỉ số | Hourly P1 | Hourly P2 | Daily P1 | Daily P2 |
| --- | ---: | ---: | ---: | ---: |
| Task Airflow | 15 | 10 | 29 | 13 |
| Task đầu → hết publish (s) | 125,6 | 66,4 | 199,9 | 138,6 |
| Cả lệnh CLI (s) | 144,4 | 82,3 | 217,4 | 156,3 |
| Seed, snapshot và model (s) | 55,7 | 18,1 | 107,7 | 38,2 |
| Task dbt test (s) | 24,1 | 9,1 | 36,7 | 45,1 |
| CPU task quan sát (CPU-s) | 70,8 | 35,3 | 110,7 | 67,6 |
| CPU CLI quan sát (CPU-s) | 53,7 | 39,8 | 53,3 | 47,7 |
| Đỉnh task (MiB) | 195,3 | 153,5 | 222,7 | 222,2 |
| Đỉnh tổng 7 container (MiB) | 1.685,8 | 1.708,4 | 1.719,6 | 1.703,6 |
| CPU Windows trung bình / đỉnh (%) | 49,4 / 86,3 | 28,0 / 45,3 | 27,1 / 57,5 | 34,1 / 85,8 |
| RAM Windows khả dụng tối thiểu (MiB) | 656 | 833 | 599 | 675 |
| Mẫu Windows / đủ 7 container | 145 / 102 | 84 / 55 | 216 / 172 | 158 / 125 |

**Diễn giải.** Tổng hai DAG từ 325,5 xuống 205,0 giây (giảm 37%). Bước dựng model giảm 67,5% và 64,5%. Tổng RAM Docker gần như ngang nhau. Daily P2 tốn thêm 8,4 giây ở task test, CPU Windows cao hơn dù CPU tích lũy của task giảm. Một lượt mỗi cấu hình, tải nền và cache khác nhau. Có mẫu lỗi khi lấy Docker stats, có thể bỏ sót đỉnh ngắn và phần CPU cuối container. Không thấy sự kiện OOM trong cửa sổ đo. Chưa đạt mục tiêu Hourly 30 giây. Tiếp tục chạy nối tiếp, đo lặp khi có nến mới trước khi tăng tải.

## Đối soát

- Parser Airflow và dbt ls trong Docker khớp phạm vi. So tên và số lần xuất hiện trong log dbt START hai phiên bản, không thêm hoặc mất bước. Hourly đạt 99 kiểm thử và 34 kết quả build Ops (2 model và 32 kiểm thử). Daily đạt 330/332, còn 15 cặp lệch giá trên 1% và 3 khoảng thiếu snapshot thực thu (18 ngày theo [đối soát trước](../tasks/roadmap.md)). Không bù bằng lịch sử hồi cứu.
- So 14 view dữ liệu Serving bằng reader. Đếm dòng và khóa phân biệt, so checksum của hàng JSON theo thứ tự khóa, bỏ _ingested_at, latest_ingested_at và published_at. Khớp toàn bộ, không trùng khóa. Kiểm riêng trạng thái PUBLISHED và Daily trỏ đúng Hourly mới. History giữ nguyên.
- Giá giờ và order flow đều có 16.800 khóa (symbol, bar_ts), 336 giờ đến 03:00 UTC ngày 29/12. Giá ngày có 19.450 khóa (symbol, bar_date), 389 ngày đến 28/12. Snapshot cuối ngày 29/12, History có 4.500 khóa trong 90 ngày đến 27/12.
- Độ mới nguồn đạt 1/1 Hourly và 4/4 Daily. Ops có 186 FRESH (50 Binance giờ, 50 Binance ngày, 47 OKX, 39 DeFi), 14 NOT_CONFIGURED, không WARN/STALE và không lệch watermark các chuỗi cấu hình. Baseline READY 50/50.
- API cổng 3001 trả HTTP 200, preview=false, 8.400 khóa Radar duy nhất đến 03:00 UTC và Ops trùng thời điểm publish. 46 test DAG và pipeline đạt. Sau đo, scheduler dừng, 7 DAG paused, 0 lỗi import, 0 run/task chờ hoặc chạy, kiểm tra tài nguyên đạt.
