# Hiệu năng publish_hourly · v0.0.6 local

Ngày 02/01/2027 · [Roadmap](../../tasks/roadmap.md#hourly-publish) · [Thiết kế WAP](../dbt_medallion_design.md) · [Nghiệm thu Airflow](../operations.md#hourly-publish)

**Kết luận.** Trên PostgreSQL 16.16 cô lập, p95 hàm công bố giảm từ 15,862 xuống 1,477 giây trên 11.650 nến. Với 16.800 nến và 5 phiên bản được giữ lại, CLI mới đạt p95 2,621 giây. Hai phép đo này nằm trong ngân sách 60 giây cho bước công bố. Cần đo task và DAG thực trên cùng phiên bản trước khi chốt mục tiêu vận hành.

## Chỗ chậm

Sau COPY, thống kê PostgreSQL vẫn mô tả những release trước. Khi ước lượng một hàng cho ID mới ở mỗi bảng, truy vấn cũ chọn vòng lặp lồng nhau. Với mỗi nến giá, PostgreSQL tìm theo release trong bảng dòng tiền rồi mới lọc mã và giờ. Cửa sổ càng lớn, số cặp phải xét càng tăng nhanh.

[Truy vấn mới](../../src/load/wap.py) dùng `LEFT JOIN LATERAL` để tìm trực tiếp theo `(release_id, symbol, bar_ts)`. [Khóa chính](../../sql/serving/001_serving_wap.sql) bảo đảm chỉ có tối đa một kết quả. `LIMIT 1` giữ phép tra phụ thuộc từng khóa ngay cả khi ước lượng số dòng sai. Nếu thay đổi tính duy nhất của khóa phải rà soát lại truy vấn này.

| Một lượt EXPLAIN ANALYZE trên cùng release thử | Trước | Sau |
|---|---:|---:|
| Nến giá | 11.650 | 11.650 |
| Số lượt tra bảng order flow | 11.650 | 11.650 |
| Số dòng trả từ mỗi lượt quét bên trong, trung bình làm tròn | 5.826 | 1 |
| Số cặp bị loại bởi Join Filter | 67.855.425 | 0 |
| Lượt truy cập buffer đã có trong bộ nhớ | 68.962.819 | 46.994 |
| Thời gian truy vấn | 14.891,6 ms | 24,5 ms |

Đây là lượt chẩn đoán riêng với `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`. Thống kê được cập nhật trước khi tạo ID thử, rồi giao dịch thử được hoàn tác. Số lần đọc buffer có thể đếm lặp cùng một trang. Chưa lấy execution plan của truy vấn staging ở production.

## So sánh trước và sau

Đối chứng là [4e779a2](https://github.com/PhucTruong11/crypto-quantamental-pipeline/commit/4e779a2e090de2afc0f72358112535077808928b). Đo thời gian thực của `publish_scope` từ khi gọi tới khi trả về, gồm đọc Gold, ghi staging, audit, công bố Hourly và Ops, ghi nhận BTC và prune. Không tính thời gian sinh fixture, mở kết nối, kiểm kết quả hay chuẩn bị bản trước. Không bật Kafka. Dùng PostgreSQL 16.16 native trên Windows, DuckDB 2.0.0, psycopg 3.3.6, CPU Core Ultra 5 125H, RAM hệ thống 15,5 GiB. Cụm đối chứng dùng shared_buffers 64 MB. Hai bản chạy lần lượt, đảo thứ tự sau mỗi cặp. Không xóa cache hệ điều hành. Một phần phép đo trùng thời gian chạy test riêng trên cùng laptop.

| 50 mã × 233 giờ, 20 cặp | p50 cũ | p50 mới | p95 cũ | p95 mới |
|---|---:|---:|---:|---:|
| Hàm công bố | 15,440 s | 1,342 s | 15,862 s | 1,477 s |
| Riêng đối soát giá và dòng tiền | 14.135 ms | 25,3 ms | 14.530 ms | 27,4 ms |

p50 là trung vị. p95 local lấy mẫu thứ 19 sau khi sắp xếp 20 mẫu. Khung nhỏ chỉ báo trung vị, chưa ước tính đuôi phân phối.

| Các ca bổ sung, trung vị của 3 cặp mỗi dòng | Trước | Sau |
|---|---:|---:|
| Bảng trống, 233 giờ | 15,585 s | 1,261 s |
| Thêm một giờ, đủ 336 giờ | 32,623 s | 1,861 s |
| Sửa nến BTC cũ và thêm giờ mới, 233 giờ | 15,756 s | 1,338 s |
| Phát lại đầu vào không đổi, 233 giờ | 777,3 ms | 805,9 ms |
| Quay lại bản trước, 233 giờ | 25,2 ms | 31,9 ms |
| Phát lại đầu vào không đổi, 336 giờ | 1.109,3 ms | 1.113,3 ms |
| Quay lại bản trước, 336 giờ | 25,9 ms | 29,3 ms |

**29/29 cặp công bố khớp** theo các phép kiểm dưới đây. Bảng trống dùng lại cụm thử nghiệm. Một trong ba lượt cũ đã chạy nhanh (1,265 giây), hai lượt còn lại trên 15 giây. Khi kế hoạch gốc đã tốt, phép tra mới có thể tốn thêm thời gian. Replay không đổi và rollback không đi qua truy vấn được sửa. Cả hai chậm hơn vài đến vài chục mili giây trong một số nhóm, chưa đủ mẫu kết luận hồi quy.

## Cách kiểm chứng

1. Dùng hai phiên bản trên cùng fixture tổng hợp từ [Gold mẫu](../../tests/unit/test_serving_wap.py) và [PostgreSQL CI dùng riêng](../../tests/ci/postgres.sql). Không trỏ test vào DB đang phục vụ. Fixture CI dọn bảng trước khi chạy.
2. Mở rộng mẫu BTC thành 50 mã, mỗi mã một baseline và một dòng ở mỗi bảng giá, dòng tiền cho từng giờ. Nến cuối mở lúc 23:00 UTC ngày 24/12/2026, đóng trước cutoff 00:00 UTC ngày 25/12. Mẫu 233 giờ bắt đầu 07:00 UTC ngày 15/12. Mẫu 336 giờ bắt đầu 00:00 UTC ngày 11/12.
3. Với ca tăng thêm một giờ, tạo bản trước thiếu giờ cuối, lùi mốc baseline và Ops một giờ. Chạy ANALYZE hai bảng staging trước khi nạp release mới, dùng kết nối mới cho từng lượt. Ca sửa dữ liệu thay giá đóng và đỉnh BTC ở 17:00 UTC ngày 24/12 trên bản trước. Ca lần đầu dùng bảng trống.
4. Mỗi cặp so SHA-256 của dữ liệu đã sắp theo khóa qua COPY từ ba view Hourly, ID active, checksum, số hàng, tình trạng và độ phủ của Hourly và Ops. Kiểm số revision BTC, chạy lại cùng đầu vào và quay về bản trước ở các lượt có đo replay và rollback.
5. Đo riêng 25 lần gọi `python -m src.load.cli publish --scope hourly` bằng tiến trình mới. Thêm 50 nến ở mỗi bước sau lần đầu, cửa sổ trượt 336 giờ. Cụm thứ hai dùng shared_buffers 32 MB và work_mem 2 MB như cấu hình kho AWS. Giữ 5 release gần nhất, bỏ 5 lượt thiết lập khỏi thống kê. Kiểm mỗi lần đủ 16.800 khóa giá duy nhất, biên giờ, số hàng dòng tiền, số phiên bản giữ lại và số quan sát BTC. Trong 20 lượt tiếp theo, p50 là 2,413 giây, p95 2,621 giây, tối đa 3,385 giây. Máy local không áp hạn mức 0,20 CPU hay 224 MiB của container kho trên Lightsail.

## Bảo toàn dữ liệu

- [Test hồi quy PostgreSQL](../../tests/integration/test_serving_wap_postgres.py) dùng 1.200 khóa. Đổi về câu SQL cũ làm bài kiểm thất bại vì một nút xử lý xấp xỉ 600 × 1.200 dòng, vượt ngân sách 12.000. Test không yêu cầu tên chỉ mục, thuật toán nối hay tốc độ máy cụ thể.
- Một dòng có cờ thiếu được xử lý khác số 0. Thiếu hẳn một dòng ở release mới vẫn chặn publish dù bản trước có dòng đó. Hai mã lệch volume đối ứng ±10⁻¹⁸ cũng bị chặn dù tổng khớp và có hơn 90% mã tốt. Reader vẫn thấy bản đạt gần nhất.
- Thử ngắt ngay sau khi ghi sự kiện Hourly, trước khi hoàn tất Ops. Kết nối reader thấy cặp phiên bản cũ trong giao dịch và sau lỗi. Retry thành công đổi cả hai. Replay không sinh thêm sự kiện outbox.
- Giữ nguyên advisory lock, kiểm tra schema, số hàng, tổng và thời gian, sự kiện, tiêu chí DEGRADED, watermark và điểm đổi con trỏ. Không cần đổi DDL hay thêm chỉ mục. Khi cần rút bản tối ưu, có thể trở về image trước. Chỉ rollback dữ liệu nếu cần khôi phục release.

## Kiểm thử

Lượt toàn bộ suite khi có 272 bài ghi nhận 269 đạt. Ba bài bị cơ chế bảo vệ state chặn do dùng lại prefix của lượt CI trước với thư mục lake khác. Chạy lại nhóm WAP, phục hồi, governance và DAG trên cụm không có các liên kết prefix cũ cho kết quả 59/59 đạt. Nhóm này bao gồm ba bài trên và bài mới mô phỏng lỗi giữa giao dịch. Tổng cộng đã kiểm đủ 273 bài qua các lượt, có trùng bài giữa các nhóm. Không sửa guard hay xóa watermark để vượt kiểm tra.

Ruff, đối chiếu lineage với Git và kiểm tra liên kết tài liệu đạt. Có cảnh báo tương thích TestClient với httpx. Để chạy lại, dùng bộ test PostgreSQL trong [CI](../../.github/workflows/ci.yml) với database fixture dùng riêng cho từng phiên. Hai bài tập trung nằm trong `tests/integration/test_serving_wap_postgres.py`, chọn bằng `-k "hourly_flow_lookup or hourly_failure_during_pointer_swap"`.

## Giới hạn với Airflow

Mẫu AWS cũ gồm 11 lượt 13:05–23:05 UTC ngày 01/01/2027. p95 nội suy khi đó là 209,4 giây cho task và 407,0 giây cho DAG. Tính riêng từng lượt bằng cách trừ thời gian task khỏi thời gian DAG, phần còn lại dao động 189,6–199,5 giây. Giả sử các bước khác giữ nguyên, nếu mỗi lần publish dưới 60 giây thì cả 11 kịch bản đều dưới 259,5 giây. Đây là dự toán theo mẫu lịch sử. Không cộng hai p95, không dùng số local làm kết quả triển khai.

Chưa đo lại trên scheduler, chưa thử AWS, chưa thay đổi lịch hay hạ tầng dùng chung. Giữ mở cả hai chỉ tiêu Airflow tới khi có đủ mẫu sau triển khai.
