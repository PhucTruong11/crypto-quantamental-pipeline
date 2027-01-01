# v0.0.4 · BTC/USDT 1H và điều kiện huấn luyện

Ngày 01/01/2027, chạy riêng trên máy nghiên cứu. **Đủ cho thử nghiệm hồi cứu với một quyết định mỗi ngày. Chưa đủ để xác nhận kết quả theo dữ liệu thực sự có tại từng thời điểm.** Chưa train, chưa phát hành. AWS vẫn ở mốc v0.0.3 đã ghi nhận trước đợt này.

## Kết quả trên dữ liệu thật

| Phạm vi | Kết quả |
|---|---|
| Binance Spot BTCUSDT, nến đã đóng | [2024-01-01 00:00, 2027-01-01 00:00) UTC, gồm ngày nhuận |
| Khóa sàn, mã, khung, giờ mở | 26.304/26.304 giờ, 0 giờ trùng, 0 giờ thiếu, 0 hàng bị loại |
| Raw → Bronze → Silver → Gold | So hai chiều theo khóa và giá trị. 0 dòng khác, dbt build 92/92 bước đạt |
| Đặc trưng và nhãn | 1.096 mốc ngày. 01/01/2024 thiếu cửa sổ đầu. 31/12/2026 thiếu giá ra |
| Mẫu ghép được | 1.094 ngày liên tiếp, từ 02/01/2024 đến 30/12/2026 lúc 01:15 UTC |
| Đủ bằng chứng khả dụng tại T | 0 trong bản backfill. Toàn bộ Raw được tải sau ngày quyết định |

Mỗi ngày lấy 25 giá đóng liên tiếp đến 01:00 UTC và 24 giờ dòng tiền gần nhất. Tính lợi suất 1H, 4H, 24H, độ lệch chuẩn mẫu 24H, tổng khối lượng USDT và tỷ lệ mua chủ động có trọng số. Nhãn bằng giá mở 02:00 ngày kế tiếp chia giá mở 02:00 cùng ngày trừ 1. Tính lại từ số thập phân nguồn độc lập với SQL, dung sai tuyệt đối và tương đối 10⁻¹². Đây là lợi suất trước phí.

Giữ hai ngày biên trong file để kiểm toán. Ghép theo `venue, symbol, decision_at_utc, feature_version`. Chỉ lấy hàng có đủ sáu đặc trưng, `flow_count = 24` và nhãn hợp lệ. Giữ giá vào, giá ra và mọi trường nhãn ngoài đầu vào. `label_available_at` để NULL vì thiếu bằng chứng công bố tại thời điểm lịch sử.

## Dung lượng lưu giữ

| Thành phần | Byte |
|---|---:|
| 27 phản hồi Raw gzip | 1.574.359 |
| Bronze Parquet Zstandard | 4.289.879 |
| research_historical.parquet | 71.357 |
| labels.parquet | 51.199 |
| Manifest, báo cáo và khóa | 17.394 |
| **Tổng** | **6.004.188 (6,004 MB hay 5,726 MiB)** |

Tổng theo độ dài file, chưa tính cách hệ thống tệp cấp phát block. 1.096 phân vùng Bronze theo ngày và catalog DuckDB dựng tạm khi chạy dbt. Không cộng thư viện, log test hoặc PostgreSQL thử nghiệm vào dung lượng bộ dữ liệu.

## Tái lập tại local

Dùng môi trường Python của dự án có dbt-duckdb. Từ thư mục gốc, chạy `python -m scripts.btc_readiness` trên máy đã có archive. Chỉ thêm `--fetch` khi tạo archive lần đầu từ Binance. Script từ chối ghi đè manifest có sẵn. Khi tải gián đoạn, giữ lại archive để kiểm tra trước khi tạo lại. Không cần Airflow, PostgreSQL hay thông tin đăng nhập AWS.

Dữ liệu ở `.local/ml/btc-2024-26/` ngoài Git. Xem `readiness.json` để kiểm số lượng, khoảng, sai lệch, dung lượng và SHA-256. Khi chạy lại, kiểm manifest và nội dung từng phản hồi trước khi dựng lại dữ liệu. Bản local này độc lập với lake theo lịch và không công bố lên dashboard.

## Replay và lịch sử khả dụng

- Với lake vận hành, dùng `python -m src.ingestion.replay --dataset binance_ohlcv_1h --symbols BTC --from 2026-12-20T00:00:00Z --to 2026-12-20T06:00:00Z --layer all --dry-run` để xem phạm vi trước. Đây là ví dụ cho lake có archive chuẩn. Thư mục nghiên cứu phía trên có định dạng lưu riêng.
- Mặc định chỉ Raw → Bronze. `bronze-to-gold` chạy dbt vào catalog riêng `reports/replay-gold.duckdb`. `all` có thể ghi Bronze, state và công bố cả scope khi bỏ `--dry-run`. Chỉ thực hiện với đích và khoảng đã duyệt. Dựng lại các phụ thuộc từ lake, giữ cả mã ngoài yêu cầu. Serving Hourly vẫn giới hạn 14 ngày theo mặc định. Dữ liệu cũ hơn chỉ tác động qua các chỉ số phụ thuộc còn trong cửa sổ.
- Kiểm thử riêng với PostgreSQL 16 và dữ liệu mẫu BTC, ETH. Replay BTC hai lần qua dbt và WAP phải giữ cùng release, giữ ETH. Thiếu giờ phải chặn trước khi đổi con trỏ. Đã kiểm tra đổi giá rồi rollback và retry.
- Khi triển khai ở môi trường mới, cần duyệt migration [006](../../sql/serving/006_btc_point_in_time.sql) trước khi chạy writer. Với Hourly, sau khi con trỏ được commit, ghi lại giá mở, giá đóng, khối lượng USDT và lượng mua chủ động BTC khi thay đổi. `received_at` ghi thời điểm nạp, `available_at` là lúc quan sát bản đã công bố, `first_seen_at` là lần đầu quan sát nến đó. Nếu ghi quan sát bị gián đoạn, retry cùng release. Không lùi giờ quan sát về giờ nến đóng.
- Với `serving.research_point_in_time`, lọc `available_at <= T`, `received_at <= T` và `bar_ts + interval '1 hour' <= T` **trước** khi chọn phiên bản mới nhất theo từng giờ mở. Kiểm đủ 25 giờ liên tiếp đến mốc quyết định. Khi fit, chỉ dùng nhãn có `label_available_at < fit_at`. Lịch sử này chỉ bắt đầu khi writer mới chạy. Không lấy dữ liệu tải bù để giả lập thời điểm công bố.

## Bước kế tiếp

Theo [kế hoạch ML](../../plan/goal.md#folds), thử dự báo 0, momentum và Ridge có hoặc không có dòng tiền trên cùng lịch walk-forward. Đề xuất khóa 60 ngày kiểm tra cuối từ 01/11 đến 30/12/2026, chừa khoảng trống cho nhãn tại các biên và chỉ fit chuẩn hóa trên train. Đánh giá sau phí và trượt giá. Lịch 332 ngày gồm khoảng trống đã đủ cho nghiên cứu hồi cứu. Muốn chuyển sang dự báo thử phải có bằng chứng khả dụng, kiểm chống rò rỉ và kết quả ngoài mẫu.
