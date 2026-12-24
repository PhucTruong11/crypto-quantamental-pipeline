# Kế hoạch kiểm chứng Gold sau PR #30

Mốc đối chiếu là [`090303e`](https://github.com/PhucTruong11/crypto-quantamental-pipeline/commit/090303e10604db834f74d8fb4ec924522ef76530) trên `main`. Đây là kế hoạch cho vòng tiếp theo. [Checklist triển khai](todo.md) ghi các việc chưa làm.

**Thứ tự đề xuất** — lưu bằng chứng gốc trước khi sửa beta, sau đó triển khai replay theo thời điểm dữ liệu khả dụng. Mỗi phần có thể review độc lập. Giữ nguyên lake chính, watermark, trạng thái lịch và Serving. Chỉ kiểm trên fixture hoặc bản sao cô lập.

## 1. Bằng chứng cho từng lần build

[HISTORY.md](../HISTORY.md) ghi 374 đạt và 2 cảnh báo, trong khi ba log ở `.local/catchup-20261224/` ghi 369 đạt và 1 cảnh báo. Lượt kiểm độc lập trước khi push tại `.local/defi-check-20261224/target-pr-check/` xác nhận 7 unit test và 374/376 mục đạt. Lượt này chỉ chứng minh một lần full build.

- Giữ nguyên log cũ. Ghi đính chính nêu rõ lần chạy nào có đủ bằng chứng. Nếu không tìm thấy bộ cũ, đánh dấu chưa xác minh và tạo bộ mới có ngày riêng.
- Đề xuất lưu mỗi lượt trong `.local/validation/<git-sha>/<invocation_id>/`. Giữ log, `manifest.json`, `run_results.json`, phiên bản dbt và DuckDB, lệnh đã loại thông tin nhạy cảm, cutoff UTC và hash đầu vào. Ghi phần tóm tắt vào HISTORY.
- Kiểm tra cùng invocation, phạm vi node và danh sách ID giữa manifest, tập dự kiến và kết quả. Thử thay một ID mà giữ nguyên tổng. Bộ kiểm phải phát hiện. Chỉ tính các mục đã chạy thực sự. Tách cảnh báo khỏi lỗi và skip.
- Với cùng input, chạy hai bản full độc lập và một lượt incremental trên bản sao. So hai chiều theo khóa và giá trị, cả NULL. Ghi sai số tối đa riêng cho số thực. Không dùng tổng dòng để kết luận hai bản giống nhau.

## 2. Beta BTC khi thiếu lợi suất

Trong [fact_sector_correlation.sql](../dbt/models/gold/fact_sector_correlation.sql#L28), covariance dùng ngày có đủ hai lợi suất, còn phương sai BTC có thể lấy thêm ngày tài sản thiếu lợi suất. Fixture 20 cặp với ALT = 2 × BTC và một ngày chỉ BTC biến động 50% cho beta khoảng 0,005852 thay vì 2.

1. Thêm ca tái hiện vào [unit_tests.yml](../dbt/models/gold/unit_tests.yml). Chốt 30 ngày lịch đã đóng, ít nhất 20 cặp hợp lệ, một dòng mỗi mã tại ngày chốt. Giữ mã ít dữ liệu để trả kết quả thiếu.
2. Dùng cùng điều kiện đủ cặp cho số ngày, correlation, covariance và phương sai BTC. Đặt điều kiện trong aggregate để giữ được mã không có cặp nào. Giữ quy ước BTC tự so sánh hiện hành. Khi phương sai bằng 0, beta của mã khác phải là NULL.
3. Đối chiếu `residual_return_30d`, `screener_score` và `insight_sector`. Với fixture ALT có lợi suất 30 ngày bằng 0,4 và BTC bằng 0,2, alpha kỳ vọng bằng 0. Bản dữ liệu 23/12 có 50 mã đủ 30 cặp nên không kỳ vọng thay đổi kết quả.

## 3. Tách replay theo ngày nến khỏi backtest point-in-time

Tại mốc 13/12/2026 04:00 UTC, cả 50 dòng giá ngày 12/12 và 700/8.400 dòng orderflow được rà có thời gian nạp bản hiện tại sau cutoff. Điều đó chưa chứng minh bản cũ chưa từng tồn tại. [LakeWriter](../src/common/lake_writer.py#L81) có thể làm mới metadata cùng khóa.

- Giữ mặc định phân tích lịch sử theo thời gian sự kiện. Đề xuất chế độ riêng `point_in_time` dùng một cutoff UTC cố định cho toàn đồ thị. Thống nhất với chủ dự án về mốc khả dụng trước khi triển khai. Đề xuất dùng thời điểm bản ghi được xác nhận ghi thành công cho phân tích nội bộ, hoặc thời điểm công bố nếu mô phỏng người đọc Serving.
- Kiểm kê Raw, manifest, trạng thái từng lần ghi và phiên bản danh mục. Chọn phiên bản mới nhất thực sự khả dụng tại cutoff theo sàn, mã, khung và thời điểm mở nến, hoặc theo mã và ngày snapshot DeFi. Chỉ dùng nến đã đóng. Nếu thiếu bằng chứng, đánh dấu thiếu và báo độ phủ. Không dùng bản sửa đến sau để lấp lịch sử.
- Dựng thử trên một mã qua Raw → Silver → Gold trước khi mở rộng lên 50 mã. Lọc phiên bản trước phép nối hai sàn, rolling window, tính beta và xếp hạng. Dùng mapping có hiệu lực lúc đó. Tách catalog replay để không dùng lại các dòng incremental của tương lai.
- Nghiệm thu bằng cutoff ngay trước, đúng lúc và ngay sau khi nhận bản sửa. Thêm dữ liệu tương lai không được làm đổi kết quả tại cutoff cũ. Nếu thiếu lịch sử phiên bản, dừng ở báo cáo độ phủ và đề xuất lưu phiên bản từ nay.

## Phục hồi

Giữ bản gốc và artifact riêng theo từng lượt. Nếu lệch khóa, phát hiện dùng dữ liệu tương lai hoặc không xác định được nguồn, dừng trước khi công bố. Chạy lại bản đối chứng trên bản sao. Không lùi watermark và không ghi ngược vào lake chính.
