# Quant Research · v0.1.0

**Điều kiện đầu vào từ v0.0.5.2** · Trước khi chốt mẫu, kiểm các gap theo từng mã và kỳ, giá đóng và thời điểm phiên bản khả dụng. [Nến được bù sau T](ingestion_design.md#gap-repair) chỉ thuộc bản hồi cứu nếu không có bằng chứng đã công bố tại T.

[Roadmap](../tasks/roadmap.md#versions) · [Kiểm chứng Gold](../tasks/plan.md) · [ML Platform và AI Harness](ai_ml_harness.md)

**Trạng thái** · [v0.0.4 local](reports/v004-btc-readiness.md) đã kiểm tra đặc trưng và nhãn BTC theo ngày từ nến 1H. Q1–Q8 dưới đây là kế hoạch đánh giá. Tách kết quả hồi cứu khỏi kết quả có bằng chứng tại thời điểm quyết định.

**Câu hỏi đầu tiên** là liệu tỷ lệ mua chủ động trên Binance có bổ sung thông tin cho dự báo lợi suất 24 giờ so với chỉ dùng giá và khối lượng. Bắt đầu bằng BTC/USDT để kiểm dữ liệu theo thời điểm, sau đó mở rộng theo danh mục từng ngày. Một kết quả âm vẫn có giá trị nếu người khác tái lập được.

## Q1 · Định nghĩa nhân tố

Mỗi chỉ tiêu cần tên, phiên bản công thức, bảng nguồn, khóa, cửa sổ, đơn vị, chiều xếp hạng, quy tắc thiếu và ví dụ tính tay. Đối chiếu với [bảng Serving](../src/load/tables.py) và [quy tắc screener](../dbt/models/gold/screener_score.sql). Giữ riêng chỉ tiêu đã có và biến nghiên cứu mới.

| Nhóm | Thử trước | Kiểm tra độc lập |
|---|---|---|
| Giá và thanh khoản | Lợi suất 1/4/24 giờ, biến động, volume theo USDT | Tính từ nến đóng. Thiếu nến tại biên thì đánh dấu thiếu, không lấy dòng gần nhất thay thế |
| Dòng tiền | Tỷ lệ taker buy, giá trị mua ròng, thay đổi so với 7 ngày | Tỷ lệ trên cửa sổ bằng tổng giá trị mua chủ động chia tổng giao dịch cùng đơn vị. Mẫu số 0 cho NULL. Baseline loại kỳ đang đo |
| Liên tài sản | Beta BTC, sức mạnh tương đối, độ rộng theo ngành | Dùng các kỳ chung và danh mục có hiệu lực tại T. Báo số cặp hợp lệ và bỏ beta nếu phương sai BTC bằng 0 |
| DeFi | Tăng trưởng TVL, phí, doanh thu, phí/TVL và tuổi snapshot | Báo riêng không áp dụng, thiếu, cũ và 0. Chỉ thử với snapshot thực thu đủ độ phủ, mục tiêu 90–180 ngày theo mã |

Không đưa điểm tổng hợp vào mô hình khi chưa biết thành phần và độ phủ. So riêng nhóm đủ sáu nhân tố với nhóm chỉ có dữ liệu thị trường.

## Q2 · Dựng tập dữ liệu đúng thời điểm

1. Chốt sàn, cặp, khung thời gian, thời điểm quyết định T theo UTC, độ trễ giả định, danh mục và lịch tái cân bằng. Giữ cả mã đã rời danh mục. Nếu chỉ có danh sách hôm nay, ghi rõ giới hạn do thiên lệch sống sót.
2. Dùng [manifest chung](ai_ml_harness.md#shared-contract) trên bản sao cô lập. Với mỗi khóa nến, chọn phiên bản mới nhất đã đóng và khả dụng tại T rồi mới tính rolling và nối bảng. Nếu tái hiện web, dùng lúc công bố. Không dùng watermark hiện tại để suy ra thời điểm quá khứ.
3. Tách nhãn khỏi đặc trưng. Gọi P0 là giá mở cửa đầu tiên có thể giao dịch sau T và độ trễ giả định, P1 là giá mở cửa đúng 24 giờ sau P0. Nhãn bằng P1 / P0 − 1. Thiếu đầu nào thì bỏ nhãn và đếm riêng. Chỉ sử dụng nhãn đã khả dụng trước giờ huấn luyện.
4. Xuất tập đặc trưng, tập nhãn, danh mục, manifest và báo cáo độ phủ theo mã, ngày và lý do bị loại. Khóa quan sát gồm sàn, cặp, khung và T trong từng phiên bản tập dữ liệu. Đối chiếu số khóa duy nhất trước và sau mỗi phép nối.

**Ca kiểm bắt buộc.** Nến kết thúc 10:00, nhận lúc 10:05, công bố 10:08 và sửa lúc 11:00. Người dùng web lúc 10:07 chưa thấy nến, lúc 10:08 thấy bản đầu. Bản sửa không được thay đổi hai kết quả này. Tính tay từ nguồn độc lập cho các ca sát biên, thiếu giờ, trùng khóa và mã rời danh mục. Chạy lại cùng manifest phải cho cùng khóa và giá trị.

## Q3–Q8 · Từ giả thuyết tới báo cáo

| Mốc | Đầu ra | Điều kiện nghiệm thu |
|---|---|---|
| Q3 · Phân tích nhân tố | Độ phủ, nhóm phân vị, Rank IC theo kỳ và độ ổn định theo ngành | Rank IC là tương quan hạng giữa tín hiệu và lợi suất tương lai trong cùng kỳ. Bỏ kỳ không đủ mã hoặc hạng không biến thiên. BTC đơn lẻ chỉ kiểm chuỗi thời gian |
| Q4 · Backtest | Lịch tín hiệu, lệnh mô phỏng, vị thế, phí, trượt giá và đường giá trị danh mục | Đóng băng giả thuyết trước khi mở tập kiểm tra. Chia cuốn chiếu theo UTC cho mọi mã, loại nhãn giao qua ranh giới. So với BTC và danh mục đều trọng số cùng ngày, cùng chi phí |
| Q5 · Danh mục | So đều trọng số với phân bổ theo rủi ro, có trần theo mã và ngành | Khởi đầu chỉ mua, không đòn bẩy. Tổng trọng số cộng tiền mặt bằng 1. Không có phương án thỏa ràng buộc thì báo lỗi, không tự nới trần |
| Q6 · Rủi ro | Biến động, drawdown lớn nhất, turnover, Sharpe và lợi suất sau phí | Ghi chu kỳ lấy mẫu, cách quy đổi năm và giả định lãi suất. Kiểm giá ngang, giảm rồi phục hồi và phí làm giảm lợi nhuận. Không báo Sharpe khi biến động bằng 0 |
| Q7 · Trạng thái thị trường | Tách kỳ xu hướng, đi ngang và biến động cao | Học ngưỡng trên train, cố định khi đánh giá. Báo số kỳ từng nhóm và độ nhạy khi đổi giai đoạn |
| Q8 · Giao diện nghiên cứu | Báo cáo chỉ đọc gồm đồ thị, benchmark, độ phủ, giả định và mã lần chạy | Khớp số liệu với báo cáo gốc. Khi thiếu bằng chứng hoặc nguồn bị rollback, ẩn kết quả bị ảnh hưởng và giữ dashboard gốc hoạt động |

## Bàn giao và điểm dừng

Theo [thiết kế so sánh model](model_lessons.md), dùng cùng Ridge để thử hai tập biến trước khi thử LightGBM. Nếu thay cả thuật toán lẫn biến đầu vào trong cùng lượt, không thể tách phần cải thiện do taker flow. Với dữ liệu thiếu, xuất lý do theo từng nhân tố để H1 có thể đối chiếu với số hạng thực tế.

- Lần đầu lấy một quyết định mỗi ngày ở giờ UTC cố định để tránh chồng lấn nhãn 24 giờ. Khi thử quyết định theo giờ, báo riêng số kỳ không chồng lấn và đánh giá bất định theo khối thời gian.
- So hai tập biến trên cùng giao các khóa hợp lệ. Công bố cả tỷ lệ mẫu bị loại. Đăng ký trước chỉ tiêu chính, mức cải thiện tối thiểu và số cửa sổ cần đạt. Không chọn ngưỡng sau khi đã xem test.
- Q1–Q4 kiểm dữ liệu và phương pháp. Q5–Q8 hoàn thiện phân tích và báo cáo trước khi bàn giao cho [M1–M7](ai_ml_harness.md#ml-track). Bàn giao manifest, tập mã theo thời điểm, cửa sổ huấn luyện và đánh giá, giả định chi phí và kết quả đối chứng. Nếu không vượt benchmark, giữ báo cáo và dừng đề xuất đưa tín hiệu lên sản phẩm.
- Chạy nghiên cứu trên CPU local bằng Python và DuckDB. Lưu kết quả riêng theo mã lần chạy. Không ghi vào lake chính, sửa watermark, thay điểm screener hay đặt lệnh.
