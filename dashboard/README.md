# Quantamental · Streamlit

[Streamlit](../infra/runtime/ui.py) và [QuantVision](../web/README.md) chia sẻ truy vấn. Nếu cần xem kết quả mới nhất mà Airflow đã công bố, mở [Serving](http://127.0.0.1:8502) sau khi khởi động profile UI. Cổng 8503 bên dưới dành cho bản sao Gold. Thay đổi ở một nguồn không tự cập nhật nguồn kia.

## Xem Gold trên máy

Từ thư mục gốc repo, dùng Python đã cài [requirements.txt](../requirements.txt). Đóng tiến trình đang ghi DuckDB trước khi tạo bản sao. Không cần Docker, PostgreSQL hoặc scheduler.

```powershell
python -m dashboard.preview
python -m streamlit run infra/runtime/ui.py --server.address 127.0.0.1 --server.port 8503 --server.headless true --browser.gatherUsageStats false -- --preview
```

Mở [dashboard local](http://127.0.0.1:8503). Chạy lại lệnh đầu sau mỗi đợt build Gold thành công và tải lại trang. Nếu server đã chạy thì không cần chạy thêm server. Dùng Ctrl+C tại terminal khởi chạy để dừng.

[Trình tạo bản sao](preview.py) chỉ đọc `.local/duckdb/crypto_quant_gold.duckdb`, schema `main_gold`. Nó tạo Parquet riêng ở `.local/dashboard-preview/` và chỉ đổi con trỏ `current` sau khi kiểm khóa và ngày. Các bản cũ vẫn được giữ. Đây là dữ liệu xem thử nội bộ, chưa qua quy trình công bố. Không đưa thư mục .local vào Git hoặc Docker image.

### Thêm quyền chọn BTC và ETH vào bản xem thử

Chạy `python -m dashboard.preview --options` thay cho lệnh tạo bản sao ở trên rồi tải lại trang. Lệnh này gọi API công khai Deribit một lần cho mỗi tài sản. Nếu lấy dữ liệu lỗi, con trỏ vẫn giữ nguyên. Chạy lại không kèm `--options` tạo bản mới chỉ có Gold. Streamlit không tự gọi API hay cập nhật dữ liệu.

## Cách đọc

### Thử nhanh ba thao tác

1. Ở **Thị trường**, chọn mã đầu tiên, rồi chọn **+ So sánh** và mã thứ hai. Đường liền và đường đứt biểu diễn lợi suất từ cùng giá đóng cửa đầu kỳ của từng mã. Chọn 7N, 30N hoặc 90N để thay kỳ. Hai đường chỉ dùng ngày có đủ giá của cả hai mã. Khi thiếu mốc đầu hoặc cuối, đổi kỳ hoặc chọn mã khác. Chọn **Đường giá** để trở về một mã.
2. Bản đồ dùng lợi suất 1, 7 hoặc 30 ngày. Màu đậm nhất lần lượt ứng với mức biến động tuyệt đối từ 5%, 15% hoặc 30%. Đọc số trong ô để biết giá trị chính xác. Kích thước ô không đại diện cho vốn hóa. Chọn ô để xem mã hoặc tên ngành để lọc **Screener**. Nhấn tiêu đề cột có mũi tên để sắp xếp, nhấn lần nữa để đảo thứ tự. Bộ lọc được giữ khi chuyển trang trong phiên. **Đặt lại** xóa bộ lọc và trả về thứ tự theo ngành.
3. Ở **Chất lượng**, lịch hiển thị tối đa 31 ngày tính đến snapshot gần nhất. Chọn ngày có dữ liệu để mở **DeFi** tại ngày đó và so sánh theo TVL, phí hoặc doanh thu. Chỉ số ngày thiếu tính trên toàn khoảng giữa các snapshot đã nạp, không chỉ 31 ngày trên lịch.

Đồ thị nhỏ ở thẻ tổng quan dùng 14 ngày, đồ thị cạnh Top 6 dùng biến động giá 7 ngày. Mỗi đường có thang riêng. Lựa chọn nền sáng/tối được lưu trong trình duyệt nếu cho phép lưu trữ cục bộ.

### So sánh định lượng

Mở **So sánh** hoặc chọn hai mã trên biểu đồ thị trường rồi bấm **So sánh định lượng**. Thêm tối đa 5 mã khác nhau. Chọn 7, 30 hoặc 90 ngày đến ngày đóng cửa Binance gần nhất trên dashboard.

- Biểu đồ dùng giá đóng cửa chia cho giá đầu kỳ rồi trừ 1. Kỳ 30 ngày cần 31 giá. Chỉ vẽ ngày có đủ giá của cả nhóm và ngắt đường khi thiếu ngày.
- Ma trận Pearson dùng lợi suất ngày từ hai giá đóng cửa UTC liên tiếp. Mỗi ô ghi số ngày hợp lệ chung của riêng cặp đó. Dấu — nghĩa là ít hơn 3 ngày chung hoặc có chuỗi không biến động. Cặp cao nhất và thấp nhất chỉ xét các cặp đủ kỳ.
- Biến động là độ lệch chuẩn mẫu của lợi suất ngày, chưa quy đổi năm. Sụt giảm lớn nhất là mức giảm sâu nhất so với đỉnh đóng cửa trước đó trong kỳ. Không tính sụt giảm khi chuỗi bị đứt.

### Theo dõi chất lượng

Ở **Chất lượng**, kiểm mốc dữ liệu theo UTC rồi lọc bảng theo vấn đề và mã. Các thẻ tổng luôn tính toàn bộ danh mục hiện tại. Độ phủ 7/30/90 ngày tính mỗi mã một nến mỗi ngày, chưa loại ngày trước niêm yết. Giá OHLC phải dương và khớp khoảng thấp–cao. Khối lượng bằng 0 hợp lệ, thiếu hoặc âm thì báo lỗi. Chênh giá tính bằng trị tuyệt đối của hiệu hai giá đóng cửa chia giá Binance. Thiếu giá OKX được thống kê riêng.

Orderflow kiểm 168 giờ đến mốc mới nhất của nguồn. DeFi tách tình trạng từng chỉ số tại snapshot mới nhất khỏi ngày dùng cho Screener. Mốc thời gian được so với đồng hồ trình duyệt lúc mở tab. Tải lại trang để đọc bản dữ liệu mới. Các kiểm tra này chỉ áp dụng cho dữ liệu dashboard đang đọc.

### Phạm vi dữ liệu

- **Orderflow** đọc tối đa 168 giờ từ `feature_orderflow_1h`. Chọn 24 giờ, 72 giờ hoặc 7 ngày, rê chuột hoặc dùng phím trái/phải để xem từng nến. Dòng tiền ròng bằng giá trị mua chủ động trừ bán chủ động (USDT). Tỷ trọng mua bằng tổng giá trị mua chia tổng giá trị giao dịch. Thiếu giờ thì ẩn tổng kỳ tương ứng, bảng theo phiên vẫn hiển thị số giờ có dữ liệu. Đây là dữ liệu giao dịch tổng hợp từ nến Binance Spot.
- **Options** dùng [Deribit book summary](https://docs.deribit.com/api-reference/market-data/public-get_book_summary_by_currency). OI tính theo BTC hoặc ETH và trễ 8 giờ so với thời điểm chụp UTC. Put/Call bằng tổng OI Put chia tổng OI Call cùng kỳ hạn. Thiếu OI hoặc mẫu bằng 0 thì hiện —. IV ATM lấy trung bình mark IV (%) của hai phía tại strike gần giá cơ sở của kỳ hạn nhất. Chọn ngày để xem OI và IV theo strike. Dữ liệu này độc lập với ngày chốt điểm Screener.
- **Thị trường** tổng hợp nến ngày Binance theo UTC. Độ rộng dùng các mã có lợi suất 1 ngày. Giá trị giao dịch tính bằng USDT, mua chủ động là trung bình không trọng số của các tỷ lệ có dữ liệu. Chọn mã từ danh sách hoặc top 6, chọn 7/30/90 ngày, chuyển đường giá và nến. Dùng phím trái, phải hoặc chạm vào biểu đồ để đọc OHLC và giá trị giao dịch.
- **Tài sản** có bảng giá ngày, lợi suất và độ biến động. Beta đang đối soát. **Screener** lọc theo ngành, trạng thái và tên mã. Hạng chỉ có ý nghĩa trong ngành. Điểm PARTIAL dùng một phần yếu tố. **Ngành** có ma trận tương quan 30 ngày.
- **DeFi** chọn được tối đa 31 ngày snapshot gần nhất. Ngày này có thể mới hơn ngày dùng để tính điểm. Dấu — là thiếu số liệu. Tổng chỉ cộng mã có giá trị và có thể chồng lấn giao thức.
- **Radar** hiển thị độ phủ 168 nến giờ và cảnh báo nếu có nguồn. **Chất lượng** tổng hợp đối soát trên toàn bộ lịch sử giá khả dụng, hiển thị tối đa 100 trường hợp gần nhất vượt 1% và tính ngày trống giữa tối đa 366 snapshot gần nhất. Mốc cuối nến không đại diện cho watermark.

## Kết nối Serving

[Entrypoint](../infra/runtime/ui.py) mặc định dùng `crypto_quant_reader`. Chạy theo [runbook Docker](../docs/docker-local.md) sau khi build lại image và có dữ liệu đã công bố. UI không đọc state, không mở file DuckDB, không tự chuyển sang bản xem thử khi mất kết nối. Cache 60 giây theo nguồn. Tải lại trang để lấy dữ liệu mới sau khi cache hết hạn.

[Hợp đồng SQL](data.py) đọc các view [Serving](../docs/dbt_medallion_design.md#từ-gold-đến-14-view-nghiệp-vụ) trong một giao dịch chỉ đọc ở mức `REPEATABLE READ`. Streamlit lưu kết quả tối đa 60 giây. Các view screener, ngành và tương quan phải trả về đúng kỳ giá hiện hành. Lịch sử giá cần ít nhất 91 ngày cho lợi suất 90 ngày. Bộ dữ liệu giới hạn 100 mã.

Reader lấy thêm Ops, dòng tiền giờ, hồ sơ 24 giờ và lịch sử DeFi khi có view tương ứng. `serving.option_chain` và [serving.realtime_alerts](../docs/kafka_streaming_design.md) cần nguồn riêng, ngoài 14 view của publisher. Khi màn hình thiếu dữ liệu, [kiểm phiên bản](../docs/docker-local.md#kiểm-tra-bản-đã-công-bố) trước khi điều tra từng nguồn. Streamlit không tự chạy ingestion hay publish.

## Kiểm thử

```powershell
python -m pytest -q tests/unit/test_dashboard.py
node --test tests/unit/dashboard.test.mjs
```

Kiểm tra bằng trình duyệt trên máy tính và điện thoại. Chọn mã từ screener, đổi kỳ, thử phím mũi tên, lọc một ngành và xác nhận ngày snapshot ở trang DeFi thay đổi độc lập với screener.
