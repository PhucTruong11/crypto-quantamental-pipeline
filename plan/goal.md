# QuantVision · Kế hoạch ML Platform

**Cập nhật v0.0.4 local · 01/01/2027** · [Kết quả BTC/USDT](../docs/reports/v004-btc-readiness.md) có 1.094 cặp đặc trưng và nhãn liên tiếp. Đủ để chạy lịch 332 ngày bên dưới trong chế độ hồi cứu. Chưa có ngày nào chứng minh công bố đúng T từ archive này. Chưa chạy M4–M7. Không chấm backfill như dự báo thực.

**Mục tiêu đầu tiên** là trả lời một câu hỏi có thể kiểm chứng. Với BTC/USDT trên Binance, tỷ lệ mua chủ động có giúp dự báo lợi suất 24 giờ tốt hơn khi chỉ dùng giá và khối lượng?

Thành công của nền tảng là tái lập được câu trả lời, truy ngược từng dự báo về dữ liệu gốc và từ chối phát hành khi bằng chứng yếu. Kết quả nghiên cứu có thể là “chưa đủ dữ liệu” hoặc “dòng tiền chưa cải thiện dự báo”.

**Quyết định đầu tiên** là có bao nhiêu ngày BTC đủ bằng chứng để đánh giá. Với lịch đề xuất, cần ít nhất 330 quyết định hợp lệ, cộng thời gian tích lũy đặc trưng, chờ nhãn và khoảng cách tại ranh giới. 330 ngày có nến giá chưa bảo đảm đủ 330 mẫu. Có thể xây dựng và kiểm thử toàn bộ quy trình bằng dữ liệu mẫu trong lúc tích lũy lịch sử.

| Muốn biết | Đọc phần |
|---|---|
| Lấy dữ liệu nào, có đủ để train chưa? | [Kiểm kê lịch sử](#history), [công thức](#features) |
| Chia train, validation, test thế nào? | [Lịch đánh giá và ví dụ](#folds) |
| Chạy gì ở local, chạy gì trên Colab Pro? | [Quy trình thí nghiệm](#training) |
| Lưu gì để chạy lại và so model? | [Hồ sơ thực nghiệm](#artifacts) |
| Khi nào người đọc thấy dự báo mới? | [Vòng đời dự báo](#publication) |
| Bắt đầu code từ đâu? | [Thứ tự bàn giao](#delivery) |

## Điểm xuất phát và phạm vi

Tại `5284f0d`, PR #58 đã đưa G1–G10 vào main. [HISTORY](../HISTORY.md) ghi nhận thử nghiệm cô lập. Trước khi dựa vào dữ liệu vận hành, cần xác nhận phiên bản AWS, migration, khả năng phục hồi và thời điểm dữ liệu thực sự sẵn sàng. Các mốc dưới đây là kế hoạch theo [roadmap](../tasks/roadmap.md), chưa phải kết quả huấn luyện.

| Phiên bản | Câu hỏi cần trả lời | Đầu ra để chuyển bước |
|---|---|---|
| v0.1.0 · Quant Research | Có thể dựng lại những gì người dùng biết tại thời điểm T? | [Q1–Q8](../docs/quant_research.md), báo cáo độ phủ, công thức, đối chứng và kiểm tra rò rỉ |
| v0.2.0 · ML Platform | Mô hình có cải thiện ổn định ngoài mẫu? | M1–M7, dự báo từng kỳ, báo cáo so sánh, quyết định duyệt hoặc dừng |
| v0.2.1 · ML Operations | Có thể chạy dự báo thử và tắt độc lập? | M8–M10, giám sát, thử phục hồi và ML Insights nếu đạt |
| v0.3.0 · AI Harness | Giải thích kết quả nào có đủ bằng chứng? | [Harness](../docs/ai_ml_harness.md) chỉ đọc dự báo đã duyệt. Có thể nghiên cứu hỏi đáp dữ liệu ngay cả khi ML dừng ở báo cáo |

Giai đoạn đầu chỉ nghiên cứu BTC. Xếp hạng nhiều mã, DeFi và quyền chọn cần thử nghiệm riêng. Giữ nguyên điểm Ranking, Radar và lịch Airflow. Không đặt lệnh tự động.

## Kiến trúc và nơi chạy

```mermaid
flowchart TD
    A["Bản sao có phiên bản và manifest"] --> B["DuckDB · kiểm dữ liệu tại T"]
    B --> C["Parquet · đặc trưng và nhãn tách riêng"]
    C --> D["Local hoặc Colab Pro · huấn luyện cuốn chiếu"]
    D --> E["MLflow local · lần chạy và báo cáo"]
    E --> F{"Đạt tiêu chí và được duyệt?"}
    F -->|Chưa| G["Lưu kết quả và nguyên nhân"]
    F -->|Có| H["Registry · phiên bản đã duyệt"]
    H --> I["Dự báo thử theo lô trên máy nghiên cứu"]
    I --> J["Kiểm sai số, tài nguyên và phục hồi"]
    J -->|Đạt| K["Serving riêng cho dự báo · ML Insights"]
```

| Nơi chạy | Công cụ và trách nhiệm |
|---|---|
| Máy nghiên cứu | Python, DuckDB, Parquet, scikit-learn và MLflow local. Tách môi trường ML khỏi image Airflow và web. Khóa phiên bản thư viện, lưu seed và Git SHA |
| Colab Pro tùy chọn | Chạy cùng mã Python và cấu hình đã thử local. Chỉ chuyển tập nghiên cứu được phép, kiểm checksum trước khi chạy. Xuất dự báo, cấu hình, metrics và artifact về máy để lưu vào MLflow trước khi phiên kết thúc. Giữ khóa AWS và quyền ghi production ngoài notebook |
| GitHub Actions | Chạy fixture nhỏ, kiểm khóa, thời gian, tính tái lập và schema dự báo. Không phụ thuộc Colab hay dữ liệu production |
| AWS Lightsail 4 GB, 2 vCPU | Duy trì batch và web. Chỉ cân nhắc suy luận theo lô sau khi đo theo [ngân sách VM](../docs/deployment.md#research-budget). Training và MLflow ở ngoài VM |

Baseline dùng CPU. Chỉ thử LightGBM hoặc XGBoost khi có đủ mẫu và dữ liệu validation cho thấy cần mô hình phi tuyến. Chưa cần GPU, Feast, Kafka cho dự báo hoặc dịch vụ suy luận thường trực.

## Thí nghiệm đầu tiên · BTC-24H-01

### Hợp đồng dữ liệu

- Một dòng cho mỗi `(venue, symbol, decision_at_utc, feature_version)`. Đề xuất một quyết định mỗi ngày lúc 01:15 UTC, độ trễ giả định 5 phút. Chốt cấu hình trước khi xem kết quả.
- Dùng nến 1H đã đóng và dữ liệu đã khả dụng tại T. Lưu riêng thời gian sự kiện, nạp, công bố và phiên bản nguồn. Với mỗi khóa, chọn bản mới nhất có thể đọc tại T. Nếu thiếu bằng chứng thời điểm công bố, tách mẫu đó khỏi đánh giá chính.
- Đối chiếu [feature_orderflow_1h](../dbt/models/gold/feature_orderflow_1h.sql) với nến gốc. Bảng có khóa symbol và bar_ts, dùng danh mục hiện hành. Khi mở rộng phải lấy danh mục có hiệu lực tại T, gồm mã đã rời danh mục.
- **Tập A** gồm lợi suất 1/4/24 giờ, biến động 24 giờ và khối lượng quy đổi USDT. **Tập B** thêm tỷ lệ tổng giá trị mua chủ động trên tổng giá trị giao dịch 24 giờ, cùng đơn vị. Mẫu số bằng 0 hoặc cửa sổ thiếu nến cho giá trị thiếu. So A và B trên cùng các ngày hợp lệ, báo riêng số ngày mất do thêm B.
- **Nhãn** bằng giá mở cửa đúng 24 giờ sau điểm vào chia cho giá mở cửa tại điểm vào rồi trừ 1. Điểm vào là đầu nến đầu tiên sau T cộng độ trễ. Thiếu một đầu thì loại và ghi lý do. Chỉ đưa nhãn vào train khi cả hai giá đã khả dụng.

**Ví dụ giả lập** · Quyết định ngày 10/01 lúc 01:15 UTC chỉ dùng nến đóng đến 01:00 đã công bố. Giá mở lúc 02:00 là 100 và lúc 02:00 ngày 11/01 là 102, nên nhãn là 0,02. Một bản sửa đến lúc 03:00 ngày 10/01 không được thay đổi đầu vào của dự báo lúc 01:15. Nếu train lại lúc 01:15 ngày 11/01, nhãn này vẫn chưa đủ điều kiện.

### Đánh giá và quyết định phát hành

1. Đóng băng manifest, khóa, múi giờ, công thức và cửa sổ. Đếm số ngày hợp lệ sau khi trừ thời gian khởi tạo đặc trưng và chờ nhãn. Báo riêng thiếu nến, trễ, trùng, thiếu phiên bản và thiếu nhãn.
2. Đề xuất tối thiểu 180 ngày train ban đầu, 3 kỳ validation liên tiếp × 30 ngày và 60 ngày test cuối giữ kín. Mở rộng train theo thời gian, loại nhãn chưa khả dụng tại từng ranh giới. Fit chuẩn hóa, xử lý thiếu và chọn tham số chỉ trong phần dữ liệu được phép. Nếu thiếu lịch sử, tiếp tục tích lũy và chỉ chạy thử kỹ thuật.
3. So dự báo 0, momentum 24 giờ, hồi quy tuyến tính và Ridge. Chọn đối chứng tốt nhất trên validation giữa dự báo 0, momentum và các mô hình A. So thêm cùng thuật toán A và B để tách tác dụng của dòng tiền. Dùng MLflow từ lần train đầu.
4. **Tiêu chí đề xuất cần chốt trước khi mở test** · MAE là trung bình trị tuyệt đối của sai số lợi suất. Ứng viên B phải thắng A cùng thuật toán ở ít nhất 2/3 kỳ validation, giảm MAE trên test ít nhất 5% so với đối chứng đã chọn và tốt hơn A trên test. Nếu MAE đối chứng bằng 0 thì dừng. Báo thêm MAE từng kỳ, khoảng bất định theo khối thời gian, độ phủ và tỷ lệ đúng chiều. Khi bằng chứng chưa rõ, giữ ở nghiên cứu.
5. Chỉ mở test cuối một lần cho cấu hình đã khóa. Sau khi xem test, mọi thay đổi lựa chọn cần giai đoạn kiểm chứng mới. Rank IC dành cho xếp hạng nhiều mã. Chỉ đánh giá lợi nhuận khi có quy tắc danh mục, phí và trượt giá riêng.

## Kế hoạch triển khai và nghiệm thu

Các đường dẫn dưới đây là vị trí đề xuất khi viết code. Lưu dữ liệu và model ngoài Git.

| Mốc | Việc và vị trí dự kiến | Bằng chứng bắt buộc |
|---|---|---|
| M1 | Xuất tập nghiên cứu bằng `src/ml/dataset.py` | Manifest ghi nguồn, cutoff, phiên bản, checksum, số khóa và mẫu bị loại. Chạy lại từ cùng bản sao cho cùng kết quả |
| M2 | Dựng nhãn tại `src/ml/labels.py` | Ví dụ 100 → 102 cho 2%, thiếu nến cuối không lấy giá gần nhất |
| M3 | Kiểm độc lập trong `tests/ml/` | Tính tay một ngày, thử sửa muộn, trùng khóa và dữ liệu đến trễ. Một ca nhìn thấy tương lai chặn train |
| M4–M5 | Train bằng `src/ml/train.py`, theo dõi MLflow | Local tái lập được một lượt chạy từ cấu hình và manifest, đối chiếu dự báo Colab nếu dùng |
| M6 | Đánh giá tại `src/ml/evaluate.py` | Báo cáo từng kỳ, đối chứng, kiểm ranh giới và quyết định đạt hoặc dừng, kể cả khi kết quả âm |
| M7 | Duyệt ứng viên trong MLflow Registry | Gắn phiên bản schema, checksum, run ID, giới hạn sử dụng, người duyệt và bản có thể phục hồi |
| M8 | Chạy thử bằng `src/ml/predict.py` | Chạy lại cùng đầu vào không nhân đôi dự báo. Đo sai số khi nhãn đã khả dụng |
| M9 | Giám sát và diễn tập lỗi | Thử nguồn cũ, sai schema, model lỗi, sai số tăng. Đo RAM, CPU, thời gian và ảnh hưởng Hourly/Daily. Quay về bản đã duyệt hoặc tắt khi chưa có bản cũ |
| M10 | API chỉ đọc và ML Insights | Đối soát web với dự báo gốc. Tắt ML vẫn xem được dashboard và dữ liệu thị trường |

## Người dùng sẽ thấy gì?

Ví dụ minh họa một kết quả thử, chưa phải dự báo thật.

| Trường | Giá trị ví dụ |
|---|---|
| Tài sản và thời điểm quyết định | Binance BTC/USDT · 10/01 01:15 UTC |
| Cửa sổ mục tiêu | 10/01 02:00 → 11/01 02:00 UTC |
| Lợi suất dự báo | +0,8% |
| Mô hình và dữ liệu | Ridge B v1 · manifest ds-001 · feature v1 · run r-001 |
| Trạng thái ban đầu | Chạy thử, đang chờ nhãn |
| Khi nhãn khả dụng | Thực tế +2,0%, sai số tuyệt đối 1,2 điểm phần trăm |

Khóa lưu dự báo gồm sàn, mã, T, horizon, phiên bản model và manifest. Giữ riêng thời điểm tạo dự báo để phân biệt chạy đúng lịch với tái dựng quá khứ. Web chỉ hiển thị bản đã duyệt, kèm độ mới và MAE ngoài mẫu so với đối chứng.

## Việc đầu tiên khi bắt đầu

- [ ] Kiểm tra các điều kiện vận hành và Q1–Q8 trong [roadmap](../tasks/roadmap.md). Xác nhận nguồn được phép dùng và khả năng dựng lại dữ liệu tại T.
- [x] Đối soát độ phủ BTC/USDT 1H cho giá, khối lượng và lượng mua chủ động trong [archive 2024–2026](../docs/reports/v004-btc-readiness.md). 1.094 ngày đủ mẫu hồi cứu, hai ngày biên bị loại. Chưa có lịch sử công bố tương ứng.
- [ ] Chọn một ngày mẫu, tính tay A, B và nhãn, rồi thử đưa vào một bản sửa muộn. Đối chiếu kết quả trước và sau.
- [ ] Chốt giờ quyết định, lịch chia tập và ngưỡng MAE trong cấu hình thí nghiệm. Chỉ bắt đầu train khi M1–M3 đạt và có đủ ngày hợp lệ.

<a id="history"></a>
## 1. Kiểm kê lịch sử và xác định dữ liệu được phép dùng

### 1.1. Bản đồ nguồn

| Nguồn hiện có | Trường cần lấy | Cách dùng và giới hạn |
|---|---|---|
| [Silver OHLCV 1H](../dbt/models/silver/stg_ohlcv_1h.sql) | `venue, symbol, interval, bar_ts, close_time, open, close, quote_asset_volume, taker_buy_quote_vol` | Lọc Binance, BTC/USDT, 1H bằng mã trong cấu hình nguồn. Khóa nến gồm sàn, mã, khung và giờ mở. Giá theo USDT/BTC, hai cột giá trị giao dịch theo USDT |
| Cùng bảng Silver | `_ingested_at, _run_id, _body_sha256, _raw_file` | Tra lần nhận và nội dung gốc. Silver có thể nhận bản mới hơn cho cùng khóa. Muốn tái dựng bản cũ phải còn bằng chứng phiên bản tương ứng |
| [Gold Order Flow](../dbt/models/gold/feature_orderflow_1h.sql) | `is_missing, taker_buy_ratio, net_taker_flow_usd, vol_zscore_24h` | Đối chiếu tính toán. Gold cho phép z-score với 12 nến hợp lệ, còn thí nghiệm này cần đủ cửa sổ. Không dùng z-score để suy ra độ phủ |
| [Sự kiện ingestion](../sql/state/003_ingestion_task_tracking.sql) | `run_id, attempt_no, status, window_start_utc, window_end_utc` | Liên kết sự cố với nguồn và lần thử qua bản xuất được cấp quyền. Task thành công chưa chứng minh người đọc đã nhận release |
| Manifest, phiên bản Raw và bằng chứng công bố | Khóa nguồn, checksum, phiên bản, thời điểm có thể đọc | Dựng lịch sử tại T bằng bản sao được phép. Nếu reader Serving thiếu dữ liệu, ghi nhận thiếu và yêu cầu bản xuất phù hợp |

### 1.2. Kiểm tra từng quyết định

1. Sinh lịch UTC liên tục từ ngày đầu đến ngày cuối yêu cầu, kể cả ngày mất toàn bộ dữ liệu. Mỗi ngày có một T. Dùng lịch làm mẫu số khi báo độ phủ.
2. Với từng T, xác định giờ đóng gần nhất theo lịch. Nếu nến đó chưa sẵn sàng, ghi trễ. Không dịch T theo lúc pipeline chạy xong.
3. Lọc phiên bản đã đóng và đã khả dụng trước hoặc tại T. Với đường đọc qua Serving, thời điểm khả dụng là lúc release chứa đúng phiên bản trở thành bản đọc được. Với bản dựng ngoại tuyến, ghi nguồn bằng chứng tương đương và thời gian xử lý. Không lấy giờ mở nến làm giờ có dữ liệu.
4. Chọn phiên bản mới nhất đủ điều kiện cho từng khóa. Nếu cùng thời điểm có hai giá trị xung đột và không xác định được thứ tự, cách ly mẫu. Tính đặc trưng sau bước chọn phiên bản.
5. Ghi kết quả theo ngày vào `coverage.parquet` gồm T, số nến kỳ vọng/thực nhận, số nến có flow, phiên bản nguồn, độ trễ, trạng thái A, B, nhãn và lý do loại. Một ngày có thể mắc nhiều lỗi. Báo tổng ngày loại theo khóa T duy nhất.

| Trạng thái đề xuất | Ví dụ | Đưa vào đánh giá chính? |
|---|---|---|
| `eligible` | Đủ nến, đủ bằng chứng tại T và nhãn đã chín | Có |
| `pending_label` | Có thể dự báo hôm nay, chưa có giá ngày mai | Chỉ dự báo, chưa chấm điểm |
| `missing_bar` | Thiếu một nến giữa cửa sổ | Không |
| `late_input` | Nến đóng lúc 01:00 nhưng đến 01:18 mới công bố | Không cho T lúc 01:15 |
| `flow_unavailable` | Giá đầy đủ, thiếu taker hoặc tổng volume bằng 0 | Có thể nghiên cứu A riêng, loại khỏi so sánh A/B |
| `history_unverified` | Nến cũ được backfill hôm nay, thiếu bản ghi có sẵn tại T | Chỉ dùng để thử kỹ thuật hoặc nghiên cứu hồi cứu có nhãn riêng |

**Nếu thiếu lịch sử** · Tách báo cáo hồi cứu và báo cáo có bằng chứng tại T. Dùng dữ liệu hồi cứu để kiểm công thức và tốc độ. Bắt đầu lưu manifest cho mỗi quyết định mới. Có thể rút ngắn cửa sổ để thử code, nhưng phải giữ nguyên tiêu chí xét phát hành đã đăng ký. Không tăng số mẫu bằng cách chuyển sang quyết định mỗi giờ rồi coi các nhãn 24 giờ là độc lập.

<a id="features"></a>
## 2. Từ nến 1H đến một dòng đặc trưng

Gọi C₀ là giá đóng tại 01:00 UTC, C₋ₖ là giá đóng đúng k giờ trước. Với T lúc 01:15, nến cuối mở lúc 00:00 và đóng lúc 01:00. Cần **25 giá đóng liên tiếp** để tính 24 lợi suất 1H. Cửa sổ khối lượng chỉ lấy 24 nến cuối.

| Biến | Công thức | Kiểm tra bắt buộc |
|---|---|---|
| `ret_1h, ret_4h, ret_24h` | C₀ / C₋ₖ − 1 với k thuộc 1, 4, 24 | Mẫu số dương, hai biên đúng giờ, đơn vị thập phân |
| `volatility_24h` | Độ lệch chuẩn mẫu của 24 lợi suất 1H, chưa quy đổi năm | Giá không đổi cho kết quả 0. Thiếu nến cho NULL |
| `quote_volume_24h` | Tổng `quote_asset_volume` của 24 nến | Không âm, không cộng volume tính bằng BTC vào USDT |
| `taker_buy_share_24h` | Tổng `taker_buy_quote_vol` chia tổng `quote_asset_volume` | Từng nến có lượng mua từ 0 đến tổng giao dịch. Tỷ lệ thuộc [0,1], không điền 0 cho NULL |
| `target_return_24h` | Giá mở tại giờ ra / giá mở tại giờ vào − 1 | Lưu riêng với giờ vào, giờ ra và `label_available_at`. Loại khỏi danh sách đầu vào |

**Ca kiểm tính tay** · Hai nến có tổng giao dịch lần lượt 100 và 900 USDT, lượng mua chủ động 80 và 360 USDT. Tỷ lệ gộp bằng 440/1.000 = 44%. Trung bình hai tỷ lệ giờ cho 60%, làm sai trọng số. Fixture này kiểm riêng công thức gộp. Bài kiểm toàn cửa sổ vẫn phải có đủ 24 nến.

**Ca kiểm sửa muộn** · Lưu hai bản cùng khóa, bản đầu công bố lúc 01:08 với giá đóng 100, bản sửa lúc 03:00 với giá 102. Dựng lại T = 01:15 phải trả 100 dù chạy lại sau 03:00. Một quyết định sau 03:00 được thấy bản sửa nếu nến còn trong cửa sổ. Lưu cả hai checksum để giải thích khác biệt.

### Mở rộng sau BTC

| Phạm vi | Câu hỏi tiếp theo | Điều kiện mở |
|---|---|---|
| ETH/USDT | Kết quả BTC có lặp lại trên tài sản khác? | Giữ công thức và ngưỡng đã khóa, báo riêng theo mã |
| Danh mục nhiều mã | Mô hình có xếp hạng được lợi suất tương đối? | Danh mục đúng từng ngày, giữ mã đã rời sàn, chia thời gian đồng bộ và đánh giá Rank IC theo ngày |
| DeFi | TVL và phí có thêm thông tin sau khi kiểm soát giá? | Có snapshot thực thu đủ dài theo mã, tách lịch sử dựng lại, xác định độ trễ công bố |
| Deribit | Biến động hàm ý có giúp dự báo rủi ro? | Có lịch sử theo kỳ hạn, strike, loại quyền chọn và giờ snapshot. Đăng ký bài toán biến động riêng |

<a id="folds"></a>
## 3. Thiết kế phép thử và cách đọc kết quả

### 3.1. Ví dụ lịch chia dữ liệu

D1 là ngày quyết định hợp lệ đầu tiên sau khi tích lũy đủ nến. Ví dụ này giả sử không thiếu ngày và nhãn luôn khả dụng trước quyết định cách hai ngày. Tại 01:15 ngày D182, nhãn D181 chưa kết thúc vì giá ra của nó nằm ở 02:00 ngày D182.

| Lượt | Train có nhãn đã khả dụng | Ngày sát biên chưa dùng để train | Đánh giá |
|---|---|---|---|
| Validation 1 | D1–D180 | D181 | D182–D211 |
| Validation 2 | D1–D210 | D211 | D212–D241 |
| Validation 3 | D1–D240 | D241 | D242–D271 |
| Test cuối | D1–D271 | D272 | D273–D332 |

Khóa lựa chọn sau khi nhãn D271 đã khả dụng và trước khi xem test. Giữ nguyên model trong từng kỳ. Khi chấm D332, cần chờ cả giá ra ngày D333 và bằng chứng giá đó đã sẵn sàng. Với dữ liệu thật, lọc bằng `label_available_at < fit_at` cho từng hàng. Nếu cần, mở rộng lịch thu thập trước khi đóng băng tập test. Không dồn các ngày rời rạc thành chuỗi liên tục.

### 3.2. Ma trận model tối thiểu

| Mã | Đầu vào | Cách dự báo | Mục đích |
|---|---|---|---|
| Z | Không dùng feature | Luôn dự báo 0 | Đo mức khó của bài toán |
| MOM | Lợi suất 24 giờ vừa qua | Lặp lại lợi suất 24 giờ | So với quy tắc đơn giản |
| LIN-A / LIN-B | A / B | Hồi quy tuyến tính có hệ số chặn | Đo đóng góp của flow |
| RIDGE-A / RIDGE-B | A / B | Chuẩn hóa trên train rồi Ridge, thử alpha 0,1 / 1 / 10 | Đo độ ổn định khi các biến tương quan |

Giữ cùng ngày, nhãn và trọng số cho mọi hàng. So A/B cùng alpha để kiểm tác dụng của flow. Dùng MAE gộp trên các dự báo validation ngoài mẫu để chọn đối chứng và ứng viên. Nếu hòa, chọn mô hình ít biến hơn. Ghi lại cả lần chạy thua. Chỉ mở rộng sang mô hình cây trong thí nghiệm mới có lý do và ngân sách riêng.

### 3.3. Đọc một báo cáo giả lập

| Chỉ số | Ví dụ | Cách diễn giải |
|---|---:|---|
| MAE đối chứng tốt nhất | 0,0200 | Sai số tuyệt đối trung bình 2 điểm phần trăm |
| MAE Ridge A | 0,0205 | So cùng thuật toán với B |
| MAE Ridge B | 0,0188 | Sai số tuyệt đối trung bình 1,88 điểm phần trăm |
| Cải thiện tương đối so đối chứng | 6% | (0,0200 − 0,0188) / 0,0200 |
| Số kỳ B thắng A | 2/3 | Đạt ngưỡng ổn định đề xuất |

Mức giảm tuyệt đối là 0,12 điểm phần trăm. Không diễn giải 6% thành lợi nhuận danh mục. Tính chênh lệch sai số tuyệt đối theo cặp cùng ngày. Đề xuất lấy mẫu lại theo khối 7 ngày với seed cố định, 2.000 lần, báo khoảng 95% và thử độ nhạy với khối 3 ngày. Chốt phương pháp trước khi mở test. Nếu khoảng còn chứa 0, giữ kết luận “chưa rõ” và tích lũy thêm kỳ mới. Với 60 ngày test, số khối độc lập có thể rất ít.

<a id="training"></a>
## 4. Quy trình thực nghiệm local và Colab Pro

**Lượt đầu chạy local bằng CPU.** Với vài trăm ngày và sáu biến, ưu tiên kiểm lại phép tính. Dùng Colab Pro khi cần lặp nhiều cấu hình, mở rộng danh mục hoặc kiểm tra khả năng tái lập trên máy khác.

| Bước | Local | Colab Pro |
|---|---|---|
| Chuẩn bị | Khóa Git SHA và dependencies ML. Xuất gói Parquet tối thiểu cùng cấu hình, manifest và checksum | Mở runtime sạch, dùng cùng phiên bản Python và bộ thư viện. Kiểm checksum trước khi đọc |
| Kiểm tra | Chạy fixture M1–M3, tạo danh sách khóa từng fold. Giữ test cuối ở local trong giai đoạn chọn model | Chạy lại fixture và kiểm số hàng theo fold. Dừng nếu khác |
| Train | Ghi lần chạy vào MLflow local | Gọi cùng module Python từ notebook. Lưu kết quả sau từng fold vào vùng riêng được phép để có thể tiếp tục khi mất phiên |
| So sánh | Nhập kết quả và đối chiếu từng dự báo, thời gian, RAM, môi trường | Xuất cấu hình, dự báo, metrics và log tổng hợp. Không mở MLflow local ra Internet |
| Duyệt | Tái lập ứng viên từ code đã duyệt, kiểm schema và tập test cuối, ghi quyết định | Không giữ quyền phát hành hoặc thông tin đăng nhập production |

Notebook dự kiến gồm sáu phần có thể chạy từ đầu đến cuối theo thứ tự **môi trường → xác thực gói → kiểm dữ liệu → train từng fold → tổng hợp → xuất kết quả**. Logic tính feature, chia thời gian và chấm điểm nằm trong module dùng chung. Khi nối lại phiên, chỉ bỏ qua fold đã có đủ file, checksum và cấu hình trùng khớp.

<a id="artifacts"></a>
## 5. Hồ sơ thực nghiệm và khả năng tái lập

Mỗi lần chạy có một thư mục riêng ngoài Git. MLflow gắn mã lần chạy với các tệp bên dưới. Đổi quy tắc chọn mẫu hoặc công thức nhãn phải tạo phiên bản mới.

| Tệp đề xuất | Nội dung tối thiểu |
|---|---|
| `manifest.json` | Dataset ID, phiên bản nguồn, hash từng file, biên UTC, số dòng, phiên bản feature và label |
| `coverage.parquet` | Một hàng mỗi T, số nến, trễ, trạng thái và lý do loại |
| `features.parquet` | Khóa quyết định, giá trị A/B, thời điểm khả dụng muộn nhất, mã phiên bản đầu vào |
| `labels.parquet` | Khóa quyết định, giá và giờ hai đầu, thời điểm nhãn khả dụng, trạng thái và giá trị nhãn |
| `splits.json` | Mốc fit, biên từng tập, số ngày bị loại tại biên và hash danh sách khóa |
| `run.json` | Git SHA, môi trường, seed, tham số, danh sách cột theo thứ tự, máy chạy, thời gian và RAM đỉnh |
| `predictions.parquet` | Một hàng cho mỗi run, fold, model và khóa quyết định. Ghi dự báo trước khi ghép nhãn để chấm |
| `evaluation.json` | Metrics theo kỳ, độ phủ, chênh lệch theo cặp, bất định, kết luận và lý do |
| `model_card.md` | Phạm vi, dữ liệu loại, điểm yếu, giới hạn dùng, quyết định duyệt, người duyệt và bản phục hồi |

**Bài thử tái lập** · Từ môi trường sạch, tải đúng manifest và Git SHA, chạy lại một fold. Khóa và trạng thái loại phải trùng tuyệt đối. Đề xuất sai lệch tối đa 10⁻⁸ trên giá trị dự báo dạng thập phân với baseline CPU. Nếu vượt, so phiên bản thư viện, thứ tự cột và cách chuẩn hóa trước khi xét duyệt. Chỉ nạp model từ nguồn tin cậy đã xác minh.

<a id="publication"></a>
## 6. Khi nào người đọc thấy dự báo mới?

1. **Nghiên cứu** · MLflow lưu mọi lần thử. Người dùng web chưa thấy kết quả.
2. **Chạy song song** · Sau M7, bản đã duyệt tạo dự báo thử theo lô trên máy nghiên cứu. Đề xuất theo dõi ít nhất 30 quyết định có nhãn đã chín. So với đối chứng trên đúng các ngày đó và giải trình mọi kỳ mất.
3. **Kiểm tra trước công bố** · Đối chiếu phiên bản model, schema, checksum, tuổi dữ liệu, số khóa và giá trị hữu hạn. Dự báo tạo sau giờ vào được đánh dấu trễ và chỉ dùng để điều tra. Không công bố lại dự báo hồi cứu như dự báo trực tiếp.
4. **Công bố** · Chỉ sau khi duyệt M9, ghi lô vào vùng riêng, kiểm lại rồi đổi con trỏ đọc trong một giao dịch. Gửi cùng mã release dự báo và release nguồn đến web. Cache dùng cả hai phiên bản. Nếu ghi lỗi, người đọc tiếp tục thấy bản hợp lệ trước đó trong hạn dùng.
5. **Hết hạn** · Khi quá giờ kết thúc dự báo hoặc đầu vào mất hiệu lực, ẩn số dự báo hiện hành. Hiển thị lý do và thời điểm tốt gần nhất. Dự báo cũ chỉ còn trong lịch sử.
6. **Chấm điểm** · Khi nhãn sẵn sàng, nối dự báo đã lưu với nhãn theo khóa, ghi thời điểm chấm và phiên bản nhãn. Nếu nguồn sửa, tạo phiên bản đánh giá mới, giữ nguyên dự báo ban đầu.

### Chính sách giám sát đề xuất cho M8–M10

| Tín hiệu | Hành động | Khi cho chạy lại |
|---|---|---|
| Sai schema, sai hash, trùng khóa hoặc NaN | Chặn lô, lưu nguyên nhân, không đổi con trỏ | Fixture và kiểm lại cả lô đều đạt |
| Nguồn trễ, thiếu cửa sổ hoặc lỡ giờ vào | Bỏ kỳ, ghi lý do, giữ web thị trường hoạt động | Kỳ tiếp theo có đủ dữ liệu đúng hạn |
| Phân phối input thay đổi | So cửa sổ 30 ngày với train, kiểm đơn vị và nguồn, mở điều tra | Có báo cáo nguyên nhân. Không tự train lại chỉ vì drift |
| MAE 30 nhãn gần nhất kém đối chứng | Cảnh báo khi đủ 30 nhãn. Đề xuất tạm ẩn nếu kém trên 10% trong hai cửa sổ 30 ngày không chồng lấn | Duyệt lại hoặc trở về phiên bản tương thích đã kiểm chứng |
| Thiếu RAM, OOM hoặc ảnh hưởng DAG | Dừng tác vụ ML, giữ batch chính. So RAM đỉnh, CPU, p95 API, thời gian DAG trước và sau | Thử lại trên bản sao 4 GB, 2 vCPU và đạt ngân sách vận hành |

**Diễn tập phục hồi** · Tạo bản thử có schema sai rồi xác nhận API vẫn trả release trước. Thử tình huống model cũ cũng không tương thích, web phải ẩn dự báo trong khi các trang Overview, Ranking và Radar vẫn hoạt động. Ghi thời gian phát hiện, phục hồi và bằng chứng không có khóa trùng.

<a id="delivery"></a>
## 7. Thứ tự bàn giao

| Đợt | Phạm vi thay đổi dự kiến | Kiểm thử trước khi chuyển bước |
|---|---|---|
| 1 · Bằng chứng dữ liệu | `config/ml/btc_24h.yaml`, `src/ml/coverage.py`, báo cáo độ phủ | Lịch mất cả ngày, bản đến muộn, nguồn backfill, hai bản cùng khóa. Kết luận đủ hoặc thiếu bao nhiêu ngày |
| 2 · Dataset | `src/ml/dataset.py`, `features.py`, `labels.py`, fixture số học | Đủ 25 giá đóng, tỷ lệ 44%, mẫu số 0, nhãn qua ngày, sửa muộn, chạy lại cho cùng khóa |
| 3 · Đánh giá | `src/ml/splits.py`, `train.py`, `evaluate.py`, môi trường ML riêng | Tách nhãn sát biên, scaler chỉ fit train, cùng khóa A/B, test cuối ở ngoài vòng chọn tham số |
| 4 · Tái lập | Notebook Colab, MLflow, bộ nhập kết quả, model card | Mất phiên giữa fold, sai hash, tái lập baseline và báo cáo cả kết quả âm |
| 5 · Chạy thử | `src/ml/predict.py`, lưu dự báo và chấm điểm tách biệt | Retry không nhân đôi, nhãn chưa sẵn sàng, đầu vào cũ và model không tương thích |
| 6 · Tích hợp có điều kiện | Hợp đồng Serving, API đọc, ML Insights, giám sát và runbook | Công bố nguyên tử, cache đổi phiên bản, rollback, web hoạt động khi tắt ML |

**Điểm dừng của đợt 1** là một bảng trả lời được bốn câu hỏi. Khoảng lịch sử nào có thể kiểm chứng? Có bao nhiêu ngày A và B cùng hợp lệ? Mất bao nhiêu ngày vì từng nguyên nhân? Có thể khóa lịch đánh giá mà vẫn giữ test cuối độc lập hay chưa? Nếu chưa, ưu tiên sửa đường thu thập bằng chứng và ghi ngày đánh giá lại.
