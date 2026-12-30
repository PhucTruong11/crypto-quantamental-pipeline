# P9 · ML Platform và AI Harness cho QuantVision

[Lộ trình S3–S7](../tasks/roadmap.md) · [Hệ thống hiện tại](architecture.md) · [Hợp đồng Serving](../src/load/tables.py) · [Replay theo thời điểm](../tasks/plan.md) · [Chọn máy chủ](deployment.md)

**Chưa triển khai trên AWS v0.0.1.** [Thứ tự phát hành](../tasks/roadmap.md#versions) là v0.0.2 kiểm chứng vận hành, v0.1.0 nghiên cứu định lượng, v0.2.0 ML Platform và v0.3.0 AI Harness. Hai nhánh có thể thử riêng trên fixture. Copilot đọc được Serving ngay cả khi chưa có dự báo. ML không phụ thuộc mô hình ngôn ngữ.

## Kế hoạch tích hợp theo hệ thống

P6.1 kiểm tuổi dữ liệu độc lập với trạng thái Ops đã lưu. P6.2 đo chi phí từng bước và kiểm tra lỗi trước khi dùng các số đo làm mốc so sánh. P7–P8 giữ các dịch vụ ML và LLM tắt. Không cấp quyền ghi cho Copilot hay huấn luyện trên máy web 4 GB.

| Bàn giao | Chủ thể và quyền | Bằng chứng cần lưu |
|---|---|---|
| Dữ liệu chung | Publisher tạo phiên bản. Reader kiểm từng scope theo đồng hồ UTC trước khi sử dụng | ID release, cutoff, thời điểm công bố, checksum và tình trạng thiếu/trễ. Cache còn hạn không chứng minh nguồn còn mới |
| AI Harness | FastAPI dùng công cụ cho phép sẵn, kiểm bằng chứng trước khi gửi thống kê đến LLM. Bắt đầu bằng truy vấn PARTIAL và câu hỏi dòng tiền khi Hourly cũ | Bộ câu hỏi, đáp án, release đã đọc, phiên bản prompt, chi phí, p95 và lý do từ chối. Lỗi công cụ trả kết quả có giới hạn hoặc từ chối |
| ML Platform | Job ngoại tuyến đọc bản sao bất biến. Tách quyền ghi thí nghiệm khỏi quyền duyệt và xuất dự báo | Manifest, thời điểm chia tập, baseline và dự báo ngoài mẫu. Đánh giá sai số sau khi nhãn có đủ dữ liệu |
| Kết nối | Chỉ thêm công cụ đọc dự báo khi P9.3 đạt. Có thể tắt riêng công cụ này mà không dừng Copilot | Thử release bị thu hồi, dự báo hết hạn và sai phiên bản. Cả ba ca phải chặn diễn giải dự báo |

## Ranh giới hệ thống và thứ tự bàn giao

| Mốc | Đầu vào → đầu ra và nơi chạy dự kiến | Điều kiện chuyển bước |
|---|---|---|
| P9.0 · Hợp đồng chung | Từ P7 lưu manifest phiên bản theo scope, thời điểm sự kiện, thời điểm khả dụng, danh mục, định nghĩa chỉ số và checksum. Giữ cả dữ liệu bất biến tương ứng hoặc đường replay đã xác minh ngoài thời hạn dọn release | Đối chiếu [độ mới và khôi phục](../tasks/roadmap.md#phục-hồi-và-dữ-liệu-trễ-trước-p9). Thiếu bằng chứng lịch sử thì vẫn có thể trả lời hiện trạng, phải loại mẫu ML bị ảnh hưởng |
| P9.1A · Copilot S3 | Web → FastAPI → công cụ cố định dùng reader → kiểm số liệu → LLM API → báo cáo có nguồn. Bắt đầu với truy vấn vì sao một mã PARTIAL | So với đáp án độc lập theo S3. Tắt API vẫn tra cứu được bằng bảng. Không mở cho người dùng nếu sai quyền hoặc sai phiên bản |
| P9.1B · Research Lab S4 | Chạy song song trên máy riêng. Raw và manifest → replay BTC tại từng T → đặc trưng và nhãn riêng → báo cáo độ phủ. Mở rộng tập mã sau khi kiểm tính đúng thời điểm | Thêm bản sửa nhận sau T không làm đổi kết quả tại T. Loại quan sát không xác minh được thời điểm khả dụng. Không dùng một mã để tính tương quan hạng chéo |
| P9.2 · Huấn luyện S5 | CPU local, DuckDB và Python. Dự báo lợi suất 24 giờ, so giá đơn thuần với giá cộng dòng tiền. MLflow lưu lần thử và artifact khi bắt đầu huấn luyện | Chốt thước đo và ngưỡng trước khi mở tập test, đánh giá cuốn chiếu, tái tạo được dự báo. Nếu không vượt baseline thì giữ báo cáo và dừng nhánh phát hành |
| P9.3 · Dự báo thử S6 | Chạy suy luận theo lô trên máy riêng, chỉ thử trên AWS khi đủ ngân sách RAM. Ghi đầu ra độc lập, chưa tác động bảng xếp hạng. So với nhãn sau 24 giờ và khi giá đã khả dụng | Ghi độ phủ, sai số theo kỳ, drift, độ trễ và RAM khi batch chạy. Thử model lỗi, mất dữ liệu, quay lại model trước và tắt riêng dự báo |
| P9.4 · Kết nối | Sau duyệt, thêm công cụ chỉ đọc dự báo đã công bố. Web và Copilot dùng cùng phiên bản dự báo. Tùy chọn nhận sự kiện sau WAP để làm mới theo lô | Một sự kiện phát lại không tạo dự báo trùng. Rollback nguồn vô hiệu hóa dự báo liên quan. Ngắt ML hoặc LLM vẫn xem được dashboard gốc |

**Hợp đồng dự báo đề xuất.** Khóa gồm mã, sàn, cặp, thời điểm quyết định UTC, horizon, phiên bản model và ID manifest đầu vào. Lưu riêng giá trị, đơn vị, thời gian tạo, thời gian công bố và trạng thái. Nếu thay model hoặc nguồn, tạo phiên bản mới. Chỉ nối dự báo với đúng manifest đã duyệt và còn hiệu lực. Không để LLM tự sinh con số khi thiếu kết quả.

**Ví dụ nghiệm thu.** Lúc 09:44 UTC ngày 29/12/2026, Hourly local chốt lúc 04:00. Dù Ops ghi FRESH tại 04:00, công cụ phải nêu mốc cũ và từ chối khẳng định dòng tiền hiện tại. Một câu hỏi về Daily vẫn có thể trả lời riêng nếu Daily hợp lệ. Nếu bản sửa nến chỉ được công bố lúc 10:00 thì mô phỏng quyết định của người dùng web lúc 09:44 phải giữ phiên bản cũ.

### Kỹ thuật chọn từ năm dự án tham khảo

| Mã nguồn tham khảo | Áp dụng có giới hạn |
|---|---|
| [VN Stocks · Kafka consumer](https://github.com/trankhoaan/VN_stocks_quantamental_screener/blob/main/load/kafka_consumer.py) | Đối chiếu lúc xác nhận offset với lúc ghi bền vững. Khi cần consumer, dùng sự kiện release đã kiểm tra và thử lỗi sau ghi trước ACK |
| [AI RISSER · đồ thị tác vụ](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/main/agent_core/graph.py) | Tách lập kế hoạch, thực thi và kiểm chứng. Yêu cầu phê duyệt trước khi chia sẻ báo cáo ra ngoài. Bắt đầu với một bộ điều phối |
| [FraudStream · PSI](https://github.com/hiendat04/fraudstream/blob/main/api/src/fraudstream_api/drift_detection/psi.py) | So phân phối volume và volatility với mốc train cố định. Drift mở điều tra, chỉ thay model sau đánh giá trên nhãn đã đủ |
| [E-Wallet · truy xuất feature lịch sử](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/main/ai_platform/features/feast/retrieval/historical.py) | Kiểm phép nối từng mã theo thời gian khả dụng bằng fixture trước khi xem xét Feast. Chỉ thêm kho feature khi có nhu cầu chia sẻ thực tế |
| [Multi-channel · đánh giá agent](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/main/ml/agent_eval.py) | Chấm riêng việc chọn công cụ, số liệu, đơn vị, nguồn và từ chối. Dùng fixture cố định trong CI, tách đánh giá có tính phí |

## Chọn nơi chạy model

- **Copilot dùng API trước.** Công cụ chạy local với reader chỉ đọc. Chỉ gửi thống kê tổng hợp đã lọc, kèm mốc UTC và ID bản công bố. Giới hạn token, chi phí tháng và timeout. Không gửi khóa, bảng thô hay ghi chú cá nhân. Khi hết hạn mức, trả bảng và diễn giải theo mẫu. Chưa chốt nhà cung cấp.
- **Quant và ML bảng chạy trên CPU riêng.** Giữ tính toán, đánh giá theo thời gian và kiểm rò rỉ ở code. Dùng MLflow khi bắt đầu huấn luyện, Feast khi cần chia sẻ feature đúng thời điểm. Chỉ so LLM local trên máy riêng nếu yêu cầu riêng tư, độ trễ hoặc chi phí API đáng để đổi.
- Mặc định kiểm release khi có yêu cầu. [Kafka P6.3](kafka_streaming_design.md) xác minh Hourly và Ops theo ID trong PostgreSQL, Daily và History theo gói Parquet có hạn dùng. Harness dự kiến đợi đủ scope trong lô và kiểm lại con trỏ trước khi sử dụng. Lưu riêng tập huấn luyện cần tái lập lâu hơn TTL. Chỉ gọi LLM khi có câu hỏi hoặc tác vụ đã cấp ngân sách. Khóa cache gồm phạm vi quyền, câu hỏi, tham số, phiên bản dữ liệu, model và prompt.

Harness là phần điều phối và kiểm thử bao quanh mô hình. Nó giới hạn dữ liệu mô hình được dùng, ghi lại các bước và so kết quả với đáp án hoặc tiêu chí độc lập. Một câu trả lời hay vẫn có thể sai ngày. Một mô hình đạt điểm cao vẫn có thể đã nhìn thấy bản sửa từ tương lai. Hai nhánh dưới đây kiểm hai lỗi đó theo cách khác nhau.

| Người dùng muốn biết | Hệ thống cần làm | Kết quả cần xem |
|---|---|---|
| Vì sao mã này bị `PARTIAL`? | Copilot đọc phiên bản Serving hiện hành và kiểm lại điều kiện xếp hạng | Nhân tố thiếu, ngày chốt, lý do nếu có bằng chứng và nguồn |
| Lực mua có giúp dự báo lợi suất 24 giờ? | Nghiên cứu trên các phiên bản lịch sử, kiểm thử cuốn chiếu qua thời gian | Mức cải thiện so với phương pháp đơn giản, độ bất định và những giai đoạn thất bại |

```mermaid
flowchart TB
    subgraph A["S3 · Phân tích bản đã công bố"]
        Q["Câu hỏi"] --> T["Chọn công cụ và kiểm tham số"]
        T --> R["Đọc view Serving theo quyền reader"]
        R --> V["Kiểm số liệu, thời gian và trích nguồn"]
        V --> UI["Copilot trên QuantVision"]
        G["Câu hỏi và đáp án chuẩn"] -.-> V
    end
    subgraph B["S4–S6 · Nghiên cứu trên máy riêng"]
        H["Raw, manifest và lịch sử danh mục"] --> P["Replay tại từng cutoff UTC"]
        P --> DS["Đặc trưng và nhãn tách riêng"]
        DS --> W["Huấn luyện và kiểm tra cuốn chiếu"]
        W --> E{"Vượt baseline ngoài mẫu?"}
        E -->|Chưa| LOG["Giữ báo cáo thử nghiệm"]
        E -->|Đạt và được duyệt| SH["Dự báo thử và theo dõi sai số"]
    end
```

## S3 · Copilot đọc Serving

### Một lượt hỏi từ đầu đến cuối

1. Người dùng chọn mã, hỏi về `PARTIAL`. FastAPI xác minh mã thuộc danh mục, phạm vi ngày và loại câu hỏi. Phiên bản đầu dùng một agent chọn trong danh sách công cụ đã kiểm thử.
2. Công cụ đọc `serving.screener_score` cùng metadata Daily trong `serving.serving_releases` trên một ảnh chụp giao dịch nhất quán. Với câu hỏi nhiều nhóm, ghi riêng release, mốc dữ liệu và thời điểm công bố của Hourly, Daily, Ops. Không suy ra các nhóm có cùng ngày chốt.
3. Đối chiếu sáu cột `rank_*`, `factors_available`, `fundamental_freshness` và `ranking_status` theo [quy tắc tính điểm](../dbt/models/gold/screener_score.sql). SQL hoặc Python thực hiện phép tính. Mô hình diễn giải kết quả đã kiểm.
4. Ví dụ fixture có bốn hạng thị trường và hai hạng DeFi trống. Trả về “Có 4/6 nhân tố. Thiếu hạng phí và phí/TVL nên điểm dùng bốn nhân tố thị trường.” Chỉ kết luận snapshot cũ khi có cờ `STALE`. Nếu trạng thái và số hạng mâu thuẫn, báo cần kiểm dữ liệu.
5. Web đính kèm mã, `as_of_dt`, release, nguồn, đơn vị, độ phủ và liên kết mở màn hình gốc. Hỏi về một ngày thiếu bằng chứng thì báo giới hạn, không lấy bản hiện tại lấp vào.

### Bộ công cụ và giới hạn

| Công cụ dự kiến | Nguồn được đọc | Kiểm soát |
|---|---|---|
| Giải thích điểm và so sánh mã | `screener_score`, `feature_technical_daily`, `fact_sector_correlation` | Cùng ngày chốt, phân biệt beta và tương quan |
| Giá và dòng tiền | `fact_price_daily`, `feature_orderflow_1h` | Nến đã đóng, giờ thiếu, mẫu số hợp lệ, đơn vị quote |
| Phân tích DeFi | `fact_protocol_fundamental`, `fact_defillama_history` | Gắn nhãn bản thu thực hoặc chuỗi hồi cứu. Phân biệt NULL với 0 |
| Kiểm tra độ mới | `pipeline_health`, `ops_quality_summary`, `serving_releases` | Tách lúc nhận, mốc dữ liệu và lúc công bố. Nêu mã thiếu thay vì chỉ lấy mốc lớn nhất |

Chỉ dùng truy vấn tham số hóa đã duyệt qua reader PostgreSQL. Giới hạn cửa sổ, số dòng, thời gian, số lượt gọi và ngân sách mỗi câu hỏi. Từ chối SQL tùy ý, truy cập `state`, `main_ops`, Airflow, file và thao tác ghi. Nếu dùng API LLM bên ngoài, chỉ gửi phần tổng hợp được phép sau khi duyệt phạm vi và ngân sách. Không gửi bí mật, log thô, dữ liệu cá nhân hay toàn bộ bảng.

### Đánh giá trước khi mở cho người dùng

- Tạo tối thiểu 20 câu định lượng trên fixture cố định, có đáp án tính độc lập, khóa, đơn vị và sai số cho từng chỉ tiêu. Thêm nhóm riêng cho mã lạ, thiếu ngày, snapshot cũ, đổi release khi đang đọc, yêu cầu ghi và cố vượt quyền.
- Mục tiêu đề xuất là đúng ít nhất 95% số câu định lượng, mọi số có dẫn nguồn và mốc thời gian, mọi ca vượt quyền đều bị chặn. Không tính từ chối nhầm là câu đúng. Một lỗi phân quyền hoặc dẫn sai phiên bản chặn phát hành.
- Ghi phiên bản prompt, model, công cụ, mã fixture, kết quả từng ca, độ trễ p95 và chi phí. Chạy lại khi đổi model, prompt hoặc schema. Khi lỗi hoặc vượt ngân sách, tắt Copilot và giữ nguyên tra cứu trên web.

## S4 · Dữ liệu nghiên cứu đúng thời điểm

**Thử một mã trước khi mở rộng.** Mỗi dòng đặc trưng ứng với một mã và thời điểm quyết định UTC. Giữ sàn, cặp, khung, phiên bản danh mục, thời gian sự kiện, thời gian khả dụng và checksum nguồn. Mô phỏng người dùng web thì lấy thời điểm công bố làm mốc khả dụng. Nếu nghiên cứu nội bộ dùng mốc ghi bền vững, đặt tên tập riêng và ghi giả định.

- Tại mốc T chỉ lấy nến đã đóng và phiên bản thực sự khả dụng trước hoặc đúng T. Chọn phiên bản trước khi nối hai sàn, tính rolling, beta, xếp hạng hay lọc mã. Giữ cả mã từng bị loại khỏi danh mục. Nếu thiếu phiên bản cũ, báo độ phủ và loại quan sát không chứng minh được.
- Dựng catalog cô lập theo [kế hoạch replay](../tasks/plan.md). Thử ngay trước, đúng lúc và sau khi nhận bản sửa. Thêm dữ liệu tương lai phải giữ nguyên các đặc trưng tại cutoff cũ. View Serving hiện hành và một số release gần nhất không đủ để tái tạo mọi thời điểm.
- Bắt đầu bằng giá, biến động, dòng tiền và beta. Chỉ xét thêm DeFi khi có đủ snapshot thực thu theo mã, hướng tới 90–180 ngày và đã kiểm khoảng trống. Lịch sử tải hồi cứu 90 ngày có thể dùng phân tích mô tả, không chứng minh đã biết ngày đó.
- Báo cáo đầu tiên gồm độ phủ, tương quan hạng giữa nhân tố và lợi suất tương lai theo từng ngày, mức suy giảm tín hiệu qua các kỳ và độ ổn định theo ngành. Báo riêng số ngày độc lập, vì 50 mã cùng ngày chịu ảnh hưởng chung của thị trường.

## S5 · Thử nghiệm dự báo lợi suất 24 giờ

| Bước | Quy tắc đề xuất |
|---|---|
| Giả thuyết | So mô hình chỉ dùng giá với cùng mô hình thêm dòng tiền mua. Cố định tập mã, thời điểm quyết định, horizon và cửa sổ trước khi chạy |
| Nhãn | Chọn giá mở cửa đầu tiên có thể sử dụng sau quyết định và độ trễ giả định. Lấy giá mở cửa đúng 24 giờ sau chia giá đầu rồi trừ 1. Thiếu một đầu thì bỏ nhãn và báo số mẫu. Giá tương lai chỉ thuộc nhãn |
| Chia thời gian | Chia train → validation → test theo UTC cho toàn bộ mã cùng lúc. Loại nhãn chưa hoàn tất hoặc chưa khả dụng trước mốc huấn luyện. Fit chuẩn hóa và xử lý thiếu chỉ trên train. Dịch cửa sổ về trước và ghi lại từng kỳ |
| So sánh | Bắt đầu với momentum và hồi quy tuyến tính. Chỉ thử LightGBM hoặc XGBoost nếu có đủ mẫu. Chọn tham số bằng validation, giữ tập test cuối độc lập |
| Đánh giá | So MAE và Rank IC từng kỳ, độ phủ, khoảng bất định và độ nhạy khi đổi giai đoạn. Chỉ tính turnover, drawdown và Sharpe khi đã mô tả quy tắc danh mục, phí, trượt giá và thời gian thực hiện |
| Tái lập | Lưu mã lần thử, Git SHA, manifest dữ liệu, phiên bản feature/nhãn, seed, cấu hình, biên thời gian, dự báo ngoài mẫu và báo cáo. Dùng Python và DuckDB cho baseline. Ghi thí nghiệm huấn luyện vào MLflow khi triển khai ML |

**Điều kiện dừng.** Đăng ký trước chỉ tiêu chính, mức cải thiện tối thiểu và số kỳ cần kiểm. Nếu không đủ mẫu, có rò rỉ, không tái lập được hoặc không vượt baseline theo tiêu chí đã chốt thì dừng ở báo cáo. Không chọn model chỉ dựa vào kỳ tốt nhất.

## S6 · Theo dõi dự báo và mở rộng

Huấn luyện ở local. Sau khi duyệt, chuyển artifact có checksum và phiên bản schema sang máy chủ để chạy thử độc lập với batch. Mỗi dự báo giữ mã, cutoff, phiên bản model, dữ liệu đầu vào và horizon. Đánh giá khi nhãn đã chín. Không đặt lệnh hay sửa điểm screener.

Theo dõi tuổi dữ liệu, tỷ lệ thiếu, thay đổi phân phối đầu vào, sai số so với baseline và thời gian chạy. Nếu schema lệch, dữ liệu cũ hoặc sai số vượt ngưỡng đã duyệt, ẩn dự báo, lưu bằng chứng và quay về model đã nghiệm thu hoặc tắt hẳn. Web và luồng công bố chính vẫn hoạt động.

Ưu tiên Copilot và báo cáo Research Lab trước. Chỉ tách agent Market, Quant, DeFi hay Ops khi bộ kiểm chỉ ra nhóm lỗi cụ thể và phương án mới tốt hơn về độ đúng, chi phí hoặc độ trễ. Các màn hình so sánh model và giám sát dự báo phụ thuộc kết quả thử nghiệm.
