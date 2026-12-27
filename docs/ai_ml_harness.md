# AI/ML Harness cho QuantVision

[Lộ trình P3–P7](../tasks/roadmap.md) · [Hệ thống hiện tại](architecture.md) · [Hợp đồng Serving](../src/load/tables.py) · [Replay theo thời điểm](../tasks/plan.md) · [Chọn máy chủ](deployment.md)

**Trạng thái · kế hoạch sau PR #39.** Repo đã có dữ liệu, chỉ số và dashboard. Các công cụ AI, tập đánh giá và quy trình huấn luyện dưới đây là thiết kế đề xuất. Chưa có kết quả dự báo.

Harness là phần điều phối và kiểm thử bao quanh mô hình. Nó giới hạn dữ liệu mô hình được dùng, ghi lại các bước và so kết quả với đáp án hoặc tiêu chí độc lập. Một câu trả lời hay vẫn có thể sai ngày. Một mô hình đạt điểm cao vẫn có thể đã nhìn thấy bản sửa từ tương lai. Hai nhánh dưới đây kiểm hai lỗi đó theo cách khác nhau.

| Người dùng muốn biết | Hệ thống cần làm | Kết quả cần xem |
|---|---|---|
| Vì sao mã này bị `PARTIAL`? | Copilot đọc phiên bản Serving hiện hành và kiểm lại điều kiện xếp hạng | Nhân tố thiếu, ngày chốt, lý do nếu có bằng chứng và nguồn |
| Lực mua có giúp dự báo lợi suất 24 giờ? | Nghiên cứu trên các phiên bản lịch sử, kiểm thử cuốn chiếu qua thời gian | Mức cải thiện so với phương pháp đơn giản, độ bất định và những giai đoạn thất bại |

```mermaid
flowchart TB
    subgraph A["P3 · Phân tích bản đã công bố"]
        Q["Câu hỏi"] --> T["Chọn công cụ và kiểm tham số"]
        T --> R["Đọc view Serving theo quyền reader"]
        R --> V["Kiểm số liệu, thời gian và trích nguồn"]
        V --> UI["Copilot trên QuantVision"]
        G["Câu hỏi và đáp án chuẩn"] -.-> V
    end
    subgraph B["P4–P6 · Nghiên cứu trên máy riêng"]
        H["Raw, manifest và lịch sử danh mục"] --> P["Replay tại từng cutoff UTC"]
        P --> DS["Đặc trưng và nhãn tách riêng"]
        DS --> W["Huấn luyện và kiểm tra cuốn chiếu"]
        W --> E{"Vượt baseline ngoài mẫu?"}
        E -->|Chưa| LOG["Giữ báo cáo thử nghiệm"]
        E -->|Đạt và được duyệt| SH["Dự báo thử và theo dõi sai số"]
    end
```

## P3 · Copilot đọc Serving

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

## P4 · Dữ liệu nghiên cứu đúng thời điểm

**Thử một mã trước khi mở rộng.** Mỗi dòng đặc trưng ứng với một mã và thời điểm quyết định UTC. Giữ sàn, cặp, khung, phiên bản danh mục, thời gian sự kiện, thời gian khả dụng và checksum nguồn. Mô phỏng người dùng web thì lấy thời điểm công bố làm mốc khả dụng. Nếu nghiên cứu nội bộ dùng mốc ghi bền vững, đặt tên tập riêng và ghi giả định.

- Tại mốc T chỉ lấy nến đã đóng và phiên bản thực sự khả dụng trước hoặc đúng T. Chọn phiên bản trước khi nối hai sàn, tính rolling, beta, xếp hạng hay lọc mã. Giữ cả mã từng bị loại khỏi danh mục. Nếu thiếu phiên bản cũ, báo độ phủ và loại quan sát không chứng minh được.
- Dựng catalog cô lập theo [kế hoạch replay](../tasks/plan.md). Thử ngay trước, đúng lúc và sau khi nhận bản sửa. Thêm dữ liệu tương lai phải giữ nguyên các đặc trưng tại cutoff cũ. View Serving hiện hành và một số release gần nhất không đủ để tái tạo mọi thời điểm.
- Bắt đầu bằng giá, biến động, dòng tiền và beta. Chỉ xét thêm DeFi khi có đủ snapshot thực thu theo mã, hướng tới 90–180 ngày và đã kiểm khoảng trống. Lịch sử tải hồi cứu 90 ngày có thể dùng phân tích mô tả, không chứng minh đã biết ngày đó.
- Báo cáo đầu tiên gồm độ phủ, tương quan hạng giữa nhân tố và lợi suất tương lai theo từng ngày, mức suy giảm tín hiệu qua các kỳ và độ ổn định theo ngành. Báo riêng số ngày độc lập, vì 50 mã cùng ngày chịu ảnh hưởng chung của thị trường.

## P5 · Thử nghiệm dự báo lợi suất 24 giờ

| Bước | Quy tắc đề xuất |
|---|---|
| Giả thuyết | So mô hình chỉ dùng giá với cùng mô hình thêm dòng tiền mua. Cố định tập mã, thời điểm quyết định, horizon và cửa sổ trước khi chạy |
| Nhãn | Chọn giá mở cửa đầu tiên có thể sử dụng sau quyết định và độ trễ giả định. Lấy giá mở cửa đúng 24 giờ sau chia giá đầu rồi trừ 1. Thiếu một đầu thì bỏ nhãn và báo số mẫu. Giá tương lai chỉ thuộc nhãn |
| Chia thời gian | Chia train → validation → test theo UTC cho toàn bộ mã cùng lúc. Loại nhãn chưa hoàn tất hoặc chưa khả dụng trước mốc huấn luyện. Fit chuẩn hóa và xử lý thiếu chỉ trên train. Dịch cửa sổ về trước và ghi lại từng kỳ |
| So sánh | Bắt đầu với momentum và hồi quy tuyến tính. Chỉ thử LightGBM hoặc XGBoost nếu có đủ mẫu. Chọn tham số bằng validation, giữ tập test cuối độc lập |
| Đánh giá | So MAE và Rank IC từng kỳ, độ phủ, khoảng bất định và độ nhạy khi đổi giai đoạn. Chỉ tính turnover, drawdown và Sharpe khi đã mô tả quy tắc danh mục, phí, trượt giá và thời gian thực hiện |
| Tái lập | Lưu mã lần thử, Git SHA, manifest dữ liệu, phiên bản feature/nhãn, seed, cấu hình, biên thời gian, dự báo ngoài mẫu và báo cáo. Dùng Python, DuckDB và file trước. Cân nhắc MLflow khi nhiều thí nghiệm cần tra cứu |

**Điều kiện dừng.** Đăng ký trước chỉ tiêu chính, mức cải thiện tối thiểu và số kỳ cần kiểm. Nếu không đủ mẫu, có rò rỉ, không tái lập được hoặc không vượt baseline theo tiêu chí đã chốt thì dừng ở báo cáo. Không chọn model chỉ dựa vào kỳ tốt nhất.

## P6–P7 · Theo dõi dự báo và mở rộng

Huấn luyện ở local. Sau khi duyệt, chuyển artifact có checksum và phiên bản schema sang máy chủ để chạy thử độc lập với batch. Mỗi dự báo giữ mã, cutoff, phiên bản model, dữ liệu đầu vào và horizon. Đánh giá khi nhãn đã chín. Không đặt lệnh hay sửa điểm screener.

Theo dõi tuổi dữ liệu, tỷ lệ thiếu, thay đổi phân phối đầu vào, sai số so với baseline và thời gian chạy. Nếu schema lệch, dữ liệu cũ hoặc sai số vượt ngưỡng đã duyệt, ẩn dự báo, lưu bằng chứng và quay về model đã nghiệm thu hoặc tắt hẳn. Web và luồng công bố chính vẫn hoạt động.

Ưu tiên Copilot và báo cáo Research Lab trước. Chỉ tách agent Market, Quant, DeFi hay Ops khi bộ kiểm chỉ ra nhóm lỗi cụ thể và phương án mới tốt hơn về độ đúng, chi phí hoặc độ trễ. Các màn hình so sánh model và giám sát dự báo phụ thuộc kết quả thử nghiệm.
