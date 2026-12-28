# Stock_Prediction · Từ một cây nến đến toàn bộ hệ thống QuantVision

Giả sử lúc 09:05 UTC bạn mở QuantVision và thấy dòng tiền BTC của giờ vừa đóng là **+200 USDT**. Sau khi sàn sửa một trường dữ liệu, con số đúng là **+240 USDT**. Ai lấy lại nến cũ? Vì sao số dòng vẫn giữ nguyên? Tại sao biểu đồ giờ đã đổi mà bảng ngày chưa đổi?

Tài liệu này lần theo một nến BTC để trả lời ba câu hỏi đó. Các số trong ví dụ BTC là giả định. Số liệu nghiệm thu có ngày chốt và nguồn riêng. Phạm vi mô tả là mã nguồn sau khi tách History, theo [nhật ký 28/12/2026](../HISTORY.md). Lịch trong code không cho biết scheduler đang bật hay tắt.

| Muốn hiểu | Đọc |
|---|---|
| Hệ thống giải bài toán gì, chạy ở đâu, lấy dữ liệu nào? | [Bước 0–2 · Toàn cảnh](#toàn-cảnh) |
| Một nến đi từ API đến dữ liệu sạch ra sao? | [Bước 3–7 · Từ nguồn đến Silver](#từ-nguồn-đến-silver) |
| Chỉ số được tính thế nào, thiếu dữ liệu thì sao? | [Bước 8–11 · Phân tích và kiểm chứng](#phân-tích-và-kiểm-chứng) |
| Ai chạy các bước và khi nào người dùng thấy số mới? | [Bước 12–14 · Điều phối và công bố](#điều-phối-và-công-bố) |
| Muốn tìm nguyên nhân khi số liệu khác nhau? | [Truy vết từ màn hình](#truy-vết-từ-màn-hình) |
| Streaming, cloud, AI và ML sẽ nối vào đâu? | [Bước 15–18 · Hướng phát triển](#hướng-phát-triển) |
| Dự án đã đi qua các mốc nào? | [Các mốc xây dựng](#các-mốc-xây-dựng) |

## Toàn cảnh

### Bước 0 · Từ câu hỏi nghiên cứu đến kiến trúc

Người phân tích muốn biết một tài sản đang tăng giá có lực mua chủ động đi kèm hay không, mức tăng có chung với BTC hay cả ngành, và hoạt động của giao thức DeFi có thay đổi tương ứng không. Để trả lời, hệ thống kết hợp dữ liệu thị trường với chỉ số hoạt động của giao thức. Đây là ý nghĩa của **quantamental** trong dự án.

Hệ thống hiện có đường xử lý theo lô, kho phân tích, kiểm tra chất lượng và hai giao diện đọc dữ liệu. Điểm xếp hạng dùng các công thức SQL. Phần huấn luyện mô hình và đánh giá dự báo nằm ở bước 18.

```mermaid
flowchart TB
    subgraph sources["Nguồn bên ngoài"]
        B["Binance Spot · 1h và 1d"]
        O["OKX Spot · 1Dutc"]
        D["DefiLlama · bulk"]
        H["DefiLlama · lịch sử"]
    end
    subgraph lake["Python và hệ thống tệp"]
        I["Chọn cửa sổ theo mã"]
        R["Raw · phản hồi và biên nhận"]
        V{"Kiểm tra dòng"}
        Q["Quarantine"]
        P["Bronze · Parquet"]
        Y["Lịch sử · 119 ngày"]
        I --> R --> V
        V -->|hợp lệ| P
        V -->|bị loại| Q
    end
    B --> I
    O --> I
    D --> I
    H --> Y
    subgraph models["dbt và DuckDB"]
        BV["Bronze · view"] --> S["Silver · chuẩn hoá"]
        S --> G["Gold · chỉ số và bảng phân tích"]
        S --> OP["Ops · độ mới theo mã"]
        DH["Gold · lịch sử DeFi 90 ngày"]
    end
    P --> BV
    Y --> DH
    G --> W["Ghi, đối soát và công bố"]
    DH --> W
    OP --> W
    W --> PG["PostgreSQL · serving"]
    PG --> API["FastAPI"] --> UI["QuantVision · React"]
    PG --> ST["Streamlit"]
    A["Airflow · lịch và phụ thuộc"] -.-> I
    A -.-> BV
    A -.-> W
```

Đường liền biểu diễn dữ liệu đi qua các tầng. Đường đứt biểu diễn lệnh điều phối. Mỗi khối gom một nhóm trách nhiệm. Chẳng hạn, một lần gọi Airflow có thể tạo nhiều task dbt, còn các task đó cùng dùng một tệp DuckDB.

Xem thêm [sơ đồ kiến trúc khổ lớn](diagrams/c4-suite/02-system-architecture-overview.svg), [quan hệ giữa các bảng](diagrams/c4-suite/03-medallion-and-wap-table-lineage.svg) và [tài liệu kiến trúc](architecture.md).

### Bước 1 · Phân biệt nơi chạy việc, nơi lưu dữ liệu và nơi phục vụ người đọc

| Thành phần | Trách nhiệm | Câu hỏi có thể trả lời |
|---|---|---|
| Docker trên máy phát triển, Windows và WSL2 | Đóng gói môi trường Python, dbt và các ứng dụng | Mã nào, thư viện nào và thư mục nào đang được dùng? |
| Airflow dùng chung với LapLapTech | DAG processor đọc DAG, scheduler xếp việc, API server phục vụ UI. Cơ sở dữ liệu metadata lưu lịch sử chạy | Task nào đang đợi, đã thử lại hay đã lỗi? |
| Container công việc của Crypto Quant | Chạy từng lệnh bằng image riêng, với giới hạn tài nguyên của platform | Lệnh nào đã nạp, kiểm hoặc công bố dữ liệu? |
| Lake trên đĩa | Giữ phản hồi gốc, Parquet, dữ liệu bị loại và đầu vào lịch sử | Có thể kiểm tra hoặc xử lý lại dữ liệu nào? |
| DuckDB nhúng và dbt | DuckDB thực thi SQL trên tệp và bảng. dbt quản lý phụ thuộc, mô hình và kiểm thử | Chỉ số được tính từ những cột nào? |
| PostgreSQL · `crypto_quant_dev` | Schema `state` giữ trạng thái nội bộ và các phiên bản. Schema `serving` cung cấp view đọc | Đã nạp tới đâu và bản nào đang được hiển thị? |
| FastAPI, React và Streamlit | Đọc, lọc và trình bày kết quả đã công bố hoặc bản xem thử | Người dùng thực sự thấy phiên bản nào? |

**Ba điểm dễ nhầm khi dựng local**

1. Metadata của Airflow và dữ liệu nghiệp vụ có ranh giới riêng. Task xanh trong Airflow chỉ chứng minh lệnh của task đã hoàn tất theo tiêu chí của nó.
2. Một đường dẫn trong container có thể trỏ tới hai thư mục khác nhau trên máy. Đối chiếu mount `/data/lake` của luồng Airflow với `.local/phase1a/2026-12-05/lake` và của Compose CLI với `.local/lake` theo cấu hình tương ứng. Hai lần chạy cùng mã có thể đang đọc hai bộ tệp khác nhau.
3. DuckDB là tệp do tiến trình mở trực tiếp. Pool Airflow giới hạn số việc đồng thời, còn khóa ghi bảo vệ tài nguyên dùng chung giữa các lệnh. Dashboard Serving đọc PostgreSQL bằng `crypto_quant_reader` nên người xem không cần mở tệp DuckDB đang được dựng.

Đối chiếu [Dockerfile](../Dockerfile), [Compose](../compose.yaml), [overlay platform](../infra/platform.overlay.yaml), [điểm gọi platform](../platform.ps1) và [runbook local](docker-local.md). Cấu hình riêng và thông tin đăng nhập nằm ngoài Git.

### Bước 2 · Chốt danh mục và ý nghĩa của một dòng

[Danh mục gốc](../dbt/seeds/dim_asset_universe.csv) có 50 mã thuộc 5 nhóm. Layer1 và DeFi mỗi nhóm 15 mã, Layer2 có 8, Infra có 7 và Pay/Meme có 5. Một hàng ánh xạ mã nội bộ sang tên cặp trên sàn và định danh dùng với DefiLlama. Ví dụ `BTC` tương ứng `BTCUSDT` trên Binance và `BTC-USDT` trên OKX. Mỗi nguồn có thể có mức hỗ trợ khác nhau.

| Nguồn | Một dòng đại diện cho | Dùng để làm gì? |
|---|---|---|
| Binance Spot 1h | Một cặp trong một giờ UTC | Giá, khối lượng, số giao dịch, lượng mua chủ động và mức nền 7 ngày |
| Binance Spot 1d | Một cặp trong một ngày UTC | Giá đóng chính, lợi suất, rủi ro và xếp hạng |
| OKX Spot `1Dutc` | Một cặp trong cùng ngày UTC, đã xác nhận `confirm = 1` | Đối chiếu giá ngày với Binance trên phần giao nhau |
| DefiLlama bulk | Một mã tại ngày thu bản chụp | TVL, phí, doanh thu và độ mới của dữ liệu đã quan sát |
| DefiLlama lịch sử | Một mã tại ngày chỉ số mô tả | Phân tích hồi cứu theo ngày và tổng trượt |

Nến có khóa logic `(symbol, venue, interval, bar_ts)`. Thay đổi sàn hoặc khung thời gian sẽ tạo một chuỗi khác. Khi bảng đầu ra đã cố định sàn và khung, khóa có thể rút gọn thành `(symbol, bar_ts)`. Ghép cả hai sàn với cùng một dòng DeFi rồi cộng theo mã có thể đếm đôi chỉ số. Hệ thống giữ giá Binance và thêm giá OKX để so sánh.

**Đơn vị cũng là một phần của khóa phân tích.** Với BTCUSDT, volume theo tài sản cơ sở tính bằng BTC, còn `quote_asset_volume` và `taker_buy_quote_vol` theo USDT. Phí và TVL từ DefiLlama tính bằng USD. Dùng cùng đơn vị khi tính tỷ lệ mua. Tên cột có hậu tố `_usd` trong phần dòng tiền không chứng minh đã có bước đổi USDT sang USD.

## Từ nguồn đến Silver

### Bước 3 · Chọn cửa sổ nến đã đóng

[Batch runner](../src/ingestion/batch_runner.py) đọc [cấu hình pipeline](../config/pipeline.yaml), chọn mã, tính cửa sổ theo từng nguồn và gọi [bộ kết nối thị trường](../src/providers/market.py). Cấu hình giới hạn tối đa 6 worker, có ngân sách gọi API, timeout và retry. Lượt bulk lấy bốn phản hồi dùng chung về giao thức, chuỗi, phí và doanh thu rồi ánh xạ về từng mã.

Cửa sổ có dạng `[start, end)`, gồm đầu và loại cuối. Với nến giờ, `bar_ts` là **giờ mở**. Khi chạy lúc 09:05 UTC, biên cuối là 09:00. Nến mở lúc 08:00 vừa đóng và được xử lý. Nến mở lúc 09:00 đang biến động nên chưa được dùng. Với nến ngày, mốc đóng là 00:00 UTC hôm sau.

| Mốc | Ý nghĩa trong ví dụ BTC |
|---|---|
| `bar_ts` | 08:00 UTC, thời điểm bắt đầu sự kiện |
| Cuối khoảng | 09:00 UTC, thời điểm nến đóng |
| `_ingested_at` | Thời điểm hệ thống nhận dữ liệu, có thể sau 09:05 hoặc trong lần lấy lại |
| `as_of_utc` | Mốc dữ liệu mà một bản công bố đại diện, xác định theo từng nhóm bảng |
| `published_at` | Thời điểm bản đó được công bố cho người đọc |

### Bước 4 · Dùng watermark để lấy tiếp và nhìn lại dữ liệu cũ

[State store](../src/ingestion/state_store.py) theo dõi mốc đã xử lý theo `(symbol, dataset)`. Mốc mới của ETH không thể thay thế mốc còn thiếu của BTC. Bảng sau mô tả cấu hình tự động cho nến.

| Khung | Lần đầu chưa có mốc | Khoảng nhìn lại khi đã có mốc |
|---|---:|---:|
| 1h | 168 giờ | 3 giờ |
| 1d | 365 ngày | 5 ngày |

Giả sử BTC 1h đã có mốc 07:00. Trừ 3 giờ được 04:00. Lần chạy lúc 09:05 lấy `[04:00, 09:00)`, tức **5 nến** mở lúc 04, 05, 06, 07 và 08 giờ. Bốn nến đầu có thể đã lưu. Nến 08 giờ là phần mới. Sau khi ghi và kiểm tra đạt, mốc của task này có thể tiến đến 08:00.

Nếu lần sau sàn sửa giá trị mua chủ động của nến 08 giờ từ 600 thành 620, khóa nến vẫn giữ nguyên. Phép kiểm chỉ so số dòng và thời điểm mới nhất sẽ bỏ sót thay đổi. Cần so giá trị theo khóa và kiểm tra lại chỉ số phụ thuộc.

- **Retry** thử lại một lần xử lý bị lỗi. Có thể đã có một phần tệp được ghi trước khi lỗi xảy ra.
- **Replay** xử lý lại phản hồi gốc đã giữ. Dùng khi cần kiểm tra quy tắc biến đổi trên cùng đầu vào.
- **Backfill** lấy bù một khoảng chỉ định, kể cả phần nằm ngoài khoảng nhìn lại. Cửa sổ lấy lần đầu không giới hạn tổng lịch sử có thể lưu.
- **Idempotency** nghĩa là xử lý lại cùng dữ liệu hợp lệ không tạo thêm khóa trùng hoặc làm thay đổi kết quả nghiệp vụ. Một sửa đổi thật từ sàn phải được phản ánh.

### Bước 5 · Lưu bằng chứng trước khi biến đổi

Raw lưu phản hồi dưới dạng `JSONL.gz` kèm thông tin truy vết. Mã lần chạy, đường dẫn tệp, thời điểm nhận và checksum giúp tìm đúng lần thu. Hash kiểm tra tệp có thay đổi sau khi ghi hay không. Tính hợp lý của giá và khối lượng cần được kiểm riêng.

```mermaid
flowchart LR
    A["Phản hồi API"] --> B["Raw và biên nhận"]
    B --> C{"Kiểm trường, khóa và thời gian"}
    C -->|dòng hợp lệ| D["Ghép vào phân vùng Bronze"]
    C -->|dòng lỗi| E["Quarantine và lý do"]
    D --> F{"Kết quả task và audit đạt?"}
    F -->|có mốc hợp lệ| G["Cập nhật watermark"]
    F -->|lỗi hoặc thiếu khóa| H["Giữ mốc cũ để xử lý lại"]
```

Một task thiếu nến có thể vẫn ghi được các nến hợp lệ. Vì vậy thấy tệp Parquet mới chưa đủ để kết luận watermark đã tiến. Đọc [logic ghi lake](../src/common/lake_writer.py), [audit](../src/ingestion/audit.py) và [hợp đồng ingestion](ingestion_design.md) khi cần truy vết theo `_run_id` và `_raw_file`.

### Bước 6 · Phân biệt Bronze vật lý và Bronze trong dbt

Python chuẩn hoá dữ liệu hợp lệ để ghi Parquet theo phân vùng ngày `dt`. Ghi lại một ngày phải giữ các mã khác cùng phân vùng. dbt đặt bốn view lên lớp dữ liệu đó để các bước SQL tiếp theo có tên bảng và kiểu cột ổn định.

| [View Bronze](../dbt/models/bronze/) | Dữ liệu đọc |
|---|---|
| `brz_ohlcv_1h` | Nến giờ Binance |
| `brz_ohlcv_1d` | Nến ngày Binance |
| `brz_okx_ohlcv_1d` | Nến ngày OKX |
| `brz_defillama_daily` | Bản chụp DefiLlama thực thu |

Từ lúc kiểm tra đầu vào đến kiểm thử SQL, cần bảo đảm giá cao nhất bao trùm giá mở và đóng, giá thấp nhất không vượt chúng, lượng mua chủ động không vượt tổng, ngày UTC đúng với nến và khóa không trùng. Giá trị `0` biểu diễn một quan sát bằng không. `NULL` biểu diễn thông tin còn thiếu hoặc không tính được.

### Bước 7 · Tạo lớp Silver dùng chung

| [Model Silver](../dbt/models/silver/) | Trách nhiệm |
|---|---|
| `stg_ohlcv_1h`, `stg_ohlcv_1d` | Chuẩn hoá nến Binance và các trường dùng cho giá, thanh khoản và dòng tiền |
| `stg_okx_ohlcv_1d` | Giữ riêng nến tham chiếu theo ngày UTC |
| `stg_protocol_fundamental` | Chuẩn hoá bản chụp và các chỉ số có thể thiếu theo mã |
| `dim_asset` | Đọc lịch sử danh mục từ snapshot dbt, nhận diện phiên bản hiện hành |
| `dim_time_spine_1h` | Sinh trục giờ từ mốc nhỏ nhất đến lớn nhất quan sát được trong dữ liệu Binance 1h |

**Tại sao cần trục giờ?** Nếu BTC chỉ có nến 07 và 09 giờ, hai dòng đứng cạnh nhau vẫn cách hai giờ. Gold dùng trục giờ từ nến đầu tiên của từng mã để đánh dấu `is_missing` cho khoảng trống 08 giờ. Khi tất cả mã cùng ngừng cập nhật, trục giờ cũng có thể dừng. Bước 10 đối chiếu với thời gian tham chiếu để bắt trường hợp này.

**Tại sao cần lịch sử danh mục?** Nếu một mã chuyển ngành, snapshot dạng SCD2 lưu lại phiên bản và khoảng hiệu lực. Phép phân tích dùng `is_current` trả lời theo danh mục hiện hành. Muốn mô phỏng quyết định trong quá khứ còn phải ghép đúng phiên bản có hiệu lực tại thời điểm đó, kể cả các mã sau này rời danh mục.

## Phân tích và kiểm chứng

### Bước 8 · Đọc Gold theo câu hỏi nghiệp vụ

Gold là các bảng kết quả có thể phân tích trực tiếp. Bảng sự kiện (`fact`) giữ quan sát, bảng đặc trưng (`feature`) thêm phép tính, bảng tổng hợp trả lời câu hỏi ở cấp mã hoặc ngành. Có 11 model trong [thư mục Gold](../dbt/models/gold/). Model lịch sử DeFi chỉ được bật khi có biến `defillama_history_end`.

| Nhịp | Model | Câu hỏi |
|---|---|---|
| Giờ | `fact_price_1h` | Mã nào có nến thật, thiếu giờ nào và lợi suất giờ là bao nhiêu? |
| Giờ | `feature_orderflow_1h` | Bên mua hay bên bán chủ động hơn? Giá trị giao dịch trung bình và mức bất thường khối lượng là bao nhiêu? |
| Giờ | `asset_baseline_7d` | Mức giao dịch tham chiếu gần nhất của từng mã là bao nhiêu? Có đủ quan sát không? |
| Ngày | `fact_price_daily` | Giá Binance, lợi suất một ngày và chênh lệch với OKX cùng kỳ là bao nhiêu? |
| Ngày | `feature_technical_daily` | Động lượng, biến động, thanh khoản và mức giảm so với đỉnh gần đây ra sao? |
| Ngày | `fact_sector_correlation` | Lợi suất mỗi mã đi cùng BTC đến mức nào? Sau khi trừ phần liên quan tới BTC còn lại bao nhiêu? |
| Ngày | `fact_sector_corr_matrix` | Các cặp ngành có xu hướng biến động cùng nhau hay ngược nhau? |
| Ngày | `fact_protocol_fundamental` | Hệ thống thực sự đã quan sát TVL, phí và doanh thu nào? |
| Ngày | `screener_score` | Mã có đủ yếu tố để chấm điểm không và xếp hạng trong ngành thế nào? |
| Ngày | `insight_sector` | Nhìn tổng hợp theo ngành, mức độ bao phủ và kết quả thay đổi thế nào? |
| Ngày, nhánh riêng | `fact_defillama_history` | Chỉ số DeFi trong 90 ngày đã qua và tổng trượt 7/30 ngày ra sao? |

```mermaid
flowchart TB
    A["Nến Binance 1h và trục giờ"] --> B["Giá giờ"] --> C["Dòng tiền giờ"]
    C --> D["Mức nền 7 ngày"]
    C --> E["Yếu tố mua chủ động"]
    F["Binance 1d và OKX 1d"] --> G["Giá ngày"] --> H["Chỉ số kỹ thuật"]
    G --> I["Tương quan và beta"]
    J["Snapshot thực thu"] --> K["Chỉ số giao thức"]
    H --> L["Chấm điểm"]
    K --> L
    E --> L
    I --> L
    L --> M["Tổng hợp ngành"]
    C --> M
    N["API lịch sử"] --> O["Lịch sử DeFi 90 ngày"]
```

Sơ đồ rút gọn các phụ thuộc nghiệp vụ. Điểm quan trọng là lịch sử DeFi hồi cứu đi theo đường riêng. Muốn xem từng quan hệ SQL, mở [thiết kế dbt](dbt_medallion_design.md) và các lệnh `ref()` trong model.

### Bước 9 · Tự tính lại một vài con số

#### Dòng tiền của nến BTC 08 giờ

Giả sử tổng giá trị giao dịch là 1.000 USDT. Taker là bên chủ động khớp với lệnh đang chờ. [Model dòng tiền giờ](../dbt/models/gold/feature_orderflow_1h.sql) phân chia giá trị giao dịch theo bên chủ động.

| Phép tính | Lần đầu | Sau khi sàn sửa |
|---|---:|---:|
| Mua chủ động | 600 | 620 |
| Bán chủ động = tổng − mua | 400 | 380 |
| Tỷ lệ mua = mua / tổng | 60% | 62% |
| Dòng ròng = mua − bán | +200 | +240 |

Khi tổng giữ nguyên, tăng mua 20 đồng thời làm giảm bán 20, nên chênh lệch tăng 40. Chỉ số này đo sự mất cân bằng của giao dịch chủ động. Muốn kết luận có tiền nạp vào hay rút ra khỏi sàn cần dữ liệu chuyển tài sản riêng.

#### Giá, rủi ro và quan hệ với BTC

- **Lợi suất** bằng giá cuối chia giá đầu rồi trừ 1. Từ 90.000 lên 94.500 là +5%. Với kỳ 7 hoặc 30 ngày, cần đúng ngày đối chiếu. Cách nhau bảy dòng có thể dài hơn bảy ngày nếu chuỗi có khoảng trống.
- **MA7 và MA30** làm mượt giá đóng. [Biến động năm hoá](../dbt/models/gold/feature_technical_daily.sql) dùng độ lệch chuẩn lợi suất ngày trong cửa sổ 30 ngày nhân căn bậc hai của 365, cần ít nhất 20 lợi suất. `drawdown_90d` đo khoảng cách từ giá hiện tại đến đỉnh giá đóng trong cửa sổ.
- **Tương quan** mô tả mức đồng biến của hai chuỗi lợi suất. **Beta** đo độ nhạy của mã với BTC bằng hiệp phương sai chia phương sai lợi suất BTC. [Model tương quan](../dbt/models/gold/fact_sector_correlation.sql) ghép theo ngày. Ví dụ mã tăng 12%, BTC tăng 5% và beta bằng 1,4 thì phần dư 30 ngày là `12% − 1,4 × 5% = 5%`. Đây là phép phân rã quá khứ.

#### Vì sao điểm 0,70 có thể chỉ là PARTIAL?

[Screener](../dbt/models/gold/screener_score.sql) tính trên thứ hạng đã chuẩn hoá. Trọng số của động lượng 30 ngày và tỷ lệ mua 7 ngày là 20 mỗi yếu tố. Thanh khoản, biến động thấp, phí và phí/TVL mỗi yếu tố có trọng số 15. Tổng đủ là 100.

Giả sử bốn yếu tố thị trường lần lượt đạt 0,8, 0,6, 0,4 và 1,0. Hai yếu tố DeFi thiếu. Tử số là `20 × 0,8 + 20 × 0,6 + 15 × 0,4 + 15 × 1 = 49`. Trọng số khả dụng là 70. Kết quả có trọng số là **49/70 = 0,70**. Điểm yêu cầu đủ cả sáu yếu tố vẫn để `NULL`.

| Trạng thái | Điều kiện | Khi đọc kết quả |
|---|---|---|
| `RANKED` | Đủ 6 yếu tố | Có cả điểm đủ bộ và điểm theo trọng số khả dụng |
| `PARTIAL` | Thiếu yếu tố nhưng còn ít nhất 3 trong 4 yếu tố thị trường | Xem yếu tố nào thiếu và tổng trọng số trước khi so hai mã |
| `NOT_RANKABLE` | Có dưới 3 yếu tố thị trường | Không đủ cơ sở xếp hạng |

#### Hai đường DeFi trả lời hai câu hỏi khác nhau

| | Bản chụp thực thu | Lịch sử hồi cứu |
|---|---|---|
| Thời gian trên khóa | `snapshot_dt` là ngày nhận bản chụp | `metric_date` là ngày giá trị mô tả |
| Câu hỏi | Đến lúc chốt điểm, hệ thống đã có dữ liệu gì? | Khi truy vấn lại hôm nay, nguồn cho biết gì về các ngày trước? |
| Đầu ra | `fact_protocol_fundamental` | `fact_defillama_history` |
| Khi thiếu | Giữ khoảng trống, kiểm tuổi bản gần nhất | Giữ `NULL` theo từng chỉ số và tình trạng ánh xạ |

Nếu chốt ở ngày D lúc 00:00 UTC, [bộ nạp lịch sử](../src/ingestion/defillama_history.py) lấy 119 ngày. 29 ngày đầu cung cấp phần quá khứ để tính tổng 30 ngày cho ngày đầu tiên hiển thị. Đầu ra giữ `[D−90, D)`. Một bản chụp nhận sau mốc chốt không được đưa ngược vào quyết định ở mốc đó. Khi bản chụp được dùng để chấm điểm đã quá tuổi cho phép, hệ thống giữ thông tin về nguồn và tuổi nhưng loại chỉ số quá cũ khỏi phép tính.

Tại **27/12/2026**, đầu vào có 5.950 khóa, đầu ra có 4.500 khóa duy nhất, tương ứng 50 mã × 90 ngày từ 28/09 đến hết 26/12. Chỉ 3.510 khóa có ít nhất một chỉ số và 3.321 khóa có đủ cả ba. Trong khoảng 05–27/12 chỉ có 5 ngày thu bản chụp thật, tổng 250 dòng. Vì vậy, **đủ số khóa lịch sử và đủ số quan sát là hai phép kiểm khác nhau**. Xem [bằng chứng nghiệm thu](../HISTORY.md).

### Bước 10 · Kiểm độ mới ở hai lớp

Một phản hồi HTTP vừa đến có thể chỉ chứa nến cũ. Một mã cập nhật đúng giờ có thể làm thời điểm mới nhất của cả nguồn trông bình thường. Hệ thống đo cả hai chiều sau.

| Nguồn | Lớp 1 · thời gian từ lần nạp gần nhất, cảnh báo / lỗi | Lớp 2 · tuổi sự kiện từng mã, WARN / STALE |
|---|---:|---:|
| Binance 1h | 2 / 4 giờ | 2 / 4 giờ |
| Binance 1d và OKX 1d | 26 / 36 giờ | 30 / 48 giờ |
| DefiLlama bulk | 26 / 48 giờ | 30 / 48 giờ |

1. [dbt source freshness](../dbt/models/bronze/sources.yml) xét `max(_ingested_at)` của từng nguồn được chọn. Hourly kiểm Binance 1h, Daily kiểm cả bốn nguồn.
2. [ops_symbol_freshness](../dbt/models/ops/ops_symbol_freshness.sql) so thời gian tham chiếu với giờ mở của nến đã đóng gần nhất hoặc 00:00 UTC ngày nhận snapshot. Vượt ngưỡng mới đổi mức. Chuỗi có cấu hình nhưng thiếu mốc là `STALE`. Chuỗi không có cấu hình là `NOT_CONFIGURED`.
3. [ops_quality_summary](../dbt/models/ops/ops_quality_summary.sql) tổng hợp kết quả. `HEALTHY` vẫn có thể đi cùng WARN, chênh lệch giá giữa hai sàn hoặc lỗ hổng trong quá khứ. Watchdog còn kiểm tra độ mới của chính lần đánh giá và bản công bố.

**Ví dụ độc lập với nến vừa tính.** Lúc 09:00, ETH đã có nến 08 giờ nhưng BTC dừng ở 05 giờ. Nguồn vừa được nạp nên lớp 1 có thể đạt. BTC trễ đúng 4 giờ nên vẫn là WARN. Đến 10:00 nếu chưa có nến mới thì tuổi là 5 giờ, chuyển sang STALE.

### Bước 11 · Phân biệt chạy thành công và dữ liệu đúng

| Cần chứng minh | Cách kiểm |
|---|---|
| Không mất hoặc nhân bản khóa | So tập khóa kỳ vọng theo mã, sàn và khung với khóa thực, tìm cả khoảng trống nằm giữa hai mốc |
| Dữ liệu hợp lệ | Kiểm biên OHLC, đơn vị, lượng mua, độ trễ, thời điểm đóng và ánh xạ mã |
| Phép tính đúng | Tính tay một nến như ở bước 9, so cửa sổ thời gian, kiểm `NULL` và tổng kiểm soát |
| Chạy lại cho cùng kết quả | [Kiểm idempotency](../scripts/check_idempotency.py) so hai lượt dựng đầy đủ và một lượt tăng dần, kiểm bộ hiện vật đúng lần chạy |
| Bản người dùng đọc đúng | Đối chiếu khóa, số dòng, tổng và mốc thời gian với đúng nhóm bảng đã công bố |

Ngày **26/12/2026**, một lượt dbt ghi nhận 403/405 mục đạt, 2 cảnh báo và 0 lỗi. Hai cảnh báo là hai **loại kiểm tra**. [Rà soát ngày 27/12](reports/data-quality-warnings-review-2026-12-27.md) ghi nhận sau khi cửa sổ dữ liệu thay đổi như sau.

- **Giá hai sàn** có 15/17.982 cặp lệch trên 1%, gồm METIS 12, TRX 2 và ZK 1. Lượt trước có 14 cặp. Khi điều tra, kiểm đúng cặp và biên UTC, đối chiếu Raw và đối chiếu giá ngày với nến giờ. Giữ giá Binance và công khai sai khác đã xác minh.
- **Snapshot DeFi** thiếu 18 ngày trong khoảng 05–27/12. Các ngày có bản thu thật là 05, 12, 24, 26 và 27/12. Chỉ nhập bù khi có bản thu thật phù hợp. Chép chuỗi hồi cứu sang đây sẽ làm sai thời điểm thông tin trở nên khả dụng.

Các lớp kiểm thử có trong [Silver](../tests/integration/test_dbt_silver.py), [Gold và độ mới](../tests/integration/test_dbt_gold_and_freshness.py), [test SQL](../dbt/tests/), [CI dữ liệu](../.github/workflows/ci.yml) và [CI web](../.github/workflows/web.yml). Kết quả kiểm thử bằng bộ mẫu cần được đọc riêng với số liệu nghiệm thu trên lake.

## Điều phối và công bố

### Bước 12 · Ghép các bước thành sáu DAG Airflow

DAG mô tả việc nào phải xong trước việc nào. **Airflow** quyết định lúc nào chạy và theo dõi trạng thái. **Cosmos** đọc quan hệ trong manifest dbt để tạo các task Airflow tương ứng. **dbt** dựng model và thực thi test. **DuckDB** thực thi SQL. [Helper chung](../infra/dags/_crypto_quant_common.py) cấu hình task Docker, giới hạn tài nguyên và cách gọi Cosmos.

| DAG | Lịch UTC trong code | Công việc |
|---|---|---|
| [crypto_quant_batch_hourly](../infra/dags/crypto_quant_batch_hourly.py) | `5 * * * *` | Phút 05 mỗi giờ, cập nhật Binance 1h, chỉ số giờ và Ops |
| [crypto_quant_batch_daily](../infra/dags/crypto_quant_batch_daily.py) | `15 0 * * *` | 00:15 UTC, tức 07:15 Việt Nam, cập nhật giá ngày và snapshot bulk nếu chưa đủ khóa và watermark |
| [crypto_quant_defillama_history](../infra/dags/crypto_quant_defillama_history.py) | `45 1 * * *` | 01:45 UTC, kiểm và công bố lịch sử hồi cứu 90 ngày |
| [crypto_quant_watchdog](../infra/dags/crypto_quant_watchdog.py) | `30 * * * *` | Phút 30 mỗi giờ, kiểm Ops và độ mới của các bản công bố Hourly, Daily |
| [crypto_quant_maintenance](../infra/dags/crypto_quant_maintenance.py) | `0 2 * * *` | 02:00 UTC, kiểm dung lượng, sao lưu catalog, kiểm kê và xác minh bản sao |
| [crypto_quant_platform_check](../infra/dags/crypto_quant_platform_check.py) | `None` | Kiểm tra hạ tầng theo yêu cầu, không có lịch tự động |

```mermaid
flowchart TB
    subgraph HR["Hourly · đầu giờ cộng 5 phút"]
        H1["ingest_hourly"] --> H2["audit_bronze và freshness_hourly"]
        H2 --> H3["Cosmos · +tag:hourly"]
        H3 --> H4["dbt_hourly_tests"]
        H4 --> H5["refresh_ops_hourly"] --> H6["publish_hourly"]
    end
    subgraph DY["Daily · 00:15 UTC"]
        D0["import_pending_defi"] --> D1["ingest_daily"]
        D1 --> D2["audit_bronze và freshness_daily"]
        D2 --> D3["Cosmos · +tag:daily và +tag:ops"]
        D3 --> D4["dbt_daily_tests"] --> D7["publish_daily"]
    end
    subgraph HIST["History · 01:45 UTC"]
        A["ingest_defillama_history"] --> B["dbt_defillama_history"] --> C["publish_defillama_history"]
    end
```

**Cả Hourly và Daily đều dùng Cosmos.** Dấu `+` phía trước selector kéo theo các model đầu vào. Daily cần cả dữ liệu giờ để tính yếu tố dòng tiền, dữ liệu ngày để tính kỹ thuật và dữ liệu DeFi cho chấm điểm. History có DAG riêng ngoài Cosmos. Test lịch sử yêu cầu giá gần nhất đúng D−1. Nếu History trễ, Daily vẫn công bố được. Vì vậy số task trên UI khác nhau. Khi đọc log, hãy lưu ý ba điểm sau.

- Daily đọc phần giờ đã có trong lake. Việc dựng lại các model giờ trong Daily không gọi API Binance 1h để bù nến.
- Hai DAG chạy độc lập với `catchup=False` và mỗi DAG tối đa một lượt hoạt động. Khóa DuckDB áp dụng theo lệnh. Task hai DAG có thể xen kẽ giữa các lệnh. Không được suy ra Hourly đã xong chỉ vì Daily bắt đầu muộn hơn 10 phút.
- Mốc `cutoff_utc` chốt về đầu giờ hoặc đầu ngày. Khi Daily chạy lúc 00:15 ngày D, nến ngày cuối cùng đã đóng thuộc D−1. Ngày thu bản chụp DeFi có thể là D. Xem [quy tắc chọn mốc](airflow_orchestration_design.md).

Ví dụ một ngày vận hành theo lịch, 00:05 chạy Hourly cho nến 23 giờ hôm trước, 00:15 Daily kiểm các nguồn, 00:30 Watchdog kiểm tình trạng công bố và 02:00 Maintenance kiểm bản sao. Đây là giờ dự kiến bắt đầu. Tài nguyên bận, task thử lại hoặc lịch bị tạm dừng đều có thể làm thời điểm hoàn tất khác đi.

### Bước 13 · Từ Gold sang PostgreSQL bằng Write–Audit–Publish

Khi dbt vừa tính xong +240, người xem vẫn có thể thấy +200. Dashboard đọc bản đã được duyệt. [Publisher](../src/load/wap.py) quản lý ranh giới này theo từng **scope**, tức nhóm bảng cần đổi phiên bản cùng nhau.

| Scope | Các bảng trong [hợp đồng công bố](../src/load/tables.py) |
|---|---|
| `hourly` · 3 | `fact_price_1h`, `feature_orderflow_1h`, `asset_baseline_7d` |
| `daily` · 8 | `fact_price_daily`, `feature_technical_daily`, `fact_protocol_fundamental`, `fact_sector_correlation`, `fact_sector_corr_matrix`, `screener_score`, `insight_sector`, `feature_orderflow_daily` |
| `history` · 1 | `fact_defillama_history` |
| `ops` · 2 | `pipeline_health` từ `ops_symbol_freshness` và `ops_quality_summary` |

```mermaid
sequenceDiagram
    participant G as DuckDB
    participant P as Publisher
    participant S as PostgreSQL
    participant R as Reader
    R->>S: Đọc view hiện hành
    S-->>R: Bản A, dòng ròng +200
    P->>G: Trích bảng và tổng kiểm soát
    G-->>P: Dữ liệu mới, dòng ròng +240
    P->>S: Write · ghi bản B theo release_id
    P->>S: Audit · kiểm khóa, số dòng và tổng
    alt Kiểm tra đạt
        P->>S: Publish · đổi con trỏ và commit
        R->>S: Mở giao dịch đọc mới
        S-->>R: Bản B, dòng ròng +240
    else Kiểm tra không đạt
        P->>S: Giữ con trỏ bản A
        R->>S: Đọc lại view
        S-->>R: Bản A, dòng ròng +200
    end
```

1. **Write.** Trích dữ liệu theo hợp đồng, xác định mốc và ghi các hàng gắn với phiên bản mới. Khóa phía PostgreSQL ngăn hai publisher ghi đồng thời.
2. **Audit.** Kiểm số dòng, khóa và các tổng đối soát theo bảng. Với dòng tiền giờ, so cả tổng giá trị giao dịch lẫn tổng dòng ròng. Hai bản cùng số dòng có thể cho tổng khác nhau.
3. **Publish.** Giao dịch chuyển con trỏ trong `state.serving_active_release` cho các scope được công bố cùng lượt. [View Serving](../sql/serving/002_serving_views_and_grants.sql) lọc theo con trỏ. Sau commit, một giao dịch đọc mới thấy bản mới. Ops có thể đi kèm khi đủ điều kiện và không cũ hơn bản hiện hành. Các scope khác có thể giữ nguyên phiên bản.
4. **Phục hồi.** Nếu bản mới có lỗi nghiệp vụ được phát hiện muộn, `rollback_scope` có thể chuyển về một bản còn giữ. Thao tác đó đổi bản hiển thị của scope, không sửa tệp lake, watermark hay lịch sử danh mục. Cần điều tra nguyên nhân trước khi công bố lại.

**Vì sao có 11 model Gold nhưng 14 bảng trong hợp đồng?** Ngoài 11 model là hai bảng Ops và một bảng `feature_orderflow_daily` do bước xuất tổng hợp từ các giờ. Với một mã và ngày UTC, chỉ số tổng hợp cần đủ 24 giờ hợp lệ cho phép tính tương ứng. Thiếu giờ thì giữ `NULL` để phân biệt với tổng thực bằng 0.

**Ba khoảng dữ liệu thường bị lẫn.** Lake có thể giữ 90 ngày nến giờ hoặc hơn sau backfill. Mặc định [CLI công bố](../src/load/cli.py) lấy cửa sổ 14 ngày cho hai bảng chi tiết 1h. Bảng dòng tiền tổng hợp 90 ngày thuộc Daily. Khi sửa một nến cũ, phải xét cả cửa sổ xuất và scope đang xem. Xem thêm [trình tự WAP và ERD](diagrams/c4-suite/05-wap-sequence-and-erd.md).

### Bước 14 · Từ view đọc tới trình duyệt

[Reader dùng chung](../dashboard/data.py) đọc các view trong một giao dịch nhất quán. [FastAPI](../web/backend/main.py) cung cấp `GET /api/dashboard` và có thể giữ kết quả tới 60 giây. [React và TypeScript](../web/frontend/src/main.tsx) cấu hình hỏi lại mỗi 60 giây ở chế độ Serving. Hai chu kỳ này độc lập. Đọc SQL đã thấy bản B trong khi tab trình duyệt còn bản A là tình huống có thể xảy ra.

| Giao diện local | Cổng mặc định | Nguồn và thời điểm thay đổi |
|---|---:|---|
| QuantVision Serving | 3001 | Trình duyệt → FastAPI → reader → PostgreSQL, sau công bố và làm mới |
| QuantVision Preview | 3000 | Tệp xem thử đã xuất, đổi khi xuất lại |
| Streamlit Serving | 8502 | Đọc Serving qua reader |
| Streamlit Preview | 8503 | Bản xem thử Gold local |
| Airflow | 8080 | Thông tin điều phối, task và lượt chạy |

Các cổng trên là cấu hình tham khảo khi dịch vụ tương ứng được bật. Xem [web](../web/README.md) và [Streamlit](../dashboard/README.md). Khi đọc QuantVision, dùng phần Thị trường để kiểm giá, Phân tích và Quant để kiểm phép tính, DeFi để phân biệt lịch sử với bản chụp, Hệ thống để xem độ mới và phụ thuộc. Radar có thể hiển thị mức nền từ batch trong lúc đường cảnh báo 5 phút vẫn chưa vận hành.

## Truy vết từ màn hình

**Tình huống xuyên suốt.** Bạn đã tìm thấy giá trị mua 620 trong phản hồi sàn nhưng màn hình vẫn hiện dòng ròng +200. Hãy kiểm từ ngoài vào trong để tránh chạy lại cả hệ thống khi nguyên nhân chỉ là nhầm chế độ xem.

| Thứ tự | Câu hỏi | Bằng chứng nên tìm |
|---|---|---|
| 1 | Tab đang đọc Preview hay Serving, bảng giờ hay tổng hợp ngày? | Cổng, nguồn hiển thị, mã BTC và giờ UTC |
| 2 | Bản hiện hành của đúng scope đã đổi chưa? | `release_id`, `as_of_utc` và `published_at`. Một sửa đổi có thể giữ nguyên mốc dữ liệu |
| 3 | View đã trả +240 chưa? | Nếu có, kiểm thời điểm API trả dữ liệu, bộ nhớ đệm và chu kỳ làm mới của tab |
| 4 | Nếu view còn +200, bước công bố có lấy nến đó không? | Khoảng thời gian xuất, scope, kết quả audit và trạng thái publisher |
| 5 | Gold đã tính từ mua 620 và tổng 1.000 chưa? | Khóa đúng giờ, `is_missing`, dữ liệu Silver, lần dựng lại model phụ thuộc |
| 6 | Bronze và Raw có cùng phiên bản không? | Kiểm lần thu, ánh xạ mã, phân vùng, file bị loại, khoảng nhìn lại và mốc theo dataset |

Hai truy vấn sau chỉ đọc qua quyền `crypto_quant_reader` trên Serving. Truy vấn thứ hai lấy tối đa năm nến gần nhất để minh hoạ cách kiểm. Khi điều tra một sự kiện cụ thể, giới hạn thêm theo `bar_ts` UTC của sự kiện trong cửa sổ được công bố.

```sql
SELECT scope, release_id, as_of_utc, published_at
FROM serving.serving_releases
WHERE is_current
ORDER BY scope
LIMIT 4;
```

```sql
SELECT symbol, bar_ts, is_missing, quote_asset_volume,
       taker_buy_ratio, net_taker_flow_usd
FROM serving.feature_orderflow_1h
WHERE symbol = 'BTC'
ORDER BY bar_ts DESC
LIMIT 5;
```

Nếu người đọc không có quyền hoặc bảng chưa xuất hiện, dừng ở ranh giới Serving và kiểm báo cáo vận hành phù hợp. Các kiểm tra sâu hơn về tệp, DuckDB và trạng thái ghi thuộc phạm vi vận hành được cấp quyền. Không cần nâng quyền tài khoản dashboard.

**Kết luận ví dụ BTC.** Cùng một khóa, số dòng không đổi, lượng mua tăng 20, dòng ròng tăng 40. Giờ mở nến vẫn là 08:00. Thời điểm thu lại và phiên bản công bố có thể đổi. Khi bản Hourly mới đã qua audit, giao dịch đọc mới trả +240. Bảng tổng hợp ngày chỉ phản ánh thay đổi sau khi ngày đó đủ dữ liệu và được công bố lại trong Daily.

## Hướng phát triển

Các bước 15–18 giải thích cách mở rộng hệ thống theo [roadmap](../tasks/roadmap.md). Đây là hướng thiết kế. Việc có mức nền 7 ngày, UI Radar hoặc một bản thử kết nối không chứng minh toàn bộ dịch vụ thời gian thực, cloud hay mô hình đang chạy.

### Bước 15 · Nối cảnh báo 5 phút vào mức nền tính theo giờ

Batch trả lời câu hỏi “bảy ngày qua mã này giao dịch bình thường ở mức nào?”. Streaming dự kiến trả lời “nến 5 phút vừa đóng có gì khác thường?”. Một kết nối WebSocket có thể nhận nhiều cập nhật trong một nến. Thiết kế chỉ lấy sự kiện đóng với `k.x = true`. Nếu đủ 50 mã liên tục, có `50 × 12 × 24 = 14.400` nến đóng mỗi ngày trước khi tính bản trùng hoặc phần bù.

```mermaid
flowchart LR
    B["Binance WebSocket"] --> P["Chọn nến 5m đã đóng"]
    P --> T["Redpanda · raw.kline_5m"]
    T --> D["Kiểm sự kiện và so mức nền"]
    A["Serving · asset_baseline_7d"] --> D
    D -->|lỗi theo chính sách| X["dlq.kline_5m"]
    D -->|đạt luật| S["PostgreSQL · cảnh báo và outbox"]
    S --> R["View đọc cho Radar"]
    S --> N["Tiến trình gửi thông báo"]
```

- **Đã có** [model mức nền](../dbt/models/gold/asset_baseline_7d.sql) gắn `READY` từ 120 giờ khả dụng trong 168 giờ. Giá trị bình quân giờ chia 12 là ước lượng bình quân 5 phút. Cần kiểm thêm độ mới từng mã và bảo đảm mức nền không chứa dữ liệu tương lai.
- **Đề xuất** dùng Redpanda qua giao thức Kafka, phân luồng theo mã. Ví dụ bình quân là 100.000 USDT, nến mới 350.000 USDT thì khối lượng tương đối `RVOL = 3,5`. Nếu giá tăng 2% và tỷ lệ mua 65%, nến thỏa cả ba ngưỡng `VOL_BREAKOUT` là 3 lần, 1,8% và 62%. Ba luật còn lại là `STEALTH_ACCUM`, `VOL_SPIKE` và `SELL_CLIMAX`.
- **Khi mất kết nối hoặc ghi lỗi** cần phát hiện nến thiếu, bù đúng khoảng trống và chống trùng theo `(symbol, bar_ts, alert_type)`. Dự kiến ghi cảnh báo cùng yêu cầu gửi thông báo trong một giao dịch. Tiến trình gửi đọc hàng chờ đó, áp dụng khoảng cách 15 phút theo mã. Chỉ xác nhận tiến độ liên tục sau khi kết quả đã được lưu bền vững theo chính sách. Nhờ đó lần thử lại không được bỏ qua một sự kiện lỗi ở giữa.

Xem [thiết kế streaming](kafka_streaming_design.md) và [kế hoạch kiểm chứng Phase 2](../tasks/phase2-streaming-plan.md).

### Bước 16 · Chuyển từ local lên cloud có kiểm soát

[Phương án triển khai](deployment.md) ưu tiên Oracle Cloud Infrastructure (OCI), giữ AWS Lightsail làm phương án thay thế. Mục tiêu là đo khả năng vận hành liên tục trong ngân sách. Khả năng cấp máy, tương thích kiến trúc CPU, dung lượng lưu trữ, sao lưu và chi phí thực tế đều cần kiểm tại thời điểm triển khai.

| Giai đoạn dự kiến | Điều kiện để đi tiếp |
|---|---|
| Đo local | Biết thời gian Hourly/Daily, đỉnh CPU và RAM khi chạy gần nhau, dung lượng tăng mỗi ngày và thời gian khôi phục |
| Thử trên máy đích | Kiểm image và thư viện trên ARM nếu chọn Ampere, phục hồi bản sao cô lập, so khóa và tổng với bản gốc |
| Chạy thử 24–48 giờ | Theo dõi độ trễ, lỗi công bố, dung lượng và khả năng đọc bản cũ khi lần mới lỗi. Không cho hai nơi cùng ghi dữ liệu thật |
| Chuyển quyền ghi | Dừng nơi ghi cũ có kiểm soát, đối chiếu watermark và phiên bản, chuyển sang một nơi ghi duy nhất rồi mới mở lịch đã được duyệt |
| Diễn tập quay về | Khôi phục được dữ liệu, trạng thái và cấu hình cần thiết. Bản sao riêng catalog không thay thế sao lưu toàn hệ thống |

Mốc 24–48 giờ chỉ là đợt kiểm tra ban đầu. Để đánh giá 3–6 tháng cần theo dõi tốc độ tăng dữ liệu, chi phí thực trả, giới hạn tài khoản và kết quả diễn tập phục hồi định kỳ.

### Bước 17 · Trợ lý AI giải thích kết quả có bằng chứng

Một **harness** là bộ công cụ và quy tắc giúp chạy một tác vụ, lưu đầu vào và đánh giá kết quả lặp lại được. Với trợ lý phân tích, câu hỏi mẫu là “Vì sao mã này có điểm 0,70 nhưng chỉ được xếp PARTIAL?”.

1. Xác định mã, mốc UTC và bản Daily mà người hỏi đang xem.
2. Qua công cụ đọc được phép, lấy các yếu tố, trọng số khả dụng, trạng thái xếp hạng và độ mới của nguồn. Nếu bản được hỏi không còn truy cập được, báo giới hạn đó.
3. Dùng phép tính xác định để giải thích `49/70` như ở bước 9. Nêu đúng hai yếu tố thiếu nếu dữ liệu xác nhận chúng, phân biệt thiếu dữ liệu với chỉ số thật bằng 0.
4. Đối chiếu kết quả với câu trả lời chuẩn từ SQL trên cùng phiên bản. Kiểm cả trường hợp hỏi sai mã, dữ liệu cũ, thiếu quyền và không đủ bằng chứng.

Quyền đọc Serving đã đủ cho việc giải thích các trường công bố. Việc chạy DAG, sửa dữ liệu hay đặt lệnh giao dịch nằm ngoài vai trò đề xuất cho trợ lý.

### Bước 18 · Nghiên cứu ML có thể tái hiện

Câu hỏi đầu tiên trong [kế hoạch AI/ML](ai_ml_harness.md) là liệu lực mua có giúp dự báo lợi suất 24 giờ. Cần tách **thời điểm chỉ số mô tả** khỏi **thời điểm mô hình được phép biết chỉ số**.

| Bước thí nghiệm dự kiến | Điều kiện kiểm soát |
|---|---|
| Đóng băng đầu vào | Lưu danh mục, phiên bản dữ liệu, ngày chốt, mã nguồn và cấu hình. Kiểm thời điểm từng trường thực sự khả dụng |
| Tạo đặc trưng tại thời điểm quyết định | Chỉ dùng nến đã đóng và thông tin đã nhận, công bố kịp thời. Loại các sửa đổi và lịch sử hồi cứu đến sau thời điểm đó |
| Tạo nhãn 24 giờ | Chọn giá mở đầu tiên có thể sử dụng sau quyết định và độ trễ giả định. Chia giá mở đúng 24 giờ sau cho giá đầu rồi trừ 1. Thiếu một đầu thì loại và báo số mẫu |
| Đánh giá cuốn chiếu | Huấn luyện trên quá khứ, kiểm định trên đoạn tiếp theo rồi dịch cửa sổ. Loại nhãn giao qua ranh giới và chỉ học tham số chuẩn hoá từ tập huấn luyện |
| Quyết định có cải thiện hay không | So với phương pháp đơn giản trên cùng mẫu, báo độ bất định, phí, trượt giá, kết quả theo giai đoạn và những lần thất bại |

Quay lại nến BTC. Nếu lúc mô phỏng quyết định chỉ có giá trị mua 600, việc dùng bản sửa 620 nhận sau đó sẽ đưa thông tin tương lai vào quá khứ. Nếu không khôi phục được phiên bản ban đầu, phải ghi nhận giới hạn hoặc loại mẫu khỏi bài kiểm yêu cầu đúng thời điểm. Dữ liệu nhiều mã trong cùng một ngày cũng có thể cùng phản ứng với BTC. 4.500 khóa mã–ngày không tương đương 4.500 ngày độc lập.

## Các mốc xây dựng

Các mốc dưới đây tóm tắt [nhật ký dự án](../HISTORY.md) theo ngày ghi nhận trong năm 2026. Cột cuối là nơi nên đọc tiếp khi muốn hiểu một quyết định kỹ thuật.

| Mốc | Phần đã kiểm chứng hoặc bổ sung | Đọc tiếp |
|---|---|---|
| 29/11–02/12 | Kiểm tích hợp local, cấu hình danh mục và khảo sát phản hồi API | [Cấu hình](../config/pipeline.yaml) |
| 03–05/12 | Từ mẫu 10 mã lên 50 mã, nghiệm thu đường nạp | [Ingestion](ingestion_design.md) |
| 06/12 | Kiểm bốn view Bronze và lịch sử danh mục | [dbt](dbt_medallion_design.md) |
| 12–24/12 | Bù nến theo cửa sổ, đối soát và dựng đến Gold | [Quan hệ dữ liệu](diagrams/c4-suite/03-medallion-and-wap-table-lineage.svg) |
| 26/12 | Mở rộng nến giờ và lịch sử DeFi, kiểm các cửa sổ 90 ngày và chất lượng | [Nhật ký nghiệm thu](../HISTORY.md) |
| 27/12 | Tích hợp lịch sử DeFi vào Daily, kiểm bản công bố và phân tích hai cảnh báo | [Báo cáo chất lượng](reports/data-quality-warnings-review-2026-12-27.md) |

**Ngày 28/12**, History được tách khỏi Daily. Khi điều tra một lần chạy trước đó, hãy đối chiếu với đúng phiên bản DAG.

**Cách tự kiểm tra xem đã hiểu hệ thống chưa.** Chọn một giá trị bất kỳ trên dashboard rồi xác định được nó thuộc bản nào, tính từ những khóa nào, hệ thống nhận đầu vào lúc nào, phép kiểm nào có thể phát hiện sai lệch và người đọc sẽ thấy gì nếu lần công bố tiếp theo thất bại. Với ví dụ BTC, đó là đường đi từ `serving.feature_orderflow_1h` về Gold, Silver, Bronze và cuối cùng là phản hồi gốc của đúng nến 08 giờ.
