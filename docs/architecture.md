# Kiến trúc Crypto & DeFi Lakehouse

[Mục lục](README.md) · [Bài toán và chỉ tiêu](requirements.md) · [Bộ sơ đồ](diagrams/README.md) · [Các lần đo](../HISTORY.md)

**Mục tiêu** là kết hợp hành vi thị trường với dữ liệu hoạt động của giao thức. Ví dụ, khi khối lượng giao dịch tăng, lực mua chủ động có tăng cùng không? Nếu mã có ánh xạ DeFi đáng tin cậy, phí và doanh thu có thay đổi cùng chiều không? Có thể trả lời phần đầu từ Silver. Phần so sánh lịch sử cần chuỗi snapshot đủ dài và đúng thời điểm.

## Cái gì thực sự chạy?

```mermaid
flowchart LR
  A["Binance và OKX<br/>REST"] --> P["Python CLI"]
  B["DefiLlama<br/>Bulk"] --> P
  P --> R["Raw<br/>JSONL.gz"]
  R --> V["Kiểm tra và merge"]
  V --> Q["Quarantine"]
  V --> L["Bronze<br/>Parquet theo dt"]
  L --> U["Audit"]
  U --> S[("PostgreSQL<br/>state")]
  S -->|watermark| P
  L --> D["dbt Bronze<br/>4 view"]
  D --> T["DuckDB Silver<br/>4 bảng incremental"]
  C["CSV danh mục"] --> P
  C --> H["Seed và snapshot"]
  H --> M["dim_asset"]
  T --> I["dim_time_spine_1h"]
  T -.-> G["Gold dự kiến"]
  M -.-> G
  I -.-> G
  G -.-> W["Audit và công bố"]
  W -.-> F["Serving và dashboard"]
  W -.-> X["Baseline cho radar 5m"]
```

Nét liền chỉ đường đi đã có code. Nét đứt chỉ luồng dự kiến. Đồ thị cho biết quan hệ dữ liệu. Khi vận hành, phải đợi writer hoàn tất và kiểm report trước khi đọc tiếp. [Sơ đồ 05](diagrams/05-system-diagram.svg) trình bày kiến trúc đích với cả Airflow và streaming.

| Lớp | Hiện có trong project | Còn cần để vận hành đầy đủ |
|---|---|---|
| Thu thập | CLI, ba nguồn, lưu phản hồi, kiểm nến và mapping, replay, lịch sử danh mục | Giám sát tự động và lịch sử DeFi cho ngày chưa thu thập |
| Lưu trữ | Raw nén, Parquet theo ngày, state PostgreSQL, DuckDB local | Công bố đồng bộ nhiều bảng và diễn tập khôi phục toàn bộ |
| Phân tích | Bốn view Bronze, bốn staging Silver, hai dimension, seed, snapshot, test | Logic Gold, freshness theo mã và kiểm thử đầy đủ các mart |
| Điều phối | Docker runtime, DAG kiểm hạ tầng thủ công, CI với fixture | DAG nghiệp vụ và kiểm chứng chạy theo lịch |
| Phục vụ | [UI Streamlit](../infra/runtime/ui.py) đọc Serving bằng reader, broker tùy chọn | Screener, radar, producer, detector và thông báo nghiệp vụ |

## System design · Ai gọi ai và ai giữ dữ liệu?

Có ba đường đi cần đọc riêng. **Dữ liệu** đi từ HTTP vào file rồi thành quan hệ SQL. **Điều khiển** chọn đúng job, cửa sổ và thứ tự chạy. **Bằng chứng** cho biết phiên bản nào đã ghi, có lỗi gì và có thể tái lập hay không. Ví dụ, Airflow có thể ghi nhận một task đã xong trong khi BTC vẫn thiếu giờ. Muốn kết luận về BTC phải quay về báo cáo theo mã.

```mermaid
flowchart TB
  subgraph Outside["Ngoài máy"]
    API["Binance · OKX · DefiLlama"]
  end
  subgraph Host["Máy phát triển"]
    CLI["PowerShell / CLI"]
    DISK[("Thư mục host<br/>Raw · Bronze · reports")]
    FILE[("File DuckDB<br/>catalog · Silver")]
    subgraph Engine["Docker Desktop"]
      subgraph Project["Riêng Crypto"]
        PY["Runtime Python<br/>ingestion"]
        DBT["Runtime dbt<br/>DuckDB nhúng"]
        PROBE["Task verify_runtime"]
        UI["Streamlit"]
      end
      subgraph Shared["Platform dùng chung"]
        AF["Airflow"]
        META[("airflow_meta")]
        PG[("PostgreSQL<br/>crypto_quant_dev")]
      end
    end
  end
  CLI -->|chọn job| PY
  CLI -->|build riêng| DBT
  API -->|HTTP response| PY
  PY -->|ghi file| DISK
  DISK -->|đọc Parquet| DBT
  DBT -->|ghi relation| FILE
  PY <-->|đọc mốc và ghi state| PG
  AF <-->|trạng thái task| META
  AF -->|DAG kiểm tra| PROBE
  PROBE -->|thử rồi rollback| PG
  UI -->|đọc chỉ số qua reader| PG
  FILE -.->|xuất Gold dự kiến| PG
```

Đây là cách bố trí khi chạy qua container. Hai ô runtime biểu diễn **hai công việc** có thể dùng cùng image vào thời điểm khác nhau. Khi dùng venv trên Windows, tiến trình dbt ở ngoài Docker, vẫn đọc được Parquet nếu cấu hình đúng đường dẫn. DuckDB chạy trong tiến trình, nên không có một server DuckDB riêng để UI kết nối qua cổng mạng.

### Ranh giới giữa các thành phần

| Nếu dừng thành phần này | Còn làm được gì? | Phần bị chặn và tín hiệu cần xem |
|---|---|---|
| API của một sàn | Đọc lake, chạy dbt hoặc replay từ archive đủ dữ liệu nếu có state | Cập nhật mới từ sàn đó. Xem status từng request và thời gian nến cuối |
| Airflow scheduler | Dùng CLI khi warehouse và lake sẵn sàng, chạy dbt từ venv | Lịch và task do scheduler điều phối. Xem riêng trạng thái DAG và container |
| Warehouse PostgreSQL | Đọc file, audit độc lập và dựng dbt cục bộ trên Parquet có sẵn | CLI ghi và replay cần khóa cùng state. UI cần kết nối reader |
| Docker Desktop | Từ Windows vẫn có thể đọc file trên ổ host bằng venv | Các container cục bộ, gồm warehouse và broker. Dừng engine ảnh hưởng cả các dự án dùng chung |
| File DuckDB bị mất | Nếu còn Parquet, code và đúng cấu hình, dựng lại view và staging vào file khác | Lịch sử snapshot dbt cần backup hoặc nguồn đủ phiên bản. Một CSV hiện tại không khôi phục đầy đủ SCD2 |

### Đơn vị công việc và giới hạn khi tăng tải

Trong một lượt `all`, mỗi mã tạo ba tác vụ nến và một tác vụ snapshot logic. Với danh mục nghiệm thu, **50 × 4 = 200** kết quả cần giải thích. Ba cặp OKX không cấu hình còn **197** tác vụ trong mẫu số đánh giá. Bốn phản hồi DefiLlama có thể cấp dữ liệu cho 50 mã. Một tác vụ nến ngược lại có thể cần nhiều trang và retry. Vì vậy số task, số HTTP response và số hàng Parquet thay đổi độc lập.

| Giả định tính tải | Phép tính | Dùng để làm gì? |
|---|---|---|
| 50 mã Binance đều hoạt động đủ 24 giờ | 50 × 24 = 1.200 nến giờ/ngày | So số khóa kỳ vọng với độ phủ thực tế sau khi trừ ngoại lệ đã xác minh |
| 50 mã Binance ngày, 47 mã OKX ngày, 50 snapshot | 50 + 47 + 50 = 147 khóa/ngày | Cộng với nến giờ thành 1.347 khóa tối đa theo cấu hình ví dụ, trước khi xét ngày thiếu |
| 50 mã radar 5 phút, mỗi nến đóng phát một lần | 50 × 12 × 24 = 14.400 sự kiện/ngày | Ước lượng luồng đề xuất. Không dùng số này để suy ra dung lượng đĩa khi chưa đo kích thước message |

Tăng lên nhiều mã có ba chi phí khác nhau. API bị giới hạn theo host. Writer gom hàng trong bộ nhớ và có thể ghi lại cả partition khi chỉ một mã đổi. Silver có thể đọc nhiều file để tìm số ít receipt mới. Trước khi tăng worker hay đổi engine, tách thời gian HTTP, merge, audit và dbt. So trên cùng archive để tránh nhầm độ trễ mạng với tốc độ xử lý.

## Khi nào người dùng thấy dữ liệu mới?

Giả sử sàn sửa lượng mua BTC của nến 08h từ 600 lên 620 USDT trên tổng 1.000 USDT. Bảng mô tả các thời điểm **có thể quan sát được** nếu dừng giữa các bước. Khi vận hành, chờ writer xong mới đọc tiếp.

| Mốc | Raw | Parquet và view Bronze | Silver | Ý nghĩa |
|---|---|---|---|---|
| Trước lần sửa | Phản hồi cũ | 600 | 60% | Các lớp đồng nhất |
| Đã nhận bản sửa | Có cả hai phản hồi | 600 | 60% | Có bằng chứng, chưa ghi bảng |
| Đã thay partition | Có cả hai | 620 nếu view đọc đúng mount | 60% | File mới có thể đi trước state nếu gặp sự cố |
| Audit và commit task thành công | Có cả hai | 620 | 60% | Watermark có thể giữ nguyên vì giờ mở nến không đổi |
| dbt nhận receipt mới | Có cả hai | 620 | 62% | Silver đổi dù số hàng và max giờ giữ nguyên |

**Khi debug**, so cả khóa, giá trị và receipt. Nếu dashboard vẫn hiện 60% sau khi Silver thành 62%, kiểm phiên bản Gold nào đã được công bố, cửa sổ tính và cache. [UI](../infra/runtime/ui.py) dùng reader của Serving theo mặc định. [Chế độ xem thử](../dashboard/README.md) đọc bản sao Parquet riêng.

[Đọc trình tự thực thi trong Python](ingestion_design.md#trình-tự-một-lượt-ghi) · [Xem SQL cập nhật Silver](dbt/README.md#4-viết-silver-và-chạy-lần-hai) · [Ranh giới công bố Gold](dbt_medallion_design.md#thiết-kế-công-bố-một-phiên-bản)

## Đọc một nến từ trái sang phải

Ví dụ minh họa lúc 09:05 UTC, mã BTC, Binance Spot, khung 1h. Các con số dùng để giải thích phép tính.

1. **Định danh.** [Python](ingestion_design.md) ánh xạ BTC sang BTCUSDT. Mốc cuối 07h và lookback ba giờ cho phép đọc lại 04–07h và thêm 08h. Không lấy nến 09h đang mở.
2. **Bằng chứng.** Raw giữ body của cả phản hồi cùng receipt và hash. Từ một nến có thể lần lại `_raw_file`, `_run_id` và phiên bản danh mục. Một HTTP response có thể chứa nhiều nến.
3. **Tiến độ.** Sau kiểm tra và ghi Bronze, audit đạt cho phép cập nhật watermark của BTC thuộc dataset giờ. Mốc 08h ở đây không nói gì về OKX ngày hay snapshot DefiLlama.
4. **Biến đổi.** [dbt](dbt/README.md) cho DuckDB đọc cột từ Parquet qua view. Silver thêm ngày UTC, cờ có orderflow và tỷ lệ mua 600 / 1.000 = 60%. Nếu receipt mới sửa 600 thành 620, cùng khóa được thay và tỷ lệ thành 62%.
5. **Sử dụng.** [Thiết kế Gold](dbt_medallion_design.md) cần chọn cửa sổ, kiểm số giờ và chia tổng mua cho tổng khối lượng quote. Nếu dashboard cần dữ liệu theo ngành thì nối đúng phiên bản tài sản tại mốc phân tích.

## Vì sao chọn stack này?

| Lựa chọn | Lợi ích ở quy mô hiện tại | Chi phí và mốc cần xem lại |
|---|---|---|
| Python cho ingestion, SQL cho transform | Python xử lý mạng, retry và archive. SQL biểu diễn phép nối, nhóm và kiểm tra trên các tập hàng. | Tránh viết cùng công thức ở hai nơi. Kiểm chứng độc lập bằng fixture có kết quả tính tay. |
| JSONL.gz và Parquet | Giữ phản hồi nguồn đồng thời đọc nhanh những cột cần phân tích | Tốn hai lớp lưu trữ. Nếu thiếu dung lượng, đo theo từng dataset và nhu cầu replay trước khi đổi retention. |
| DuckDB thay cho Spark ở local | Đọc Parquet ngay trên một máy, ít thành phần cần duy trì | Đo thời gian quét, RAM, spill và thời gian dựng lại khi tăng lịch sử. Chỉ cân nhắc phân tán khi số đo cho thấy một máy không đáp ứng. |
| PostgreSQL cho state, DuckDB cho phân tích | PostgreSQL quản lý giao dịch và khóa giữa tiến trình. DuckDB phục vụ quét và tổng hợp trong runtime. | Nếu file đã đổi còn state chưa commit, phải phục hồi qua merge theo khóa. Không có transaction chung cho cả hai. |
| dbt với macro và test cục bộ | Công thức UTC, tỷ lệ và kiểm khóa ghép được dùng lại, ít phụ thuộc bổ sung | Khi số quy tắc tăng, so công bảo trì với package như dbt-utils và kiểm tương thích adapter trước khi thêm. |
| Docker và Airflow dùng chung | Runtime nghiệp vụ tách dependency, dùng lại hạ tầng lập lịch | Cùng chia RAM, mạng và warehouse nên cần giới hạn tài nguyên, tách database và quyền. |
| Batch REST và radar WebSocket dự kiến | Batch hỗ trợ bù lịch sử. Dòng sự kiện phục vụ cảnh báo ngay sau khi nến 5 phút đóng. | Streaming cần khôi phục khi mất kết nối, xử lý trùng và giám sát độ trễ. Chỉ có broker chưa đủ để tạo cảnh báo. |

## Khi số liệu lệch, kiểm từ đâu?

| Dấu hiệu | Cách khoanh vùng |
|---|---|
| Giá khác giữa hai sàn | So cặp, sàn, đơn vị, biên UTC, trạng thái đóng, ngày listing. Giữ cả hai quan sát và ghi ngoại lệ nếu cần. |
| Có Raw nhưng thiếu Bronze | Kiểm manifest, mã HTTP, quarantine, cửa sổ và báo cáo merge. Raw có thể chứa phản hồi lỗi. |
| Có Parquet nhưng view cũ | Kiểm đường dẫn trong SQL compile, mount và `dt`. Hai thư mục host có thể cùng hiện là `/data/lake` trong hai container khác nhau. |
| Bronze đúng, Silver cũ | So khóa, receipt và file DuckDB. Khi công thức đổi mà receipt giữ nguyên, cần tính lại phần bị ảnh hưởng. |
| dbt đạt nhưng thiếu giờ | Kiểm spine, danh mục kỳ vọng, thời điểm mới nhất từng mã và node thực sự đã chọn. |
| Dashboard trống | Kiểm bản đã công bố, database, schema và quyền reader. Chỉ có Silver local chưa tạo ra bảng Serving. |

[Docker và PostgreSQL](docker-local.md) · [Airflow và Cosmos](airflow_orchestration_design.md) · [Kafka và Redpanda](kafka_streaming_design.md) · [GitHub CI và cloud](deployment.md)
