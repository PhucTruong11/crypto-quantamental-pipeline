# Kiến trúc Crypto & DeFi Lakehouse

**Bản AWS v0.0.1** · [Sơ đồ](diagrams/aws-v0.0.1.svg). Luồng batch và hợp đồng Serving giống local. AWS có Airflow và hai PostgreSQL riêng, Caddy phục vụ HTTPS, S3 nhận gói DR. Phần local bên dưới mô tả cách phát triển và thử riêng Kafka.

[Mục lục](README.md) · [Bài toán và chỉ tiêu](requirements.md) · [Bộ sơ đồ](diagrams/README.md) · [Các lần đo](../HISTORY.md)

**Điểm bắt đầu** · Xem [hai luồng cập nhật](#hai-luồng-cập-nhật), [ranh giới triển khai](#system-design--ai-gọi-ai-và-ai-giữ-dữ-liệu) hoặc [ví dụ một nến BTC](#đọc-một-nến-từ-trái-sang-phải). Phạm vi dưới đây là thiết kế local ngày 28/12/2026. Trạng thái chạy và số đo từng ngày nằm trong [HISTORY](../HISTORY.md).

## Chế độ Compact trên Docker local

[Profile P3](compact.md) chạy batch thủ công với giới hạn riêng, web phụ và giám sát. Exporter đọc chỉ số Serving qua reader. Prometheus thu số liệu, Grafana hiển thị. PostgreSQL và Airflow dùng chung vẫn là phụ thuộc ngoài ngân sách Compact.

## Cái gì thực sự chạy?

Hệ thống kết hợp diễn biến giá, lực mua chủ động và hoạt động giao thức. Một nến đi qua ba nơi lưu trữ. Lake giữ bằng chứng và dữ liệu đã kiểm, DuckDB tính chỉ số, PostgreSQL giữ trạng thái nạp và các bản công bố. Giao diện chỉ đọc kết quả. Bấm tải lại trang không làm phát sinh lượt gọi sàn.

```mermaid
flowchart TB
  subgraph Input["01 · Nguồn và danh mục"]
    EX["Binance 1h / 1d · OKX 1Dutc"]
    BULK["DefiLlama bulk · snapshot"]
    HIST["DefiLlama · chuỗi ngày"]
    SEED["CSV danh mục và ánh xạ"]
  end
  subgraph Lake["02 · Python và lake trên đĩa"]
    ING["Ingest theo cửa sổ UTC"]
    RAW["Raw · phản hồi và manifest"]
    VAL{"Kiểm và hợp nhất"}
    QUAR["Quarantine"]
    BR["Bronze Parquet theo ngày"]
    RET["Lịch sử riêng · 119 ngày"]
    ING --> RAW -->|Batch mặc định| VAL
    VAL -->|Dòng lỗi| QUAR
    VAL -->|Hợp lệ| BR
  end
  subgraph Models["03 · dbt và DuckDB"]
    V["4 view Bronze"]
    STG["4 bảng staging"]
    DIM["Danh mục SCD2 và trục giờ"]
    GH["Giá giờ · orderflow · baseline"]
    GD["Giá ngày · kỹ thuật · tương quan"]
    SNAP["Snapshot đã thu"]
    RANK["Screener và ngành"]
    H90["Lịch sử DeFi 90 ngày"]
    OPS["Độ mới từng mã và tổng hợp"]
    V --> STG
    STG --> GH
    DIM --> GH
    DIM --> GD
    STG --> GD
    STG --> SNAP
    GD --> RANK
    GH --> RANK
    SNAP --> RANK
    STG --> OPS
    DIM --> OPS
    GD --> OPS
    RANK --> OPS
  end
  subgraph Release["04 · Công bố và đọc"]
    WAP["Ghi ứng viên và đối soát"]
    PG[("PostgreSQL · view Serving")]
    WEB["FastAPI → QuantVision"]
    UI["Streamlit"]
    WAP -->|Chuyển phiên bản| PG
    PG --> WEB
    PG --> UI
  end
  EX --> ING
  BULK --> ING
  SEED --> ING
  SEED --> DIM
  HIST --> RET
  BR --> V
  RET --> H90
  GH --> WAP
  GD --> WAP
  RANK --> WAP
  SNAP --> WAP
  H90 --> WAP
  OPS --> WAP
```

Sơ đồ nhóm các phụ thuộc dữ liệu. [Đồ thị Airflow](airflow_orchestration_design.md) cho biết thứ tự chạy. [Hợp đồng Serving](../src/load/tables.py) quy định bảng nào được chuyển cùng nhau. [Bộ hình thiết kế](diagrams/README.md) có minh họa luồng 5 phút cũ đã nghỉ. P5 thử Kafka sau Raw, tách khỏi lịch chính.

## Hai luồng cập nhật

| Bước | Hourly · phút 05 mỗi giờ UTC | Daily · 00:15 UTC, tức 07:15 Việt Nam |
|---|---|---|
| Chốt kỳ | Làm tròn xuống đầu giờ. Ví dụ 09:05 lấy đến nến mở 08:00 | Chốt ở 00:00 ngày D. Giá dừng hết D−1. Snapshot có thể nhận trong ngày D |
| Nạp | Binance 1h, khởi tạo 168 giờ, nhìn lại 3 giờ | Nhập snapshot chờ, nạp Binance và OKX 1d, thu snapshot bulk. Nến ngày khởi tạo 365 ngày, nhìn lại 5 ngày |
| Kiểm nguồn | Audit Bronze rồi kiểm thời điểm nhận của Binance 1h | Audit Bronze rồi kiểm cả bốn nguồn, kể cả Binance 1h |
| Tính | Cosmos đến Bronze → 6 model → test → làm mới hai bảng Ops | Cosmos đến Bronze → 17 model gồm Ops → test |
| Công bố | Ba bảng giờ, gồm baseline 7 ngày | Tám bảng ngày, gồm dòng tiền theo ngày |
| Đọc | Các số liệu giờ có thể mới hơn ngày chốt giá trên đầu trang | Xếp hạng dùng snapshot hợp lệ tại ngày chốt. Tab lịch sử dùng chuỗi hồi cứu |

[History](../infra/dags/crypto_quant_defillama_history.py) chạy riêng lúc 01:45 UTC, kiểm ngày cuối của giá bằng D−1 và công bố 90 ngày qua con trỏ `history`.

Đây là [lịch cấu hình](../infra/dags/). Tự chạy cần scheduler hoạt động và DAG được phép chạy. Cửa sổ khởi tạo trong [pipeline.yaml](../config/pipeline.yaml) không giới hạn chiều dài lịch sử đã nạp. Hai DAG có lịch độc lập. Daily đọc cả dữ liệu giờ vì một số chỉ số ngày cần đủ giờ trong cửa sổ, nhưng không tự gọi lại API nến 1h.

**Vì sao có thể vừa đủ 90 ngày vừa thiếu snapshot?** Ngày 27/12, trang Lịch sử DeFi có 90 ngày từ 28/09 đến 26/12. Bảng Bản chụp chỉ có 5 ngày thu thực tế trong khoảng 05/12–27/12. Với ngày 26/12, trang lịch sử có thể hiển thị số liệu lấy ngày 27/12. Screener chốt ngày 26/12 không được dùng thông tin chỉ nhận sau ngày chốt. [Hai đường nạp DefiLlama](ingestion_design.md#lịch-sử-defillama-theo-ngày-utc) giải thích nguồn và cách giữ giá trị thiếu.


## System design · Ai gọi ai và ai giữ dữ liệu?

Airflow quyết định **khi nào chạy**. Container của dự án thực hiện công việc. PostgreSQL tách metadata của Airflow khỏi database nghiệp vụ. DuckDB chạy nhúng trong tiến trình, không mở cổng mạng cho người dùng.

```mermaid
flowchart LR
  subgraph Shared["Nền tảng dùng chung"]
    AF["Airflow · API, DAG processor, scheduler"]
    META[("airflow_meta")]
    AF <-->|Run và task| META
  end
  subgraph Jobs["Container theo task · crypto-quant-runtime"]
    PY["Python ingest"]
    DBT["dbt-duckdb"]
    LOAD["Publisher"]
    WD["Watchdog"]
  end
  subgraph Host["Dữ liệu riêng trên máy"]
    FILES[("Lake")]
    CAT[("DuckDB Gold và Ops")]
    PRE["Preview Parquet"]
  end
  subgraph Warehouse["PostgreSQL · crypto_quant_dev"]
    STATE[("state · watermark và phiên bản")]
    READ["serving · view chỉ đọc"]
    STATE -->|Phiên bản đang dùng| READ
  end
  AF -->|BudgetDockerOperator| Jobs
  PY <-->|Mốc theo mã| STATE
  PY --> FILES
  FILES --> DBT --> CAT
  CAT --> LOAD --> STATE
  CAT --> WD
  READ --> WD
  CAT -->|Xuất riêng| PRE
  READ -->|Reader| APP["QuantVision hoặc Streamlit"]
  PRE -->|Chế độ preview| APP
```

| Trách nhiệm | Nơi kiểm tra | Giới hạn |
|---|---|---|
| Mã và cấu hình task | [Overlay](../infra/platform.overlay.yaml) gắn thư mục DAG. [Dockerfile](../Dockerfile) đóng gói Python, SQL, cấu hình và dbt | Đổi Python trong `src/` phải dựng lại image. Đổi DAG không tự thay mã trong image |
| Dữ liệu nạp | [CLI](../src/ingestion/cli.py) và [lake](ingestion_design.md) | Chỉ tiến sau khi ghi và kiểm Bronze. Một watermark cao không chứng minh mọi kỳ trước đó đều có mặt |
| Biến đổi | [Helper Docker và Cosmos](../infra/dags/_crypto_quant_common.py) | dbt giữ khóa ghi DuckDB theo lệnh. Hai DAG có thể xen kẽ giữa các lệnh |
| Công bố | [Publisher](../src/load/wap.py) và [view](../sql/serving/002_serving_views_and_grants.sql) | Khóa PostgreSQL ngăn hai publisher ghi đồng thời. Các scope mới trong một lần công bố đổi cùng giao dịch |
| Truy vấn | [Reader](../dashboard/data.py), [FastAPI](../web/backend/main.py) và [Streamlit](../infra/runtime/ui.py) | Reader đọc trong giao dịch nhất quán. FastAPI giữ kết quả tối đa 60 giây. Preview chỉ đổi khi xuất lại |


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
5. **Phân tích.** [Gold](../dbt/models/gold/feature_orderflow_1h.sql) tính giá trị bán chủ động và dòng tiền ròng. Trong ví dụ, mua 620, bán 380, dòng ròng là +240 USDT. Nếu thiếu một giờ, dòng giờ đó được đánh dấu `is_missing`, tổng ngày thiếu dữ liệu giữ NULL.
6. **Hiển thị.** Sau `publish_hourly`, màn hình dòng tiền có thể đọc số mới qua `serving.feature_orderflow_1h`. Bảng 90 ngày dùng `feature_orderflow_daily` của bản Daily, nên một lần xuất Hourly không làm mới cả hai bảng.

## Vì sao chọn stack này?

| Lựa chọn | Lợi ích ở quy mô hiện tại | Chi phí và mốc cần xem lại |
|---|---|---|
| Python cho ingestion, SQL cho transform | Python xử lý mạng, retry và archive. SQL biểu diễn phép nối, nhóm và kiểm tra trên các tập hàng. | Tránh viết cùng công thức ở hai nơi. Kiểm chứng độc lập bằng fixture có kết quả tính tay. |
| JSONL.gz và Parquet | Giữ phản hồi nguồn đồng thời đọc nhanh những cột cần phân tích | Tốn hai lớp lưu trữ. Nếu thiếu dung lượng, đo theo từng dataset và nhu cầu replay trước khi đổi retention. |
| DuckDB thay cho Spark ở local | Đọc Parquet ngay trên một máy, ít thành phần cần duy trì | Đo thời gian quét, RAM, spill và thời gian dựng lại khi tăng lịch sử. Chỉ cân nhắc phân tán khi số đo cho thấy một máy không đáp ứng. |
| PostgreSQL cho state, DuckDB cho phân tích | PostgreSQL quản lý giao dịch và khóa giữa tiến trình. DuckDB phục vụ quét và tổng hợp trong runtime. | Nếu file đã đổi còn state chưa commit, phải phục hồi qua merge theo khóa. Không có transaction chung cho cả hai. |
| dbt với macro và test cục bộ | Công thức UTC, tỷ lệ và kiểm khóa ghép được dùng lại, ít phụ thuộc bổ sung | Khi số quy tắc tăng, so công bảo trì với package như dbt-utils và kiểm tương thích adapter trước khi thêm. |
| Docker và Airflow dùng chung | Runtime nghiệp vụ tách dependency, dùng lại hạ tầng lập lịch | Cùng chia RAM, mạng và warehouse nên cần giới hạn tài nguyên, tách database và quyền. |
| Kafka · [P6.3 tùy chọn](kafka_streaming_design.md) | Outbox sau commit Serving. Hourly/Ops đối chiếu PostgreSQL theo ID, Daily/History dùng gói Parquet | Web đọc độc lập. Consumer xác minh release, chưa chạy Harness |

### Cách phân biệt ba đường chạy

- **Batch thật** dùng API, ghi Raw, kiểm và hợp nhất Bronze, sau đó chạy dbt và công bố theo scope. [Hai lượt đo](batch-runtime-20261228.md) chạy nối tiếp qua CLI Airflow, mỗi task có container riêng.
- **Replay trực tiếp** đọc Raw đã đóng thay cho gọi API. Có thể dùng làm đối chứng phục hồi trên đích riêng.
- **P5 cô lập** thêm outbox và Redpanda giữa Raw và consumer. Sau kiểm tra, consumer dùng lại bước hợp nhất Bronze. Xem [giao thức và giới hạn](../tasks/batch-kafka-plan.md). Cả hai DAG batch đều chạy được khi broker tắt.

## Khi số liệu lệch, kiểm từ đâu?

| Dấu hiệu | Cách khoanh vùng |
|---|---|
| Giá khác giữa hai sàn | So cặp, sàn, đơn vị, biên UTC, trạng thái đóng, ngày listing. Giữ cả hai quan sát và ghi ngoại lệ nếu cần. |
| Có Raw nhưng thiếu Bronze | Kiểm manifest, mã HTTP, quarantine, cửa sổ và báo cáo merge. Raw có thể chứa phản hồi lỗi. |
| Có Parquet nhưng view cũ | Kiểm đường dẫn trong SQL compile, mount và `dt`. Hai thư mục host có thể cùng hiện là `/data/lake` trong hai container khác nhau. |
| Bronze đúng, Silver cũ | So khóa, receipt và file DuckDB. Khi công thức đổi mà receipt giữ nguyên, cần tính lại phần bị ảnh hưởng. |
| dbt đạt nhưng thiếu giờ | Kiểm spine, danh mục kỳ vọng, thời điểm mới nhất từng mã và node thực sự đã chọn. |
| Dashboard trống | Kiểm [nguồn và phiên bản](../web/README.md#đọc-bản-đã-công-bố), database, schema và quyền reader. API khỏe vẫn có thể trả 503 khi đọc dữ liệu. |
| Mã có giá mới nhưng điểm cũ | So ngày chốt của Daily với mốc Hourly, số yếu tố hợp lệ, tuổi snapshot và thời điểm công bố từng scope. |
| Dữ liệu mới nhưng bị báo trễ | So thời điểm nhận, mốc mở nến, thời điểm đánh giá Ops và tuổi bản công bố theo [hai lớp freshness](dbt_medallion_design.md#hai-lớp-kiểm-tra-độ-mới). |

## Kiến trúc dự kiến sau batch

[Bản AWS v0.0.1](deployment.md#aws-live) dùng DuckDB, Parquet và PostgreSQL trên Lightsail. OCI hoặc GCP là phương án chuyển máy. Chỉ một môi trường ghi dữ liệu chính.

| Phần mở rộng | Đọc gì? | Ghi gì và khi nào dừng? |
|---|---|---|
| [Kafka D](kafka_streaming_design.md) | Sự kiện publish/rollback và phiên bản Serving | Chống trùng theo event_id, dừng khi thiếu bản nguồn |
| [AI Copilot](ai_ml_harness.md) | Các view `serving` qua công cụ giới hạn quyền | Trả lời kèm nguồn. Từ chối số liệu không xác minh được. Không ghi vào pipeline |
| [Nghiên cứu ML](ai_ml_harness.md) | Bản sao cô lập có thời gian khả dụng và danh mục lịch sử | Lưu kết quả thử nghiệm riêng. Chỉ đưa model lên VM khi đã qua kiểm ngoài mẫu và có phương án tắt độc lập |

[Docker và PostgreSQL](docker-local.md) · [Airflow và Cosmos](airflow_orchestration_design.md) · [Kafka và Redpanda](../tasks/batch-kafka-plan.md) · [GitHub CI và cloud](deployment.md)
