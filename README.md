# QuantVision · Crypto & DeFi Quantamental Lakehouse

[**Mở dashboard**](https://quantvision.duckdns.org/) · [v0.0.1](https://github.com/PhucTruong11/crypto-quantamental-pipeline/releases/tag/v0.0.1) · [Vận hành AWS](docs/deployment.md#aws-live) · [Roadmap](tasks/roadmap.md#versions)

[**Case study · Từ nến đóng đến báo cáo Crypto & DeFi**](docs/case-study/README.md) — Câu hỏi phân tích, độ phủ chỉ số, đối soát liên sàn và lựa chọn kiến trúc.

Dự án phân tích **50 tài sản crypto thuộc 5 nhóm ngành**. Binance cung cấp giá và dòng giao dịch chủ động. OKX cung cấp giá đối chiếu. DefiLlama bổ sung TVL, phí và doanh thu. Từ đó người dùng có thể kiểm tra một mã tăng giá có đi cùng lực mua hay không, so với BTC và xem dữ liệu giao thức có đủ mới để tính điểm.

**Đọc theo nhu cầu** · [Toàn hệ thống và luồng dữ liệu](docs/architecture.md) · [Lịch chạy và xử lý lỗi](docs/airflow_orchestration_design.md) · [Cách tính và công bố](docs/dbt_medallion_design.md) · [Xem dữ liệu trên web](web/README.md)

## QuantVision trên AWS

Một máy **Lightsail tại Mumbai** chạy Ubuntu 24.04, 2 vCPU, 4 GB RAM và SSD 80 GB. Airflow điều phối các lượt nạp theo giờ (kèm quyền chọn Deribit BTC/ETH), theo ngày và lịch sử DeFi. Sau khi dbt kiểm tra dữ liệu, bước công bố chuyển các view PostgreSQL sang phiên bản đã kiểm toán. Dashboard React/FastAPI (hỗ trợ 4H/1D, Max Pain, truy vết phát hành `ReleaseLineage` và bộ theme Noir/Glass/Eclipse/Seafoam) đọc qua Caddy HTTPS.

**Kiểm tra công khai ngày 01/01/2027 lúc 01:12 UTC (`main @ 4652156`).** API trả 50 mã, 18.350 dòng giá ngày, 10.550 dòng giá giờ, 4.500 dòng lịch sử DeFi và 1.722 hợp đồng quyền chọn Deribit (`978 BTC`, `744 ETH`). Hourly, Ops và Deribit chốt lúc 01:00 UTC, Daily lúc 00:00 UTC và History ngày 31/12/2026 (`186/186` chuỗi cấu hình `FRESH`, `0` cảnh báo Prometheus). Các mốc này thay đổi độc lập.

**Mốc so sánh trước tối ưu** · 11 lượt Hourly trên AWS ngày 01/01/2027 từ 13:05 đến 23:05 UTC đều thành công. [Số đo trước khi thay truy vấn](docs/reports/hourly-publish.md) ghi nhận p95 của task publish là 209,4 giây, của DAG là 407,0 giây.

[Sơ đồ Excalidraw](#excalidraw) · [Runbook AWS](infra/aws/README.md) · [Kiểm chứng vận hành v0.0.2](docs/operations.md) · [Lịch 6 DAG](docs/airflow_orchestration_design.md) · [Kết quả nghiệm thu](HISTORY.md)

## Tiến độ

**v0.0.6 · Thử nghiệm local** · Publisher đối soát giá và dòng tiền theo từng nến của đúng phiên bản. [Benchmark PostgreSQL](docs/reports/hourly-publish.md) tách thời gian truy vấn, hàm công bố và CLI. [Nghiệm thu p95 trên Airflow](docs/operations.md#hourly-publish) còn mở.

**v0.0.5.2 · Kiểm thử local** · Nếu thiếu nến, pipeline tìm bản lưu Raw trước khi gọi sàn. Sửa một mã giữ nguyên độ phủ của lần nạp toàn danh mục gần nhất. Mỗi nến được khôi phục có thể truy đến bản Serving đầu tiên xác nhận khóa đó. [R29–R36](tasks/roadmap.md#reliability) · [Quy trình kiểm chứng và rollback](docs/operations.md#r36).

**Đã triển khai local** · Airflow điều phối Hourly, Daily và lịch sử DefiLlama qua Docker. Python lưu phản hồi nguồn và ghi Parquet. Cosmos điều phối dbt trên DuckDB. Sau khi kiểm tra, bộ công bố chuyển các view PostgreSQL sang phiên bản mới. [QuantVision](web/README.md) đọc dữ liệu qua [hợp đồng đọc](dashboard/data.py), hỗ trợ cả PostgreSQL Serving và bản sao Parquet riêng.

**Kiểm chứng local ngày 28/12/2026** · [Lượt 12:00 UTC](docs/batch-runtime-20261228.md#chạy-thật-sau-tối-ưu--1200-utc-ngày-28122026) chạy Hourly và Daily nối tiếp, scheduler tắt. Sau publish, 186 chuỗi đạt độ mới và 14 chuỗi ngoài cấu hình. Hai cảnh báo dữ liệu còn mở liên quan đến 15 cặp giá và 18 ngày thiếu snapshot. Lịch sử DefiLlama riêng có 4.500 khóa từ 29/09 đến 27/12 UTC, gồm 3.510 khóa có dữ liệu và 3.317 khóa đủ ba chỉ số. Xem [nhật ký](HISTORY.md) và [hướng dẫn toàn hệ thống](docs/full-system-walkthrough.md).

**Các mốc đo trước đó trong tháng 12/2026**

| Dữ liệu đã kiểm | Số mã | 05/12 | 12/12 | 26/12 (07:00 UTC) |
|---|---:|---:|---:|---:|
| Binance spot USDT, nến giờ (`1h`) | 50 | 8.400 | 17.200 | 108.350 |
| Binance spot USDT, nến ngày (`1d`) | 50 | 18.250 | 18.600 | 19.300 |
| OKX spot USDT, nến ngày UTC (`1Dutc`) | 47 | 16.948 | 17.277 | 17.935 |
| DefiLlama, snapshot theo ngày nhận | 50 | 50 | 100 | 200 |
| DefiLlama, lịch sử hồi cứu 90 ngày (tách riêng) | 50 | — | — | 4.500 |

Ở mốc 26/12, OKX có 47 ánh xạ và lịch sử TAO bắt đầu từ ngày niêm yết. Có 14 trong 17.935 cặp giá đóng cửa lệch trên 1% ở lần đo đó. Số liệu thay đổi theo lần chạy. [Nghiệm thu 05/12](docs/reports/phase-1a-acceptance-2026-12-05.md) · [Lịch sử các lần đo](HISTORY.md)

## Insight mà project hướng tới

| Câu hỏi phân tích | Dữ liệu và cách đo dự kiến | Đầu ra |
|---|---|---|
| Giá và hoạt động giao thức đang thay đổi cùng chiều hay phân kỳ? | So sánh return, TVL, phí và doanh thu 7/30 ngày trên các khoảng dữ liệu đủ độ phủ. | `insight_sector`, `fact_protocol_fundamental` |
| Giao thức nào tạo nhiều phí so với lượng vốn đang sử dụng? | Đối chiếu `Fee/TVL`, phí và doanh thu trong cùng ngành, cùng đơn vị và cửa sổ thời gian. | Nhóm chỉ tiêu hiệu suất vốn và định giá tương đối |
| Tài sản nào có phần biến động riêng sau khi điều chỉnh theo BTC? | Ước tính beta và tương quan 30 ngày, tính residual return theo beta đã ước tính. | `fact_sector_correlation` |
| Dòng giao dịch mua chủ động tập trung ở đâu và khi nào? | Tính `taker_buy_ratio`, giá trị giao dịch trung bình từ quote volume/trade count và nhóm giờ UTC theo phiên Á–Âu–Mỹ. | `feature_orderflow_1h` |
| Tài sản nào nổi bật trong cùng nhóm ngành? | Xếp hạng percentile theo momentum, taker flow, liquidity, low volatility, fees và Fee/TVL. Trả kèm `data_completeness` và trạng thái `RANKED`, `PARTIAL`, `NOT_RANKABLE`. | `screener_score` |
| Số liệu đang xem mới đến đâu và đáng tin cậy đến mức nào? | Theo dõi freshness, khoảng thiếu, khóa trùng, mã stale, đối soát nến `1h`/`1d` và Binance/OKX. | `pipeline_health`, màn hình Data Quality & Pipeline Ops |
| Giá thay đổi thế nào trong 4 giờ hoặc 1 ngày gần nhất? | [Biểu đồ 4H và 1D](web/README.md#đọc-dashboard) dùng 4 hoặc 24 nến giờ đã đóng. Có trên bản mã mới khi nguồn cấp giá giờ. | `fact_price_1h` |
| Mã nào đủ mức nền 7 ngày? | Radar so số nến giờ có dữ liệu với cửa sổ 168 giờ, kèm tỷ trọng mua. | `asset_baseline_7d` |

Danh mục trong [seed](dbt/seeds/dim_asset_universe.csv) gồm Layer1, Layer2, DeFi, Infrastructure và Payments/Meme. Các chỉ tiêu TVL, phí và doanh thu được áp dụng theo đặc điểm từng tài sản. Giá trị thiếu được giữ cùng lý do và độ phủ để người xem diễn giải kết quả. Thiết kế screener và các câu hỏi nghiệp vụ chi tiết nằm trong [tài liệu yêu cầu](docs/requirements.md).

<a id="excalidraw"></a>
## Kiến trúc QuantVision · Excalidraw

Chọn ảnh để phóng to. Để mở và chỉnh sửa từng khối hoặc đường nối, tải tệp `.excalidraw` hoặc ảnh PNG gốc tại [bộ 5 sơ đồ Excalidraw](docs/diagrams/excalidraw/README.md). Xem thêm [tuần tự công bố WAP & ERD](docs/diagrams/c4-suite/05-wap-sequence-and-erd.md).

### 01 · Hệ thống trên AWS Lightsail (Mumbai)

Tổng thể các lớp từ 4 nguồn dữ liệu (`Binance`, `OKX`, `DefiLlama`, `Deribit`), CI/CD chọn lọc (`deploy_remote.sh`), 6 DAG Airflow UTC, DuckDB/dbt, PostgreSQL 16 WAP 3 trạng thái, nhánh `P5-D Kafka` (`opt-in`), sao lưu S3 DR, giám sát Prometheus/Grafana đến QuantVision Web và Copilot.

[![01 Hệ thống QuantVision trên AWS Lightsail](docs/diagrams/excalidraw/01-system-preview.png)](docs/diagrams/excalidraw/01-system.png)

### 02 · Từ một nến đến Dashboard & Copilot (Luồng dữ liệu đánh số)

Theo dõi mã luồng từ nạp dữ liệu (`B`), tự sửa nến thiếu (`G`), lịch sử DeFi (`H`), quyền chọn Deribit (`D`), cổng công bố WAP (`P`), nhánh sự kiện `P5-D Kafka + Claim-Check` (`K · opt-in`), đọc web ETag `304` (`R`), AI Copilot (`A`), MCP cục bộ (`M`) và giám sát (`O`).

[![02 Luồng dữ liệu đánh số từ nguồn tới Dashboard và Copilot](docs/diagrams/excalidraw/02-flows-preview.png)](docs/diagrams/excalidraw/02-flows.png)

### 03 · AI Harness v0.3 (Multi-User BYOK) & ML Platform v0.2 (Point-in-Time)

Tách bạch hai nhánh AI xoay quanh trục dữ liệu đã kiểm định: **AI Harness v0.3** (`dev-ai-harness`, 2–3 cửa sổ song song BYOK, Local MCP, 23-Case Eval) bên trái và **ML Platform v0.2** (`Planned · Local CPU`, Point-in-Time chống rò rỉ dữ liệu, Walk-Forward, Shadow Ops & PSI Drift) bên phải.

[![03 Kiến trúc AI Harness v0.3 và ML Platform v0.2](docs/diagrams/excalidraw/03-ai-ml-preview.png)](docs/diagrams/excalidraw/03-ai-ml.png)

### 04 · CI/CD Chọn Lọc, Điều Phối Airflow (`X1–X6`), Tự Phục Hồi v0.0.5 & S3 DR

Vòng đời kiểm thử PR 5 job, triển khai SSH chọn lọc không cắt ngang batch, điều phối 6 DAG UTC + khóa `flock` + `BudgetDocker`, tự phục hồi `Dual Watermark` + `state.known_gaps`, cổng WAP 3 trạng thái, sao lưu S3 `02:30 UTC` và diễn tập khôi phục Docker cô lập.

[![04 CI/CD chọn lọc, Điều phối Airflow, Tự phục hồi v0.0.5 và S3 DR](docs/diagrams/excalidraw/04-cicd-resilience-preview.png)](docs/diagrams/excalidraw/04-cicd-resilience.png)

### 05 · Kiến trúc chuyên sâu AI Harness v0.3 (`Multi-User BYOK · Grounding · MCP · Eval`)

Bản đồ white-box chi tiết từng lớp của nhánh **Quant Copilot v0.3**: giao diện 1 ↔ 2–3 cửa sổ so sánh song song, kho key `sessionStorage`, lớp bảo vệ đa người dùng (anti-spoof XFF, `24/phút`, `tabId:slot`, `Semaphore(12)`), 4 cổng an toàn đóng chặt, bộ lập kế hoạch Hybrid + `ReleaseKeyedToolCache`, hậu kiểm số `verify_numeric_grounding`, 5 nhà cung cấp HTTPS chống SSRF, Local MCP `stdio` và bộ 23 ca đánh giá.

[![05 Kiến trúc chuyên sâu AI Harness v0.3 Multi-User BYOK](docs/diagrams/excalidraw/05-ai-harness-preview.png)](docs/diagrams/excalidraw/05-ai-harness.png)

### Trách nhiệm từng lớp

| Phân vùng | Trách nhiệm và ranh giới |
|---|---|
| Nguồn và thu thập | Python chốt version danh mục, đọc watermark từng mã/dataset, phân trang API và lưu response gốc cùng SHA-256 để replay. |
| Kiểm tra và lưu trữ | Validator kiểm nến đóng, UTC, Decimal và OHLC. Dòng hợp lệ được hợp nhất theo khóa trong Bronze Parquet. Dòng lỗi đi vào quarantine. |
| Biến đổi dữ liệu | dbt đọc Bronze qua bốn view. Silver chuẩn hóa và giữ lịch sử mã rời danh mục. Gold tạo chỉ tiêu orderflow, tương quan với BTC, screener và baseline 7 ngày. |
| Kiểm định và công bố | Cổng Write–Audit–Publish kiểm khóa, độ mới và đối soát giữa nguồn. Khi test mức lỗi thất bại, người dùng tiếp tục đọc bản đã công bố gần nhất. |
| Serving và phân tích | FastAPI phục vụ QuantVision. Giao diện chỉ đọc Serving hoặc bản preview được chọn trước. |
| [Batch + Kafka](tasks/batch-kafka-plan.md) | AWS chạy batch. [Lab P6.3](docs/kafka_streaming_design.md) phát sự kiện sau khi công bố Serving. [Radar](https://quantvision.duckdns.org/#radar) dùng mức nền theo giờ. |
| Điều phối, state và vận hành | Airflow/Cosmos điều phối batch. PostgreSQL lưu version danh mục, run log và watermark sau khi Bronze đã ghi bền vững. Docker, CI, watchdog và backup hỗ trợ các lớp trên. |

[Thiết kế luồng dữ liệu](docs/architecture.md) · [Mô hình dbt](docs/dbt_medallion_design.md) · [Kế hoạch Kafka](tasks/batch-kafka-plan.md) · [Triển khai local và cloud](docs/deployment.md)

### Các phiên bản tiếp theo

| Phiên bản | Ưu tiên |
|---|---|
| v0.0.2 | Kiểm chứng AWS 72 giờ, phục hồi S3, cảnh báo, [rollback, độ phủ, cache và GHCR](docs/reports/p87-p810.md) |
| v0.0.3 | [Quản trị dữ liệu](tasks/roadmap.md#governance) · Theo dõi từng task, replay theo mã và khoảng UTC, catalog, lineage và kiểm định |
| v0.0.4 · Local | [BTC/USDT 1H trên ba năm](docs/reports/v004-btc-readiness.md) · 26.304 nến, 1.094 mẫu hồi cứu. Lịch sử công bố được ghi riêng khi chạy writer mới |
| v0.0.5–v0.0.5.2 · Local | [Phục hồi dữ liệu](tasks/roadmap.md#reliability) · Cô lập mã lỗi, kiểm tra watermark và xác nhận nến sau publish |
| v0.0.6 · Local | [Hiệu năng Hourly](tasks/roadmap.md#hourly-publish) · Mục tiêu p95 dưới 60 giây cho publish và dưới 5 phút cho cả DAG |
| v0.1.0 | [Quant Research](docs/quant_research.md) · Kiểm dữ liệu theo thời điểm, phân tích nhân tố, backtest sau phí và rủi ro |
| v0.2.0 | [ML Platform](docs/ai_ml_harness.md#ml-track) · Dự báo lợi suất 24 giờ, MLflow và đánh giá ngoài mẫu |
| v0.2.1 | [Vận hành mô hình](docs/ai_ml_harness.md#ml-ops) · Thử dự báo theo lô, kiểm sai số, drift và rollback nếu có ứng viên đạt |
| v0.3.0 | [AI Harness](docs/ai_ml_harness.md#ai-track) · Copilot chỉ đọc, trả lời có nguồn và kiểm soát chi phí |
| v0.4.0 | Đánh giá Kafka sau Serving khi nhiều ứng dụng cần xử lý và phát lại sự kiện độc lập |

Dùng [hợp đồng dữ liệu chung](docs/ai_ml_harness.md#shared-contract) để kiểm chứng Quant và ML trước khi phát triển Copilot. Nếu chưa có mô hình đạt yêu cầu, Copilot vẫn có thể tra cứu dữ liệu đã công bố. Xem [roadmap và tiêu chí nghiệm thu](tasks/roadmap.md#versions).

## Cấu trúc và điểm bắt đầu

| Khi cần | Đường dẫn |
|---|---|
| Theo một lượt ingest từ CLI đến Raw, Bronze và watermark | [Luồng ingestion và lệnh CLI](docs/ingestion_design.md) · [Code](src/ingestion/) |
| Kiểm mapping và danh mục sử dụng | [Cấu hình](config/) · [Seed 50 mã](dbt/seeds/dim_asset_universe.csv) · [DDL lịch sử](sql/state/002_universe_history.sql) |
| Truy ngược một nến đến HTTP response | [Hướng dẫn Raw với BTC](docs/ingestion_design.md#xem-raw-btc) · [Adapters](src/providers/market.py) |
| Xem model Bronze & Silver thực tế và tự build | [Thực hành dbt](docs/dbt/README.md) · [Lựa chọn kiến trúc](docs/architecture.md) · [Model Silver](dbt/models/silver/) |
| Lên kế hoạch triển khai Gold, Freshness & Tests | [Kế hoạch & code mẫu Gold/Freshness](docs/dbt/gold-plan.md) · [Chi tiết Silver](docs/dbt_medallion_design.md) |
| Kiểm thử hoặc chạy Docker local | [Test và CI](docs/deployment.md#github-và-ci) · [Runbook Docker](docs/docker-local.md) · [Hợp đồng shared platform](AGENTS.md) |

Bộ test offline tự tạo dữ liệu và DuckDB trong thư mục tạm. Từ root repo, sau khi cài [dependencies kiểm thử](requirements-ci.txt) vào môi trường Python 3.13 của project, chạy:

```powershell
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Để kiểm tra dữ liệu đã công bố, xem [QuantVision Serving](web/README.md#đọc-bản-đã-công-bố). Bản preview phải được xuất riêng. [Mục lục tài liệu](docs/README.md) · [Lịch sử triển khai](HISTORY.md) · [MIT License](LICENSE)

### Hướng dẫn cho agent

[AGENTS.md](AGENTS.md) chứa quy tắc của dự án và dùng được ngay sau khi clone. Codex đọc trực tiếp. Claude, Gemini, Copilot và Cursor dùng cùng hướng dẫn. Cấu hình riêng trong `.agent-local/` và `.codex/config.toml` được Git bỏ qua.

Nếu muốn liên kết toolkit, chọn checkout tin cậy trên cùng ổ đĩa. Từ gốc repo, chạy trong PowerShell với DE Foundation v1.0.

```powershell
$Toolkit = Read-Host "Thư mục gốc của toolkit"
New-Item -ItemType Directory -Force .agent-local | Out-Null
python -B "$Toolkit/tools/adopt.py" .agent-local --mode link --agent agents --apply
python -B "$Toolkit/tools/adopt.py" .agent-local --mode link --agent agents --check
```

Kỳ vọng `Pending 0`. Đích của `adopt.py` là `.agent-local` để liên kết chỉ nằm trên máy này. Lệnh này chỉ tạo liên kết tới bộ quy tắc. Nếu muốn tự động chọn skill, thêm cách gọi router của máy trước khối tự sinh trong `.agent-local/AGENTS.md`. Khi đổi vị trí toolkit, kiểm tra cả lệnh gọi và đường dẫn trong khối đó. Khi thiếu toolkit, dùng quy tắc dự án.
