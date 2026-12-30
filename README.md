# QuantVision · Crypto & DeFi Quantamental Lakehouse

[**Mở dashboard**](https://quantvision.duckdns.org/) · [v0.0.1](https://github.com/PhucTruong11/crypto-quantamental-pipeline/releases/tag/v0.0.1) · [Vận hành AWS](docs/deployment.md#aws-live) · [Roadmap](tasks/roadmap.md#versions)

[**Case study · Từ nến đóng đến báo cáo Crypto & DeFi**](docs/case-study/README.md) — Câu hỏi phân tích, độ phủ chỉ số, đối soát liên sàn và lựa chọn kiến trúc.

Dự án phân tích **50 tài sản crypto thuộc 5 nhóm ngành**. Binance cung cấp giá và dòng giao dịch chủ động. OKX cung cấp giá đối chiếu. DefiLlama bổ sung TVL, phí và doanh thu. Từ đó người dùng có thể kiểm tra một mã tăng giá có đi cùng lực mua hay không, so với BTC và xem dữ liệu giao thức có đủ mới để tính điểm.

**Đọc theo nhu cầu** · [Toàn hệ thống và luồng dữ liệu](docs/architecture.md) · [Lịch chạy và xử lý lỗi](docs/airflow_orchestration_design.md) · [Cách tính và công bố](docs/dbt_medallion_design.md) · [Xem dữ liệu trên web](web/README.md)

## QuantVision trên AWS · v0.0.1

Một máy **Lightsail tại Mumbai** chạy Ubuntu 24.04, 2 vCPU, 4 GB RAM và SSD 80 GB. Airflow điều phối các lượt nạp theo giờ và ngày. Sau khi dbt kiểm tra dữ liệu, bước công bố chuyển các view PostgreSQL sang phiên bản đã kiểm toán. Dashboard đọc qua FastAPI và Caddy.

[![Sơ đồ AWS với Airflow, lake Parquet, dbt, DuckDB, Serving, web, giám sát và sao lưu S3](docs/diagrams/aws-v0.0.1.svg)](docs/diagrams/aws-v0.0.1.svg)

**Kiểm tra công khai ngày 30/12/2026 lúc 09:39 UTC.** API trả 50 mã, 18.250 dòng giá ngày và 4.500 dòng lịch sử DeFi. Hourly và Ops chốt lúc 09:00, Daily lúc 06:00 và History lúc 00:00 UTC. Các mốc này thay đổi độc lập. Radar dùng nến giờ đã đóng.

[Runbook AWS](infra/aws/README.md) · [Lịch 6 DAG](docs/airflow_orchestration_design.md) · [Kết quả nghiệm thu](HISTORY.md)

## Tiến độ

**Đã triển khai local** · Airflow điều phối Hourly, Daily và lịch sử DefiLlama qua Docker. Python lưu phản hồi nguồn và ghi Parquet. Cosmos điều phối dbt trên DuckDB. Sau khi kiểm tra, bộ công bố chuyển các view PostgreSQL sang phiên bản mới. [QuantVision](web/README.md) và [Streamlit](dashboard/README.md) dùng chung [hợp đồng đọc](dashboard/data.py). Cả hai cũng có thể mở bản sao Parquet riêng.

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
| Mã nào đủ mức nền 7 ngày? | Radar so số nến giờ có dữ liệu với cửa sổ 168 giờ, kèm tỷ trọng mua. | `asset_baseline_7d` |

Danh mục trong [seed](dbt/seeds/dim_asset_universe.csv) gồm Layer1, Layer2, DeFi, Infrastructure và Payments/Meme. Các chỉ tiêu TVL, phí và doanh thu được áp dụng theo đặc điểm từng tài sản. Giá trị thiếu được giữ cùng lý do và độ phủ để người xem diễn giải kết quả. Thiết kế screener và các câu hỏi nghiệp vụ chi tiết nằm trong [tài liệu yêu cầu](docs/requirements.md).

## Kiến trúc hệ thống

[Sơ đồ AWS v0.0.1](docs/diagrams/aws-v0.0.1.svg) thể hiện bản đang vận hành. Các poster C4 bên dưới bao gồm cả lab và phương án mở rộng. AWS chạy batch trực tiếp. Kafka và Selective Claim-Check đã được thử riêng ở P6.3. Luồng 5 phút đã nghỉ.

<details>
<summary>Xem hai poster C4 về kiến trúc tổng thể và môi trường thử nghiệm</summary>

[![Tổng quan các lớp dữ liệu và kiểm tra chất lượng](docs/diagrams/c4-suite/01-platform-overview.png)](docs/diagrams/c4-suite/01-platform-overview.svg)

[![Các dịch vụ và luồng xử lý trong môi trường thử nghiệm](docs/diagrams/c4-suite/04-deployment-and-runtime-topology.png)](docs/diagrams/c4-suite/04-deployment-and-runtime-topology.svg)

</details>

**Bộ sơ đồ C4 đầy đủ ([c4-suite](docs/diagrams/c4-suite/README.md)):** [01 Overview (SVG)](docs/diagrams/c4-suite/01-platform-overview.svg) · [02 System Master](docs/diagrams/c4-suite/02-system-architecture-overview.svg) · [02a Layers 1–2](docs/diagrams/c4-suite/02a-system-architecture-layers-1-2.svg) · [02b Layer 3 Serving & Ops](docs/diagrams/c4-suite/02b-system-architecture-layer-3-serving-web-ops.svg) · [03 Table Lineage (50+ bảng)](docs/diagrams/c4-suite/03-medallion-and-wap-table-lineage.svg) · [04 Deployment Topology](docs/diagrams/c4-suite/04-deployment-and-runtime-topology.svg) · [05 WAP Sequence & ERD](docs/diagrams/c4-suite/05-wap-sequence-and-erd.md) · [Tất cả sơ đồ](docs/diagrams/README.md)

| Phân vùng | Trách nhiệm và ranh giới |
|---|---|
| Nguồn và thu thập | Python chốt version danh mục, đọc watermark từng mã/dataset, phân trang API và lưu response gốc cùng SHA-256 để replay. |
| Kiểm tra và lưu trữ | Validator kiểm nến đóng, UTC, Decimal và OHLC. Dòng hợp lệ được hợp nhất theo khóa trong Bronze Parquet. Dòng lỗi đi vào quarantine. |
| Biến đổi dữ liệu | dbt đọc Bronze qua bốn view. Silver chuẩn hóa và giữ lịch sử mã rời danh mục. Gold tạo chỉ tiêu orderflow, tương quan với BTC, screener và baseline 7 ngày. |
| Kiểm định và công bố | Cổng Write–Audit–Publish kiểm khóa, độ mới và đối soát giữa nguồn. Khi test mức lỗi thất bại, người dùng tiếp tục đọc bản đã công bố gần nhất. |
| Serving và phân tích | FastAPI phục vụ QuantVision. Streamlit đọc riêng. Hai giao diện chỉ đọc Serving hoặc bản preview được chọn trước. |
| [Batch + Kafka](tasks/batch-kafka-plan.md) | AWS chạy batch. [Lab P6.3](docs/kafka_streaming_design.md) phát sự kiện sau khi công bố Serving. [Radar](https://quantvision.duckdns.org/#radar) dùng mức nền theo giờ. |
| Điều phối, state và vận hành | Airflow/Cosmos điều phối batch. PostgreSQL lưu version danh mục, run log và watermark sau khi Bronze đã ghi bền vững. Docker, CI, watchdog và backup hỗ trợ các lớp trên. |

[Thiết kế luồng dữ liệu](docs/architecture.md) · [Mô hình dbt](docs/dbt_medallion_design.md) · [Kế hoạch Kafka](tasks/batch-kafka-plan.md) · [Triển khai local và cloud](docs/deployment.md)

### Các phiên bản tiếp theo

| Phiên bản | Ưu tiên |
|---|---|
| v0.0.2 | Theo dõi 72 giờ, thử phục hồi từ S3, kiểm tra cảnh báo và tốc độ web |
| v0.1.0 | Phân tích nhân tố, rủi ro và backtest theo thời gian |
| v0.2.0 | MLflow, quản lý phiên bản mô hình và theo dõi sai số |
| v0.3.0 | AI Harness truy vấn dữ liệu theo quyền đọc, dẫn nguồn và kiểm soát chi phí |

Xem [tiêu chí nghiệm thu mỗi phiên bản](tasks/roadmap.md#versions) và [thiết kế ML và AI](docs/ai_ml_harness.md).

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

Để kiểm tra dữ liệu đã công bố, xem [QuantVision Serving](web/README.md#đọc-bản-đã-công-bố) hoặc [Streamlit](dashboard/README.md). Bản preview phải được xuất riêng. [Mục lục tài liệu](docs/README.md) · [Lịch sử triển khai](HISTORY.md) · [MIT License](LICENSE)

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
