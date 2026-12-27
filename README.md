# Crypto & DeFi Quantamental Lakehouse

[**Case study · Từ nến đóng đến báo cáo Crypto & DeFi**](docs/case-study/README.md) — Câu hỏi phân tích, độ phủ chỉ số, đối soát liên sàn và lựa chọn kiến trúc.

Project Data Engineering đang phát triển cho danh mục mục tiêu gồm 50 tài sản crypto thuộc 5 nhóm ngành. Thiết kế kết hợp giá và orderflow từ Binance, nến ngày từ OKX để đối soát, cùng TVL, phí và doanh thu giao thức từ DefiLlama.

Hướng phân tích **quantamental** kết hợp đặc điểm định lượng của thị trường với hoạt động cơ bản của giao thức. Đầu ra dự kiến gồm insight ngành, bảng xếp hạng tài sản, báo cáo chất lượng dữ liệu và radar bất thường khi nến 5 phút đóng.

## Tiến độ

Ingestion đã ghi Raw và Bronze Parquet cho danh mục 50 mã, có watermark PostgreSQL, replay 0-HTTP và lịch sử thay đổi danh mục. Trên DuckDB, toàn bộ tầng **Bronze, Silver, Gold và Ops** (4 Bronze views, Seed 50 mã, SCD2 Snapshot `snap_dim_asset`, 6 bảng Silver, 11 bảng Gold gồm `fact_defillama_history` hồi cứu 90 ngày, 2 bảng `ops_*` và Freshness 2 lớp) đã triển khai và kiểm chứng **403/405 mục đạt, 2 cảnh báo (`main_audit`), 0 lỗi** tại mốc chốt `26/12/2026 07:00 UTC`. 5 DAG Airflow (`crypto_quant_*`, gồm Cosmos `DbtTaskGroup` 23 node cho daily) đã vận hành và nghiệm thu trên shared `airflow-platform`.

[Dashboard Streamlit](dashboard/README.md) và [QuantVision](web/README.md) (React + FastAPI với 20 màn hình thị trường, phân tích Quant và hệ thống, hỗ trợ tiếng Việt/English, bố cục kéo thả và sơ đồ luồng dữ liệu tương tác) đã hỗ trợ cả bản xem thử cục bộ (`preview`) lẫn **PostgreSQL Serving (Write–Audit–Publish)** qua `crypto_quant_reader` ([sql/serving/](sql/serving/), [src/load/](src/load/), đã kiểm chứng E2E trên PostgreSQL 16 cô lập và nối `publish_hourly`/`publish_daily` vào DAG Airflow). Bản xem thử không đi kèm dữ liệu trong Git.

| Dữ liệu đã kiểm | Số mã | 05/12 | 12/12 | 26/12 (07:00 UTC) |
|---|---:|---:|---:|---:|
| Binance spot USDT, nến giờ (`1h`) | 50 | 8.400 | 17.200 | 108.350 |
| Binance spot USDT, nến ngày (`1d`) | 50 | 18.250 | 18.600 | 19.300 |
| OKX spot USDT, nến ngày UTC (`1Dutc`) | 47 | 16.948 | 17.277 | 17.935 |
| DefiLlama, snapshot theo ngày nhận | 50 | 50 | 100 | 200 |
| DefiLlama, lịch sử hồi cứu 90 ngày (tách riêng) | 50 | — | — | 4.500 |

OKX có 47 mapping và lịch sử TAO bắt đầu từ ngày niêm yết (`14/17.935` cặp giá đóng cửa lệch > 1% giữa hai sàn, lưu trong `main_audit`). Các metric DefiLlama thiếu giữ NULL kèm lý do; 200 snapshot thực thu được tách riêng với `fact_defillama_history` để chống look-ahead. [Nghiệm thu 05/12](docs/reports/phase-1a-acceptance-2026-12-05.md) · [Nhật ký chốt sổ 26/12](HISTORY.md) · [Lộ trình tiếp theo](tasks/roadmap.md)

## Insight mà project hướng tới

| Câu hỏi phân tích | Dữ liệu và cách đo dự kiến | Đầu ra |
|---|---|---|
| Giá và hoạt động giao thức đang thay đổi cùng chiều hay phân kỳ? | So sánh return, TVL, phí và doanh thu 7/30 ngày trên các khoảng dữ liệu đủ độ phủ. | `insight_sector`, `fact_protocol_fundamental` |
| Giao thức nào tạo nhiều phí so với lượng vốn đang sử dụng? | Đối chiếu `Fee/TVL`, phí và doanh thu trong cùng ngành, cùng đơn vị và cửa sổ thời gian. | Nhóm chỉ tiêu hiệu suất vốn và định giá tương đối |
| Tài sản nào có phần biến động riêng sau khi điều chỉnh theo BTC? | Ước tính beta và tương quan 30 ngày, tính residual return theo beta đã ước tính. | `fact_sector_correlation` |
| Dòng giao dịch mua chủ động tập trung ở đâu và khi nào? | Tính `taker_buy_ratio`, giá trị giao dịch trung bình từ quote volume/trade count và nhóm giờ UTC theo phiên Á–Âu–Mỹ. | `feature_orderflow_1h` |
| Tài sản nào nổi bật trong cùng nhóm ngành? | Xếp hạng percentile theo momentum, taker flow, liquidity, low volatility, fees và Fee/TVL. Trả kèm `data_completeness` và trạng thái `RANKED`, `PARTIAL`, `NOT_RANKABLE`. | `screener_score` |
| Số liệu đang xem mới đến đâu và đáng tin cậy đến mức nào? | Theo dõi freshness, khoảng thiếu, khóa trùng, mã stale, đối soát nến `1h`/`1d` và Binance/OKX. | `pipeline_health`, màn hình Data Quality & Pipeline Ops |
| Mã nào vừa xuất hiện nến 5 phút có giá hoặc volume bất thường? | Phase 2 đối chiếu nến đóng với baseline 7 ngày do batch công bố, lưu loại tín hiệu và thời điểm phát hiện. | Live 5m Anomaly Radar, `realtime_alerts` |

Danh mục dự kiến gồm Layer1, Layer2, DeFi, Infrastructure và Payments/Meme. Các chỉ tiêu TVL, phí và doanh thu được áp dụng theo đặc điểm từng tài sản. Giá trị thiếu được giữ cùng lý do và độ phủ để người xem diễn giải kết quả. Thiết kế screener và các câu hỏi nghiệp vụ chi tiết nằm trong [tài liệu yêu cầu](docs/requirements.md).

## Kiến trúc hệ thống

[![Crypto & DeFi Quantamental Platform: overview — toàn cảnh 3 lớp Data Platform (DP1–DP4 và làn streaming 5 phút), Analytics/UI & Replay, Observability/Cloud Promotion và 7 trụ cột hạ tầng dùng chung.](docs/diagrams/04-overview.png)](docs/diagrams/04-overview.svg)

Sơ đồ mô tả **kiến trúc đích hoàn chỉnh** kèm nhãn phân biệt phần đã nghiệm thu (`Phase 1A + Bronze/Silver/Gold/Ops + Airflow/Cosmos`) với các phase kế tiếp (`Serving WAP`, `Phase 2` streaming 5 phút và `Phase 3` Cloud).

[Mở Overview dạng vector](docs/diagrams/04-overview.svg) · [System diagram (25 luồng)](docs/diagrams/05-system-diagram.svg) · [System diagram chi tiết](docs/diagrams/10-system-diagram-detailed.svg) · [Deployment Local → Cloud](docs/diagrams/06-deployment-topology.svg) · [CI/CD, WAP & Fault Recovery](docs/diagrams/07-ci-cd-recovery.svg) · [Tất cả sơ đồ](docs/diagrams/README.md)

| Phân vùng | Trách nhiệm và ranh giới |
|---|---|
| Nguồn và thu thập | Python chốt version danh mục, đọc watermark từng mã/dataset, phân trang API và lưu response gốc cùng SHA-256 để replay. |
| Kiểm tra và lưu trữ | Validator kiểm nến đóng, UTC, Decimal và OHLC. Dòng hợp lệ được hợp nhất theo khóa trong Bronze Parquet. Dòng lỗi đi vào quarantine. |
| Biến đổi dữ liệu | dbt đọc Bronze qua bốn view. Silver chuẩn hóa và giữ lịch sử mã rời danh mục. Gold tạo chỉ tiêu orderflow, tương quan với BTC, screener và baseline 7 ngày. |
| Kiểm định và công bố | Cổng Write–Audit–Publish kiểm khóa, độ mới và đối soát giữa nguồn. Khi test mức lỗi thất bại, người dùng tiếp tục đọc bản đã công bố gần nhất. |
| Serving và phân tích | PostgreSQL Serving và Gold Parquet cung cấp dữ liệu chỉ đọc cho Streamlit. Dashboard hiển thị cả chỉ tiêu và độ phủ dữ liệu. |
| Xử lý sự kiện | Binance WebSocket → Redpanda → detector. Detector so nến với baseline, upsert cảnh báo theo khóa và chuyển message lỗi sang DLQ trước khi xác nhận offset. |
| Điều phối, state và vận hành | Airflow/Cosmos điều phối batch. PostgreSQL lưu version danh mục, run log và watermark sau khi Bronze đã ghi bền vững. Docker, CI, watchdog và backup hỗ trợ các lớp trên. |

[Thiết kế luồng dữ liệu](docs/architecture.md) · [Mô hình dbt](docs/dbt_medallion_design.md) · [Hợp đồng realtime](docs/kafka_streaming_design.md) · [Triển khai local và cloud](docs/deployment.md)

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

Xem [dashboard Streamlit trên bản sao Gold](dashboard/README.md). Các bước tiếp theo gồm công bố Serving và DAG nghiệp vụ. Radar nến 5 phút và triển khai cloud có thiết kế riêng trong [mục lục tài liệu](docs/README.md). [Lịch sử triển khai](HISTORY.md) · [MIT License](LICENSE)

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
