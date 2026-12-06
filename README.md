# Crypto & DeFi Quantamental Lakehouse

Project Data Engineering đang phát triển cho danh mục mục tiêu gồm 50 tài sản crypto thuộc 5 nhóm ngành. Thiết kế kết hợp giá và orderflow từ Binance, nến ngày từ OKX để đối soát, cùng TVL, phí và doanh thu giao thức từ DefiLlama.

Hướng phân tích **quantamental** kết hợp đặc điểm định lượng của thị trường với hoạt động cơ bản của giao thức. Đầu ra dự kiến gồm insight ngành, bảng xếp hạng tài sản, báo cáo chất lượng dữ liệu và radar bất thường khi nến 5 phút đóng.

## Tiến độ

Ingestion đã ghi Raw và Bronze Parquet cho danh mục 50 mã, có watermark, replay và lịch sử thay đổi danh mục. Bốn view dbt trên DuckDB đã được đối soát với bộ Parquet ngày 05/12/2026. **Bước tiếp theo là Silver** để chuẩn hóa thời gian, tách trạng thái metric và tính các tỷ lệ có đủ dữ liệu.

| Dữ liệu đã kiểm | Số mã | Số dòng |
|---|---:|---:|
| Binance spot USDT, nến giờ | 50 | 8.400 |
| Binance spot USDT, nến ngày | 50 | 18.250 |
| OKX spot USDT, nến ngày UTC | 47 | 16.948 |
| DefiLlama, snapshot ngày 05/12 | 50 | 50 |

OKX có 47 mapping và lịch sử TAO bắt đầu từ ngày niêm yết. Có 11 trường hợp giá đóng cửa giữa hai sàn lệch ngưỡng 1%. Các metric DefiLlama thiếu vẫn giữ NULL kèm lý do. [Nghiệm thu từng mã](docs/reports/phase-1a-acceptance-2026-12-05.md)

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

## Kiến trúc

[![Sơ đồ Crypto & DeFi Lakehouse từ API qua Raw và Bronze tới Gold, dashboard và radar 5 phút](docs/diagrams/03-phuong-an-b-bang-trang.png)](docs/diagrams/03-phuong-an-b-bang-trang.svg)

Nhấn vào sơ đồ để mở bản SVG. Sơ đồ mô tả kiến trúc đích. Batch theo giờ và theo ngày đưa dữ liệu qua Raw, Bronze, Silver và Gold. Streamlit đọc bản đã công bố từ lớp Serving. Nhánh realtime dự kiến dùng `asset_baseline_7d` do batch tạo để đánh giá nến 5 phút.

| Lớp | Công nghệ và trách nhiệm |
|---|---|
| **Thu thập** | Python lấy nến Binance `1h`/`1d`, nến OKX `1Dutc` và snapshot DefiLlama theo ngày. |
| **Lưu trữ và trạng thái** | Raw lưu payload gốc trong JSONL.gz kèm SHA-256. Bronze lưu Parquet theo ngày UTC. PostgreSQL giữ watermark và trạng thái lần chạy. |
| **Xử lý và phục vụ** | dbt + DuckDB chuẩn hóa dữ liệu và dựng Gold trong thiết kế local. Streamlit đọc `gold_export` hoặc PostgreSQL Serving bằng quyền chỉ đọc. |
| **Điều phối** | Phase 1A chạy CLI trong Docker với scheduler chung tắt. Phase 1C dự kiến dùng Airflow và Cosmos trên `airflow-platform`. |
| **Realtime** | Phase 2 dự kiến nối Binance WebSocket → Redpanda → detector → bảng cảnh báo và Telegram/Discord. |

## Cấu trúc và điểm bắt đầu

| Khi cần | Đường dẫn |
|---|---|
| Theo một lượt ingest từ CLI đến Raw, Bronze và watermark | [Luồng ingestion và lệnh CLI](docs/ingestion-runbook.md) · [Code](src/ingestion/) |
| Kiểm mapping và danh mục sử dụng | [Cấu hình](config/) · [Seed 50 mã](dbt/seeds/dim_asset_universe.csv) · [DDL lịch sử](sql/state/002_universe_history.sql) |
| Truy ngược một nến đến HTTP response | [Hướng dẫn Raw với BTC](docs/raw-data-guide.md) · [Adapters](src/providers/market.py) |
| Xem model Bronze thực tế và build lại | [Model SQL/YAML](dbt/models/bronze/) · [Lệnh build](docs/bronze-implementation-guide.md) |
| Bắt đầu viết Silver | [Mẫu model và tiêu chí nghiệm thu](docs/silver-implementation-guide.md) · [Quy ước dbt](docs/dbt-development-guide.md) |
| Kiểm thử hoặc chạy Docker local | [Test và CI](docs/github.md) · [Runbook Docker](docs/docker-local.md) · [Hợp đồng shared platform](AGENTS.md) |

Bộ test offline tự tạo dữ liệu và DuckDB trong thư mục tạm. Từ root repo, sau khi cài [dependencies kiểm thử](requirements-ci.txt) vào môi trường Python 3.13 của project, chạy:

```powershell
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Các mốc sau Silver gồm Gold/Serving, DAG nghiệp vụ và dashboard. Radar nến 5 phút và triển khai cloud có thiết kế riêng trong [mục lục tài liệu](docs/README.md). [Lịch sử triển khai](HISTORY.md) · [MIT License](LICENSE)
