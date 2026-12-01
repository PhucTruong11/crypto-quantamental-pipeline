# Crypto & DeFi Quantamental Lakehouse

Project Data Engineering đang phát triển cho danh mục mục tiêu gồm 50 tài sản crypto thuộc 5 nhóm ngành. Thiết kế kết hợp giá và orderflow từ Binance, nến ngày từ OKX để đối soát, cùng TVL, phí và doanh thu giao thức từ DefiLlama.

Hướng phân tích **quantamental** kết hợp đặc điểm định lượng của thị trường với hoạt động cơ bản của giao thức. Đầu ra dự kiến gồm insight ngành, bảng xếp hạng tài sản, báo cáo chất lượng dữ liệu và radar bất thường khi nến 5 phút đóng.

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

Danh mục dự kiến gồm Layer1, Layer2, DeFi, Infrastructure và Payments/Meme. Các chỉ tiêu TVL, phí và doanh thu được áp dụng theo đặc điểm từng tài sản. Giá trị thiếu được giữ cùng lý do và độ phủ để người xem diễn giải kết quả. Thiết kế screener và các câu hỏi nghiệp vụ chi tiết nằm trong [tài liệu yêu cầu](docs/VN_stock_pipeline_requirements.md).

## Kiến trúc

[![Sơ đồ Crypto & DeFi Lakehouse từ API qua Raw và Bronze tới Gold, dashboard và radar 5 phút](docs/diagrams/03-phuong-an-b-bang-trang.png)](docs/diagrams/03-phuong-an-b-bang-trang.svg)

Nhấn vào sơ đồ để mở bản SVG. Sơ đồ mô tả kiến trúc đích. Batch theo giờ và theo ngày đưa dữ liệu qua Raw, Bronze, Silver và Gold. Streamlit đọc bản đã công bố từ lớp Serving. Nhánh realtime dự kiến dùng `asset_baseline_7d` do batch tạo để đánh giá nến 5 phút.

| Lớp | Công nghệ và trách nhiệm |
|---|---|
| **Thu thập** | Python lấy nến Binance `1h`/`1d`, nến OKX `1Dutc` và snapshot DefiLlama theo ngày. |
| **Lưu trữ và trạng thái** | Raw lưu payload gốc trong JSONL.gz kèm SHA-256. Bronze lưu Parquet theo ngày UTC. PostgreSQL giữ watermark và trạng thái lần chạy. |
| **Xử lý và phục vụ** | dbt + DuckDB chuẩn hóa dữ liệu và dựng Gold trong thiết kế local. Streamlit đọc `gold_export` hoặc PostgreSQL Serving bằng quyền chỉ đọc. |
| **Điều phối** | Phase 1A dự kiến chạy CLI trong Docker với scheduler chung tắt. Phase 1C dùng Airflow và Cosmos trên `airflow-platform`. |
| **Realtime** | Phase 2 dự kiến nối Binance WebSocket → Redpanda → detector → bảng cảnh báo và Telegram/Discord. |

## Trạng thái triển khai

- **Hạ tầng local đã kiểm chứng ngày 29/11/2026.** Airflow chạy thành công một DAG thủ công để kiểm tra quyền PostgreSQL, build model mẫu bằng dbt/DuckDB và đọc lại kết quả Parquet. Streamlit kết nối được bằng tài khoản reader, Redpanda đã qua kiểm tra gửi và nhận message. [Runbook Docker](docs/docker-local.md)
- **Kết nối nguồn đã qua preflight từ Docker.** Tài liệu ghi nhận Binance trả dữ liệu nến `1h`/`1d`, OKX trả nến `1Dutc`, DefiLlama trả bốn response bulk. Việc ghi và đối soát dữ liệu nghiệp vụ thuộc Phase 1A. [Thiết kế ingestion](docs/ingestion_design.md)
- **CI đã chạy thành công trên GitHub ngày 01/12/2026.** Ba job kiểm Python/dbt fixture, Docker runtime với PostgreSQL tạm và secret trong lịch sử Git. [Kết quả CI](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/46599027541)
- **Phase 1A có kế hoạch triển khai.** Mục tiêu là ghi dữ liệu thật vào Raw/Bronze, kiểm watermark, khoảng thiếu và kết quả chạy lại. Các module ingestion và model nghiệp vụ đang ở giai đoạn chuẩn bị cấu trúc. [Kế hoạch Phase 1A](docs/phase-1a-plan-2026-11-30.md)

## Nguồn và hợp đồng dữ liệu

| Nguồn | Dataset dự kiến | Quy ước cần giữ |
|---|---|---|
| Binance REST | OHLCV và orderflow `1h`, `1d` | Chỉ ghi nến đã đóng, giữ định danh venue/symbol/interval và phân biệt base volume với quote volume. |
| OKX REST | Nến ngày dùng đối soát | Dùng `1Dutc`, `confirm=1` và so các cặp đủ điều kiện trên cùng ngày UTC. |
| DefiLlama | Snapshot protocol/chain TVL, fees, revenue | Lưu thời điểm quan sát, mapping chain/protocol và quy tắc tổng hợp cấp cha/con. |
| Binance WebSocket | Nến `5m` ở Phase 2 | Chỉ phát nến đóng, định danh sự kiện nhất quán và xử lý message lặp khi retry. |

Raw dự kiến giữ response gốc cùng checksum và thời điểm thu thập để replay. Bronze dùng Parquet theo ngày UTC của sự kiện đối với nến và ngày quan sát đối với snapshot. Khóa merge của nến trong từng dataset là `(symbol, interval, bar_ts)` cùng phạm vi nguồn tương ứng. Watermark theo mã/dataset chỉ tiến sau khi dữ liệu liên quan đã ghi thành công. Các phép thử Phase 1A sẽ đối chiếu số dòng, tập khóa, khoảng thiếu và checksum nghiệp vụ sau rerun/replay.

Gold được thiết kế theo Write–Audit–Publish. Sau khi kiểm tra chất lượng đạt, bước publish đưa dữ liệu sang Serving/Parquet cho dashboard đọc bằng quyền reader. Chi tiết grain và model nằm trong [thiết kế dbt](docs/dbt_medallion_design.md).

## Cấu trúc repository

Các thư mục chứa `.gitkeep` đang giữ chỗ cho implementation. Cấu trúc dùng dbt project tại `dbt/` và DAG tại `infra/dags/` theo runtime hiện có.

```text
crypto-quantamental-pipeline/
├── .github/                 # Workflow CI, Dependabot, mẫu PR và issue
├── config/                  # Cấu hình pipeline dự kiến
├── src/
│   ├── common/              # Config, logging, retry, rate limit, lake writer
│   ├── providers/           # Adapter Binance, OKX và DefiLlama
│   ├── ingestion/           # Validator, batch runner, CLI và state store
│   ├── load/                # Publish Gold sang Serving/Parquet
│   └── streaming/           # Producer, consumer và detector ở Phase 2
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml         # Target dev và smoke hiện có
│   ├── models/
│   │   ├── platform_probe.sql  # Model fixture đã chạy
│   │   ├── bronze/          # Views đọc Bronze Parquet
│   │   ├── silver/          # Chuẩn hóa, dedupe và mapping
│   │   ├── gold/            # Facts, features và insight marts
│   │   └── ops/             # Models theo dõi sức khỏe dữ liệu
│   ├── seeds/               # Danh mục tài sản, mapping và trọng số
│   ├── snapshots/           # Lịch sử thay đổi dimension
│   ├── macros/              # Macro dùng chung và khác biệt adapter
│   └── tests/               # Singular tests và đối soát SQL
├── sql/
│   ├── state/               # DDL watermark, task state và run log
│   └── serving/             # DDL Serving và bảng cảnh báo
├── dashboard/               # Ứng dụng phân tích Streamlit dự kiến
├── infra/
│   ├── runtime/             # Entrypoint, DB guard, smoke check và UI hiện có
│   ├── dags/                # DAG kiểm chứng; DAG nghiệp vụ bổ sung theo phase
│   ├── platform.overlay.yaml
│   └── ...                  # Công cụ khởi tạo env và đăng ký project
├── tests/
│   ├── unit/                # Unit tests hiện có và test nghiệp vụ theo phase
│   ├── fixtures/
│   │   ├── binance/
│   │   ├── okx/
│   │   └── defillama/
│   ├── integration/         # Kiểm thử giữa các thành phần dự kiến
│   ├── ci/                  # PostgreSQL fixture và kiểm quyền reader
│   └── test_dbt_smoke.py    # Build lại fixture và đọc Parquet
├── scripts/                 # Công cụ backfill, replay và kiểm chứng dự kiến
├── docs/
│   ├── adr/                 # Nhật ký quyết định kiến trúc
│   ├── diagrams/            # SVG và PNG kiến trúc
│   └── ...                  # Thiết kế, runbook và plan theo phase
├── .local/                  # Dữ liệu, credentials và môi trường local ngoài Git
├── .env.example
├── compose.yaml
├── Dockerfile
├── platform.ps1
├── pyproject.toml
├── requirements.txt
├── requirements-ci.txt
├── LICENSE
└── README.md
```

`dbt/seeds/` là vị trí dành cho danh mục tài sản và trọng số khi triển khai. Các file cấu hình, adapter, CLI, model SQL và fixture nghiệp vụ sẽ được thêm khi có logic tương ứng. Dữ liệu runtime nằm dưới `.local/lake` và `.local/duckdb`, được quản lý theo runbook local.

## Chạy local

Project dùng lại warehouse PostgreSQL của `airflow-platform` qua mạng `laplaptech-lab`. Database `crypto_quant_dev`, runtime image và lake thuộc riêng project. `.env.example` mô tả biến cấu hình. `.env` và credentials trong `.local/` được giữ ngoài Git.

- Đọc cách chuẩn bị môi trường, chạy kiểm tra runtime và vận hành từng service. [Runbook Docker](docs/docker-local.md)
- Đọc các giới hạn tài nguyên, quyền truy cập và cách phối hợp với project dùng chung scheduler. [Quy ước tích hợp platform](AGENTS.md)

### Kiểm thử code và dbt fixture

Chuẩn bị Python 3.13 và `uv`, rồi chạy từ root repo bằng PowerShell. Bộ test dùng DB guard giả lập và target dbt `smoke` với file DuckDB/Parquet trong thư mục tạm.

```powershell
uv venv .local/ci-venv --python 3.13
uv pip install --python .local/ci-venv/Scripts/python.exe -r requirements-ci.txt
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

### Kiểm chứng runtime trên shared platform

Đọc runbook và chuẩn bị Docker, warehouse cùng cấu hình project trước khi chạy lệnh sau. Target là database `crypto_quant_dev` và lake riêng của Crypto. Bài smoke tạo fixture tạm, thử transaction rollback, build model mẫu và đối chiếu Parquet.

```powershell
docker compose --profile tools run --rm --no-deps runtime
```

Phase 1A dùng cửa sổ thử nghiệm với scheduler chung tắt. Thực hiện checklist scheduler, target/window và kiểm soát writer trong [plan Phase 1A](docs/phase-1a-plan-2026-11-30.md). Lệnh runtime hiện tại chạy bài kiểm chứng hạ tầng đã có.

## Lộ trình

| Phase | Kết quả dự kiến | Bằng chứng nghiệm thu |
|---|---|---|
| 1A | Ingestion thật từ Binance, OKX, DefiLlama vào Raw/Bronze và PostgreSQL state | Watermark đúng, phát hiện khoảng thiếu, 0 khóa trùng, replay cùng Raw cho checksum nghiệp vụ khớp, phục hồi sau lỗi ghi. |
| 1B | dbt Bronze/Silver/Gold và các chỉ tiêu quantamental | Grain/key đúng, đối soát nguồn, xử lý NULL và kiểm cổng publish khi test lỗi. |
| 1C | DAG nghiệp vụ, Cosmos, publish và dashboard phân tích | Lịch chạy có kiểm soát, reader truy cập đúng scope, dashboard hiển thị thời điểm dữ liệu và độ phủ. |
| 2 | Live 5m Anomaly Radar | Reconnect, xử lý lặp, baseline freshness, DLQ và phát hiện cảnh báo trên fixture. |
| 3 | Cloud staging rồi production | Đối chiếu kết quả local/cloud, diễn tập backup/restore và rollback, đo chi phí và độ trễ thực tế. |

## GitHub và kiểm thử

Workflow `CI` kiểm Python, dbt/DuckDB fixture, Docker runtime với PostgreSQL tạm và secret trong lịch sử Git. Các mẫu PR/issue hỗ trợ ghi bằng chứng kiểm thử và công việc theo phase. [Hướng dẫn GitHub và phạm vi CI](docs/github.md)

CI hiện kiểm chứng các đường chạy hạ tầng và fixture trong repo. Test ingestion, đối soát nghiệp vụ, DagBag đầy đủ và phát hành cloud sẽ được bổ sung theo lộ trình.

## Tài liệu thiết kế

[Mục lục](docs/README.md) · [Yêu cầu](docs/VN_stock_pipeline_requirements.md) · [Ingestion](docs/ingestion_design.md) · [dbt Medallion](docs/dbt_medallion_design.md) · [Airflow và Cosmos](docs/airflow_orchestration_design.md) · [Realtime](docs/kafka_streaming_design.md) · [Triển khai](docs/VN_stock_pipeline_deployment_architecture.md)

## License

Mã nguồn và tài liệu do project cung cấp được phát hành theo [MIT License](LICENSE). Dữ liệu từ Binance, OKX và DefiLlama được sử dụng theo điều kiện của từng nhà cung cấp.
