# QuantVision · Crypto & DeFi Quantamental Lakehouse

[**Mở dashboard**](https://quantvision.duckdns.org/) · [v0.0.1](https://github.com/PhucTruong11/crypto-quantamental-pipeline/releases/tag/v0.0.1) · [Vận hành AWS](docs/deployment.md#aws-live) · [Roadmap](tasks/roadmap.md#versions)

[**Case study · Từ nến đóng đến báo cáo Crypto & DeFi**](docs/case-study/README.md) — Câu hỏi phân tích, độ phủ chỉ số, đối soát liên sàn và lựa chọn kiến trúc.

Dự án phân tích **50 tài sản crypto thuộc 5 nhóm ngành**. Binance cung cấp giá và dòng giao dịch chủ động. OKX cung cấp giá đối chiếu. DefiLlama bổ sung TVL, phí và doanh thu. Từ đó người dùng có thể kiểm tra một mã tăng giá có đi cùng lực mua hay không, so với BTC và xem dữ liệu giao thức có đủ mới để tính điểm.

**Đọc theo nhu cầu** · [Toàn hệ thống và luồng dữ liệu](docs/architecture.md) · [Lịch chạy và xử lý lỗi](docs/airflow_orchestration_design.md) · [Cách tính và công bố](docs/dbt_medallion_design.md) · [Xem dữ liệu trên web](web/README.md)

## QuantVision trên AWS

Một máy **Lightsail tại Mumbai** chạy Ubuntu 24.04, 2 vCPU, 4 GB RAM và SSD 80 GB. Airflow điều phối các lượt nạp theo giờ (kèm quyền chọn Deribit BTC/ETH), theo ngày và lịch sử DeFi. Sau khi dbt kiểm tra dữ liệu, bước công bố chuyển các view PostgreSQL sang phiên bản đã kiểm toán. Dashboard React/FastAPI (hỗ trợ 4H/1D, Max Pain, truy vết phát hành `ReleaseLineage` và bộ theme Noir/Glass/Eclipse/Seafoam) đọc qua Caddy HTTPS.

**Kiểm tra công khai ngày 01/01/2027 lúc 01:12 UTC (`main @ 4652156`).** API trả 50 mã, 18.350 dòng giá ngày, 10.550 dòng giá giờ, 4.500 dòng lịch sử DeFi và 1.722 hợp đồng quyền chọn Deribit (`978 BTC`, `744 ETH`). Hourly, Ops và Deribit chốt lúc 01:00 UTC, Daily lúc 00:00 UTC và History ngày 31/12/2026 (`186/186` chuỗi cấu hình `FRESH`, `0` cảnh báo Prometheus). Các mốc này thay đổi độc lập.

**Mốc so sánh trước tối ưu** · 11 lượt Hourly trên AWS ngày 01/01/2027 từ 13:05 đến 23:05 UTC đều thành công. [Số đo trước khi thay truy vấn](docs/reports/hourly-publish.md) ghi nhận p95 của task publish là 209,4 giây, của DAG là 407,0 giây.

[Sơ đồ C4](#c4) · [Runbook AWS](infra/aws/README.md) · [Kiểm chứng vận hành v0.0.2](docs/operations.md) · [Lịch 6 DAG](docs/airflow_orchestration_design.md) · [Kết quả nghiệm thu](HISTORY.md)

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

<a id="c4"></a>
## Kiến trúc hệ thống · C4

Chọn một poster để mở bản SVG. [Danh mục C4](docs/diagrams/c4-suite/README.md) có thông tin chi tiết về từng sơ đồ.

AWS chạy batch trực tiếp. Kafka và Selective Claim-Check thuộc môi trường thử nghiệm P6.3. Luồng 5 phút đã dừng. Hai poster 07 và 08 mô tả kế hoạch phát triển.

### 01 · Tổng quan nền tảng Crypto và DeFi

[![Tổng quan nền tảng Crypto và DeFi](docs/diagrams/c4-suite/01-platform-overview.png)](docs/diagrams/c4-suite/01-platform-overview.svg)

### 02 · Kiến trúc hệ thống và các lớp dịch vụ

[![Kiến trúc hệ thống và các lớp dịch vụ](docs/diagrams/c4-suite/02-system-architecture-overview.png)](docs/diagrams/c4-suite/02-system-architecture-overview.svg)

### 04 · Triển khai Docker và kết nối giữa các dịch vụ

[![Triển khai Docker và kết nối giữa các dịch vụ](docs/diagrams/c4-suite/04-deployment-and-runtime-topology.png)](docs/diagrams/c4-suite/04-deployment-and-runtime-topology.svg)

### 05 · Công bố, khôi phục và quan hệ giữa các bảng

[Xem tài liệu WAP và ERD](docs/diagrams/c4-suite/05-wap-sequence-and-erd.md)

#### Công bố một phiên bản dữ liệu

```mermaid
sequenceDiagram
    autonumber
    participant AF as Airflow DAG<br/>(publish_hourly / daily)
    participant DUCK as DuckDB 2.0 Catalog<br/>(read-only, flock -s)
    participant WAP as WAP Publisher CLI<br/>(src/load/wap.py · owner.env)
    participant PG_ST as PostgreSQL · state.*<br/>(private, owner RW)
    participant PG_SV as PostgreSQL · serving.*<br/>(15 RO views)
    participant WEB as QuantVision<br/>(reader.env · REPEATABLE READ)

    AF->>WAP: Run container (mode=publish, no /data/lake)
    WAP->>DUCK: Acquire kernel flock --shared
    WAP->>PG_ST: pg_try_advisory_lock("crypto_quant:serving_publish")
    Note over WAP,PG_ST: Chống 2 lượt publish chạy đè nhau

    WAP->>DUCK: Extract Gold + Ops marts (exact Decimal sums + SHA-256)
    WAP->>PG_ST: SELECT state.p1a50_ingestion_watermark (197 series)
    WAP->>PG_ST: Check monotonicity & release_id collision

    alt Vi phạm đơn điệu hoặc trùng release_id khác checksum
        WAP-->>AF: Raise StaleReleaseError / ReleaseCollisionError (exit != 0)
        Note over PG_SV,WEB: serving_active_release giữ nguyên v1
    else Hợp lệ -> Giai đoạn WRITE (STAGED)
        WAP->>PG_ST: INSERT state.serving_releases (status='STAGED')
        WAP->>PG_ST: COPY rows -> state.serving_* (gắn release_id=v2)

        par Người dùng vẫn đọc bình thường trong lúc đang COPY
            WEB->>PG_SV: BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY (5s)
            PG_SV->>PG_ST: JOIN state.serving_active_release (vẫn trỏ v1)
            PG_SV-->>WEB: 100% dữ liệu nhất quán của v1 (0 dòng STAGED)
        end

        Note over WAP,PG_ST: Giai đoạn AUDIT (2-way parity & cross-table)
        WAP->>PG_ST: So khớp row_count, exact Decimal SUM, aligned as_of_dt, no future

        alt Audit thất bại hoặc lỗi kết nối giữa chừng
            WAP->>PG_ST: UPDATE state.serving_releases SET status='FAILED', error_message=...
            WAP-->>AF: Raise AuditFailedError (exit != 0)
            Note over PG_SV,WEB: Reader không thấy lỗi, tiếp tục đọc 100% v1
        else 100% Audit đạt -> Giai đoạn PUBLISH (1 Transaction)
            rect rgb(236, 253, 245)
                WAP->>PG_ST: BEGIN TX
                WAP->>PG_ST: UPDATE serving_releases SET status='PUBLISHED', published_seq=nextval(...)
                WAP->>PG_ST: UPSERT serving_active_release (scope -> v2)
                WAP->>PG_ST: INSERT serving_release_events (action='PUBLISH', v1 -> v2)
                WAP->>PG_ST: COMMIT TX
            end
            WAP->>PG_ST: Prune old releases (--keep-releases 5, ON DELETE CASCADE)
            WEB->>PG_SV: Request mới -> JOIN serving_active_release (trỏ v2)
            PG_SV-->>WEB: 100% dữ liệu nhất quán của v2 (0 mixed dates)
        end
    end

    WAP->>PG_ST: pg_advisory_unlock("crypto_quant:serving_publish")
    WAP->>DUCK: Release flock --shared
```

#### Quay lại phiên bản trước

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator CLI<br/>(src.load.cli rollback)
    participant PG_ST as PostgreSQL · state.*<br/>(owner.env)
    participant PG_SV as PostgreSQL · serving.*<br/>(15 RO views)
    participant WEB as QuantVision<br/>(reader.env)

    OP->>PG_ST: pg_try_advisory_lock("crypto_quant:serving_publish")
    OP->>PG_ST: Tìm bản PUBLISHED gần nhất trước v2 (vd: v1 trong keep-5)
    OP->>PG_ST: Kiểm tra backing tables của v1 còn nguyên đủ dòng

    rect rgb(255, 245, 245)
        OP->>PG_ST: BEGIN TX
        OP->>PG_ST: UPDATE serving_active_release SET release_id=v1
        OP->>PG_ST: UPDATE serving_releases SET status='ROLLED_BACK' WHERE release_id=v2
        OP->>PG_ST: INSERT serving_release_events (action='ROLLBACK', v2 -> v1, reason)
        OP->>PG_ST: COMMIT TX (< 1 giây · 0 re-ingest · 0 dbt rebuild)
    end

    OP->>PG_ST: pg_advisory_unlock(...)
    WEB->>PG_SV: Next GET /api/dashboard (sau cache 60s hoặc restart)
    PG_SV-->>WEB: Quay lại 100% bản v1 sạch
```

#### Các bảng Gold và Ops trên DuckDB

```mermaid
erDiagram
    dim_asset {
        text symbol PK
        text sector
        boolean is_active
        text okx_inst_id
        text defillama_slug
        date listing_date_utc
    }

    dim_time_spine_1h {
        timestamptz bar_ts PK
        date bar_date
        text session_bucket
    }

    fact_price_1h {
        text symbol PK,FK
        timestamptz bar_ts PK,FK
        decimal close
        decimal quote_asset_volume
        double pct_return_1h
    }

    feature_orderflow_1h {
        text symbol PK,FK
        timestamptz bar_ts PK,FK
        text session_bucket
        boolean is_missing
        double taker_buy_ratio
        decimal net_taker_flow_usd
        double vol_zscore_24h
    }

    asset_baseline_7d {
        text symbol PK,FK
        timestamptz as_of_bar_ts
        int bars_available_7d
        text baseline_status
        double avg_vol_5m_usd
        double hourly_ret_std_7d
    }

    fact_price_daily {
        text symbol PK,FK
        date bar_date PK
        decimal close
        decimal okx_close
        double okx_close_diff_pct
        boolean has_okx_reconciliation
    }

    feature_technical_daily {
        text symbol PK,FK
        date bar_date PK
        double ret_7d
        double ret_30d
        double ma_7
        double ma_30
        double vol_30d_ann
        double drawdown_90d
    }

    fact_protocol_fundamental {
        text symbol PK,FK
        date snapshot_dt PK
        decimal tvl_usd
        decimal fees_30d_usd
        decimal revenue_30d_usd
        double fee_tvl_ann
        text fundamental_tier
    }

    fact_defillama_history {
        text symbol PK,FK
        date metric_date PK
        decimal tvl_usd
        decimal fees_30d_usd
        decimal revenue_30d_usd
        text tvl_status
    }

    fact_sector_correlation {
        text symbol PK,FK
        date as_of_dt PK
        int pair_days_30d
        double corr_vs_btc_30d
        double beta_vs_btc_30d
        double residual_return_30d
    }

    screener_score {
        text symbol PK,FK
        date as_of_dt PK
        text sector
        text ranking_status
        int sector_rank
        double composite_score_weighted
        double data_completeness
        int fundamental_age_days
    }

    insight_sector {
        text sector PK
        date as_of_dt PK
        int asset_count
        int ranked_count
        decimal total_tvl_usd
        double avg_ret_30d
        double asia_avg_taker_buy_7d
    }

    fact_sector_corr_matrix {
        text sector_a PK
        text sector_b PK
        date as_of_dt PK
        double sector_corr_30d
    }

    ops_symbol_freshness {
        text dataset PK
        text symbol PK,FK
        boolean is_configured
        int lag_hours
        text freshness_status
    }

    dim_asset ||--o{ fact_price_1h : "1:N hourly"
    dim_time_spine_1h ||--o{ fact_price_1h : "aligns UTC"
    dim_asset ||--o{ feature_orderflow_1h : "1:N flow"
    dim_time_spine_1h ||--o{ feature_orderflow_1h : "gap spine"
    dim_asset ||--|| asset_baseline_7d : "latest 168h"
    dim_asset ||--o{ fact_price_daily : "1:N daily"
    dim_asset ||--o{ feature_technical_daily : "1:N tech"
    dim_asset ||--o{ fact_protocol_fundamental : "1:N live snap"
    dim_asset ||--o{ fact_defillama_history : "1:N 90d hist"
    dim_asset ||--o{ fact_sector_correlation : "BTC beta"
    dim_asset ||--o{ screener_score : "6-factor OBT"
    dim_asset ||--o{ ops_symbol_freshness : "4 datasets x 50"
    insight_sector ||--o{ screener_score : "sector rollup"
    insight_sector ||--o{ fact_sector_corr_matrix : "5x5 cross-sector"
```

#### Quản lý phiên bản Serving trên PostgreSQL

```mermaid
erDiagram
    state_serving_releases {
        text release_id PK
        text scope "hourly | daily | history | ops"
        timestamptz as_of_utc
        text status "STAGED | PUBLISHED | FAILED | ROLLED_BACK"
        text checksum_sha256
        text source_hourly_release_id FK
        jsonb row_counts
        jsonb audit_report
        bigint published_seq
    }

    state_serving_active_release {
        text scope PK "hourly | daily | history | ops"
        text release_id FK
        timestamptz updated_at
    }

    state_serving_release_events {
        bigserial event_id PK
        text scope
        text action "PUBLISH | ROLLBACK"
        text from_release_id FK
        text to_release_id FK
        text reason
        timestamptz recorded_at
    }

    state_hourly_backing_3_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text symbol PK
        timestamptz bar_ts PK "price_1h, orderflow_1h, baseline_7d"
    }

    state_daily_backing_8_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text symbol_or_sector PK
        date bar_or_as_of_dt PK "price, tech, fund, corr, screener, sector, flow_daily"
    }

    state_history_backing {
        text release_id PK,FK
        text symbol PK
        date metric_date PK
    }

    state_ops_backing_2_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text dataset_and_symbol PK "pipeline_health (200), ops_quality_summary (1)"
    }

    serving_public_15_views {
        text view_name "SELECT-only for crypto_quant_reader"
        text security_model "Owned by crypto_quant_owner -> hides state.*"
    }

    state_serving_releases ||--o| state_serving_active_release : "active pointer (1 per scope)"
    state_serving_releases ||--o{ state_serving_release_events : "audit trail"
    state_serving_releases ||--o{ state_hourly_backing_3_tables : "hourly scope"
    state_serving_releases ||--o{ state_daily_backing_8_tables : "daily scope"
    state_serving_releases ||--o{ state_history_backing : "history scope"
    state_serving_releases ||--o{ state_ops_backing_2_tables : "ops scope"
    state_serving_active_release ||--o{ serving_public_15_views : "JOIN (scope, release_id)"
```

### 06 · Kiến trúc AWS Lightsail

[![Kiến trúc AWS Lightsail](docs/diagrams/c4-suite/06-aws-cloud-hosting-architecture.png)](docs/diagrams/c4-suite/06-aws-cloud-hosting-architecture.svg)

Poster 06 dùng tên thiết kế cũ 0.01 và có cả phương án mở rộng. Xem [cấu hình đang chạy của v0.0.1](docs/deployment.md#aws-live).

### 07 · AI Harness · Kế hoạch v0.3.0

[![AI Harness · Kế hoạch v0.3.0](docs/diagrams/c4-suite/07-ai-harness-architecture.png)](docs/diagrams/c4-suite/07-ai-harness-architecture.svg)

### 08 · ML Platform · Kế hoạch v0.2.0

[![ML Platform · Kế hoạch v0.2.0](docs/diagrams/c4-suite/08-ml-platform-architecture.png)](docs/diagrams/c4-suite/08-ml-platform-architecture.svg)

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
