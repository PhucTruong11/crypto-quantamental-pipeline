# System Architecture Diagrams — Crypto & DeFi Quantamental Lakehouse

[04 Overview](04-overview.png) · [05 System Diagram](05-system-diagram.png) · [06 Deployment Topology](06-deployment-topology.png) · [07 CI/CD & Recovery](07-ci-cd-recovery.png) · [09 Bronze → Silver/Gold Roadmap](09-current-bronze-and-silver-gold-plan.png)

## 1. Danh mục sơ đồ hiện có (SVG · PNG · Excalidraw v2)

| # | Sơ đồ | Góc nhìn kiến trúc | SVG / PNG | Excalidraw |
|---|---|---|---|---|
| **04** | **Platform Overview** (`2240×2360`) | Toàn cảnh 3 tầng (`Layer 1` Data Platform `DP1→DP4` + làn 5m Redpanda Radar, `Layer 2` UI & 0-HTTP Replay, `Layer 3` Watchdog/Maintenance/Cloud) + 7 trụ cột Shared Services. | [SVG](04-overview.svg) · [PNG](04-overview.png) | [Excalidraw](excalidraw/04-overview.excalidraw) |
| **05** | **System Diagram** (`2240×1380`) | Các đơn vị triển khai & 25 luồng dữ liệu đánh số theo màu (`B1–B10`, `R1–R7`, `S1–S3`, `O1–O2`, `C1–C3`). | [SVG](05-system-diagram.svg) · [PNG](05-system-diagram.png) | [Excalidraw](excalidraw/05-system-diagram.excalidraw) |
| **06** | **Deployment Topology** (`2240×1380`) | Đối chiếu hạ tầng Windows 11 + WSL2 Docker dùng chung (`8192 MiB`) với kiến trúc Cloud Phase 3. | [SVG](06-deployment-topology.svg) · [PNG](06-deployment-topology.png) | [Excalidraw](excalidraw/06-deployment-topology.excalidraw) |
| **07** | **CI/CD, WAP & Fault Recovery** (`2240×1420`) | 4 cổng kiểm thử phát hành (`J1–J4`) và 4 quy trình tự hồi phục (`W1–W4`). | [SVG](07-ci-cd-recovery.svg) · [PNG](07-ci-cd-recovery.png) | [Excalidraw](excalidraw/07-ci-cd-recovery.excalidraw) |
| **08** | **Raw → Bronze → dbt (12/12/2026)** | Ghi nhận lượt bù 12/12/2026 và đối soát 4 view Bronze. | *(Excalidraw)* | [Excalidraw](excalidraw/08-raw-bronze-2026-12-12.excalidraw) |
| **09** | **Live Bronze → Planned Silver/Gold Roadmap** (`2240×2132`) | Đối chiếu nền Bronze (`53,177` dòng) với lộ trình 4 PR Silver/Gold/Freshness. | [SVG](09-current-bronze-and-silver-gold-plan.svg) · [PNG](09-current-bronze-and-silver-gold-plan.png) | [Excalidraw](excalidraw/09-current-bronze-and-silver-gold-plan.excalidraw) |

Tên tài liệu kế hoạch in trong sơ đồ 09 thuộc phiên bản cũ. Xem [phụ lục Gold](../dbt/gold-plan.md) và [phần Silver hiện có](../dbt_medallion_design.md).

## 2. Trạng thái triển khai thực tế (`2026-12-19`)

| Lớp / Thành phần | Trạng thái | Vai trò & Bằng chứng | Tài liệu liên quan |
|---|---|---|---|
| **External APIs** (Binance 1h/1d, OKX 1d, DefiLlama) | **Implemented** | Nguồn giá Spot (chỉ lấy nến đã đóng UTC), đối soát chéo OKX và dữ liệu fundamental giao thức DeFi. | [ingestion_design.md](../ingestion_design.md) |
| **Python Ingestion & Raw/Bronze Lake** | **Implemented** | `53,177` dòng Bronze Parquet (`761` file), `683/683` Raw `JSONL.gz` khớp `SHA-256`, watermark PG State. | [HISTORY.md](../../HISTORY.md) |
| **Shared Airflow Platform** (`crypto_quant_*`) | **DAG kiểm tra** *(paused khi tạo)* | Chạy trên Docker Compose dùng chung bằng image riêng, giới hạn CPU/RAM/pool; DAG `crypto_quant_platform_check` có `schedule=None`, `platform_probe` là model dbt. | [docker-local.md](../docker-local.md) |
| **dbt Medallion — Bronze & Silver** (`DuckDB 2.0.0`) | **Implemented** *(12/12 lake)* | `4` Bronze views, Seed 50 mã, SCD2 `snap_dim_asset`, `4` bảng `stg_*` (Receipt Guard), `dim_asset`, `dim_time_spine_1h`, `3` generic và `8` singular test (3 Bronze, 5 Silver) (`PASS=174 WARN=0 ERROR=0`). | [dbt/README.md](../dbt/README.md) |
| **dbt Medallion — Gold** (`DuckDB 2.0.0`) | **Planned** *(PR 2–3)* | `fact_price_*`, `feature_orderflow/technical`, `fact_protocol_fundamental`, `sector_corr`, `screener_score`, `insight_sector`. | [Phụ lục Gold](../dbt/gold-plan.md) |
| **Freshness 2 lớp, Ops & PostgreSQL `serving`** | **Planned** *(PR 4)* | `dbt source freshness` + `ops_symbol_freshness`, kiểm `SHA-256` 2 lượt và atomic swap sang `serving` (`writer` vs `reader` RBAC). | [Phụ lục Gold](../dbt/gold-plan.md) |

## 3. Sơ đồ Zoom-in bằng Mermaid (Hiển thị trực tiếp trên GitHub)

### 3.1. Luồng dữ liệu: External APIs → Raw / Bronze → Silver → Gold → Serving

```mermaid
flowchart LR
    BN["Binance Spot API<br/>1h + 1d · 50 symbols"] -->|closed UTC bars| ING["Python Ingestion CLI<br/>schema · UTC · dedup"]
    OKX["OKX Spot API<br/>1d · 47 symbols"] -->|cross-exchange QA| ING
    DL["DefiLlama API<br/>TVL · Fees · Revenue"] -->|daily snapshot| ING
    UNI[("dim_asset_universe.csv<br/>50 assets · 5 sectors")] -.->|seed + SCD2| SLV

    subgraph LAKE["Local Lakehouse · Parquet + DuckDB"]
        RAW[("Raw Landing<br/>683 JSONL.gz + SHA-256")] --> BRZ[("Bronze Parquet + Views<br/>53,177 rows · Implemented")]
        BRZ -->|"dbt · Implemented"| SLV[("Silver DuckDB<br/>stg_* · dim_asset · spine")]
        SLV -.->|"dbt · Planned PR 2–3"| GLD[("Gold DuckDB<br/>facts · features · screener")]
    end

    ING --> RAW
    ING --> BRZ
    GLD -.->|"atomic swap · Planned"| PG[("PostgreSQL serving<br/>writer vs reader RBAC")]
    PG -.->|"SELECT-only"| BI(["Quant Screener / Analyst"])
```

### 3.2. Cổng kiểm định dbt & Idempotency (Fail-Closed Publish)

```mermaid
flowchart LR
    BRZ[("Bronze Views")] --> SLV["dbt build Silver<br/>(Receipt Guard · Implemented)"]
    SLV -.-> GLD["dbt build Gold<br/>(Planned PR 2–3)"]
    GLD -.-> TST["dbt test<br/>generic + singular + unit"]
    TST -.-> HSH["2-Pass SHA-256<br/>hash parity check"]
    HSH -.-> GATE{"0 errors &<br/>hash match?"}
    GATE -.->|pass| PUB["Atomic swap → PostgreSQL serving"]
    GATE -.->|fail| BLK["Block publish · keep last good"]
```

### 3.3. Cách mở và chỉnh sửa file `.excalidraw`

- **VS Code / Antigravity:** cài extension **Excalidraw Editor** (`pomdtr.excalidraw-editor`) rồi mở trực tiếp file trong `docs/diagrams/excalidraw/`.
- **Trình duyệt:** mở [excalidraw.com](https://excalidraw.com) → **Open** (`Ctrl+O`) → chọn file `.excalidraw`.
