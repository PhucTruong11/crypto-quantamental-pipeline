# System Architecture Diagrams — Crypto & DeFi Quantamental Platform

[04 Overview](04-overview.png) · [05 System Diagram](05-system-diagram.png) · [06 Deployment Topology](06-deployment-topology.png) · [07 CI/CD & Recovery](07-ci-cd-recovery.png) · [10 System Diagram Deep-Dive (7 Layers)](10-system-diagram-detailed.png)

## 1. Danh mục sơ đồ hiện có (SVG · PNG)

| # | Sơ đồ | Góc nhìn kiến trúc (cập nhật `2026-12-26`) | SVG / PNG | Excalidraw |
|---|---|---|---|---|
| **04** | **Platform Overview** (`2240×2360`) | Toàn cảnh 3 tầng (`Layer 1` Data Platform `DP1→DP4` + 2-Layer Freshness/Ops + làn 5m Redpanda Radar, `Layer 2` QuantVision/Streamlit & 0-HTTP Replay, `Layer 3` Watchdog/Maintenance/AI-ML Harness/Cloud) + 7 trụ cột Shared Services. | [SVG](04-overview.svg) · [PNG](04-overview.png) | — |
| **05** | **System Diagram** (`2240×1380`) | Các đơn vị triển khai, phân tách mạng (`laplaptech-lab` vs `network_mode=none`), 4 chế độ mount tối thiểu & 25 luồng dữ liệu đánh số theo màu (`B1–B10`, `R1–R7`, `S1–S3`, `O1–O2`, `M1`, `C1–C3`). | [SVG](05-system-diagram.svg) · [PNG](05-system-diagram.png) | — |
| **06** | **Deployment Topology** (`2240×1380`) | Đối chiếu hạ tầng Windows 11 + WSL2 Docker dùng chung (`7424/8192 MiB`, 5 stage trong `resources.json`) với kiến trúc Cloud Phase 3. | [SVG](06-deployment-topology.svg) · [PNG](06-deployment-topology.png) | — |
| **07** | **CI/CD, WAP & Fault Recovery** (`2240×1420`) | 4 cổng kiểm thử phát hành (`J1–J4`, `ci.yml` + `web.yml`) và 4 quy trình tự hồi phục & 2-Layer Freshness/WAP (`W1–W4`). | [SVG](07-ci-cd-recovery.svg) · [PNG](07-ci-cd-recovery.png) | — |
| **10** | **System Diagram Deep-Dive (7 Layers)** (`2600×2160`) | Bản chi tiết đầy đủ 7 tầng vật lý & vận hành (`Layer 0` Outside/WSL2/CI → `Layer 1` Airflow Control Plane → `Layer 2` Ingestion vs Audit/Freshness A → `Layer 3` dbt Medallion & Ops B → `Layer 4` Watchdog/Maintenance/WAP → `Layer 5` Host Bind Mounts & Secrets → `Layer 6–7` Apps/Warehouse/Phase 2/AI-ML/Cloud) kèm 25 luồng đánh số (`C1–C4`, `I1–I6`, `T1–T5`, `O1–O3`, `S1–S4`, `R1–R3`). | [SVG](10-system-diagram-detailed.svg) · [PNG](10-system-diagram-detailed.png) | — |

> Số liệu và trạng thái trong hình là mốc thiết kế, có cả thành phần dự kiến. Bản vận hành ngày 26/12 xem [HISTORY.md](../../HISTORY.md). Daily và Hourly đã dùng Cosmos, scheduler đang bật tại lần chốt sổ. Serving/WAP và streaming vẫn là kế hoạch.

## 2. Trạng thái triển khai thực tế (`2026-12-26`)

| Lớp / Thành phần | Trạng thái | Vai trò & Bằng chứng | Tài liệu liên quan |
|---|---|---|---|
| **External APIs + Host DeFi Capture** (Binance 1h/1d, OKX 1d, DefiLlama) | **Implemented** | Nguồn giá Spot (nến đã đóng UTC), đối soát chéo OKX (47 mã) và chụp snapshot DefiLlama ngoài Docker ([defillama_snapshot.py](../../src/ingestion/defillama_snapshot.py)). | [ingestion_design.md](../ingestion_design.md) |
| **Python Ingestion & Raw/Bronze Lake** | **Implemented** | **`68,491` dòng Bronze Parquet** (`798` file, mốc `24/12 04:00 UTC`), `0` trùng khóa, `0` sai partition, 0-HTTP Raw replay + watermark PG `state.p1a50_*`. | [HISTORY.md](../../HISTORY.md) |
| **dbt Medallion — Bronze, Silver & Gold** (`DuckDB 2.0.0`, `dbt 1.12.6`) | **Implemented** | `22` model (`4` Bronze views, `6` Silver views + SCD2 `snap_dim_asset`, `10` Gold marts, `2` Ops tables), **`387` data tests + `10` unit tests**, **`21/21` bảng khớp bit-exact** qua 2 lượt build. | [dbt/README.md](../dbt/README.md) |
| **Freshness 2 lớp & Ops Layer** (PR #33) | **Implemented** | Lớp A (`dbt/models/bronze/sources.yml`), Lớp B (`ops_symbol_freshness` `200` dòng + `ops_quality_summary` `1` dòng + `main_audit.assert_no_stale_active_symbols`). | [gold-plan.md](../dbt/gold-plan.md) |
| **Airflow DAGs & Ops CLIs** (`infra/dags/`, `src/ops/`) | **Implemented (Paused)** | Đủ 5 DAG (`platform_check`, `batch_hourly`, `batch_daily`, `watchdog`, `maintenance`), 5 stage trong `resources.json` (`7424/8192 MiB`), 4 chế độ mount (`rw`/`dbt`/`ro`/`backup`), `src/ops/{watchdog,maintenance}.py`, `db.py` guard `reader.env`; `114` Pytest xanh. Scheduler chung giữ tắt. | [dag-plan-and-guide.md](../../tasks/airflow-web/dag-plan-and-guide.md) |
| **QuantVision Web & Streamlit MVP** (`web/`, `dashboard/`, PR #32) | **Implemented (Preview)** | QuantVision (FastAPI + React 19/TS/Vite, 7 màn hình, `26` Vitest) & Streamlit (`:8502` / `:8503` preview); đang đọc Gold cục bộ, chờ nối PG `serving`. | [roadmap.md](../../tasks/roadmap.md) |
| **PostgreSQL `serving` & WAP Loader** (`sql/serving/`, `src/load/`) | **Planned (Chặng 2)** | DDL theo `release_id`, kiểm parity staging, single-TX swap + rollback 1 bước, quyền mặc định `SELECT` cho `crypto_quant_reader`. | [roadmap.md](../../tasks/roadmap.md) |
| **Streaming 5m Radar & AI/ML Harness** (`src/streaming/`) | **Planned (Phase 2+)** | Binance WS 5m → Redpanda (`raw.kline_5m`, `dlq.kline_5m`) → `serving.realtime_alerts`; AI/ML Harness 2 nhánh (LLM Quant/Ops Analyst & Walk-Forward ML sau Replay C1–C3). | [roadmap.md](../../tasks/roadmap.md) |

## 3. Sơ đồ Zoom-in bằng Mermaid (Hiển thị trực tiếp trên GitHub)

### 3.1. Luồng dữ liệu: External APIs → Raw / Bronze → Silver → Gold + Ops → Serving

```mermaid
flowchart LR
    BN["Binance Spot API<br/>1h + 1d · 50 symbols"] -->|closed UTC bars| ING["Python Ingestion CLI<br/>schema · UTC · dedup"]
    OKX["OKX Spot API<br/>1d · 47 symbols"] -->|cross-exchange QA| ING
    DL["DefiLlama Bulk + Host Snap<br/>TVL · Fees · Revenue (39)"] -->|daily snapshot| ING
    UNI[("dim_asset_universe.csv<br/>50 assets · 5 sectors")] -.->|seed + SCD2| SLV

    subgraph LAKE["Local Lake & DuckDB (2026-12-26)"]
        RAW[("Raw Archive<br/>JSONL.gz + SHA-256")] --> BRZ[("Bronze Parquet + Views<br/>68,491 rows · 798 files")]
        BRZ -->|"Layer A Freshness + dbt"| SLV[("Silver Views (6)<br/>stg_* · dim_asset · spine")]
        SLV -->|"dbt build · 21/21 exact"| GLD[("Gold Marts (10)<br/>facts · features · screener")]
        SLV -->|"Layer B (+tag:ops)"| OPS[("Ops & Audit<br/>200 freshness · main_audit")]
    end

    ING --> RAW
    ING --> BRZ
    OPS -->|"RO inspect / SHA-256"| WD["Watchdog & Maintenance<br/>mode=ro / backup · net=none"]
    GLD -.->|"Chặng 2 WAP swap"| PG[("PostgreSQL serving<br/>owner RW vs reader RO")]
    PG -.->|"SELECT-only"| BI(["QuantVision & Streamlit"])
```

### 3.2. Cổng kiểm định 2-Layer Freshness, dbt & WAP (Fail-Closed Publish)

```mermaid
flowchart LR
    BRZ[("Bronze Views")] --> FA["Layer A: dbt source freshness<br/>(sources.yml)"]
    FA --> SLV["dbt build Silver & Gold<br/>(387 tests + 10 unit)"]
    SLV --> FB["Layer B: ops_symbol_freshness<br/>(200 series -> main_audit)"]
    FB --> HSH["2-Pass Bit-Exact Check<br/>(21/21 DuckDB tables)"]
    HSH --> GATE{"0 error tests &<br/>parity match?"}
    GATE -.->|"pass (Chặng 2)"| PUB["Single-TX release_id swap → PG serving"]
    GATE -.->|fail| BLK["Block publish · keep previous release"]
```

### 3.3. Chỉnh sửa sơ đồ

Các bản hiện có gồm SVG có thể chỉnh sửa và PNG để xem. Các bản Excalidraw và sơ đồ 09 đã được gỡ.
