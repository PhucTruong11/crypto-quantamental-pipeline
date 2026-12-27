# C4 Architecture Poster Suite — Crypto & DeFi Quantamental Platform

Bộ **6 poster kiến trúc C4 Editorial Blueprint** (SVG + High-DPI PNG) kèm **tài liệu Sequence & ERD (`05`)** — cập nhật đúng hiện trạng `2026-12-27` gồm PR #35, PR #36, PR #37, PR #38 và Chặng 2 PostgreSQL Serving WAP.

## Phân cấp bộ sơ đồ (Từ Tổng quan -> Zoom-in từng Layer -> Lineage, Deployment & Sequence/ERD)

```mermaid
flowchart TD
  P01["01 · Full-System Functional Overview<br/>3 Layers + DP1..DP4 Gates + 8 Tech Stack Pillars"]
  P02["02 · System Architecture — Master Overview (All Layers)<br/>Toàn cảnh Outside + Control Plane + Layers 1-2 + Layer 3 + CI/CD & Cloud"]
  P02A["02a · System Architecture — Zoom-in Layers 1 & 2<br/>Airflow Control Plane, 5 Mount Modes, Lake/DuckDB/PG Buses, Cosmos 23-node & WAP Stacks"]
  P02B["02b · System Architecture — Zoom-in Layer 3<br/>FastAPI Serving Gateway, 6 Nhóm UI QuantVision (20 Screens), 15 Serving Views, Watchdog, 5m Radar & CI"]
  P03["03 · Component & Data Lineage Deep-Dive<br/>7 Cột · 50+ Bảng/View, Primary Key, Số dòng & 5 Cổng kiểm định"]
  P04["04 · Deployment & White-Box Runtime Topology<br/>Cụm Docker Batch (Trái) <-> Storage Spine LAKE_URI (Giữa) <-> Cụm Serving, UI, AI/ML, CI & Ops (Phải)"]
  P05["05 · WAP Sequence, Fault Recovery & Gold/Serving ERD<br/>Trục thời gian 1-TX Swap, Rollback <1s & Star Schema / Release Pointer ERD"]

  P01 --> P02
  P01 --> P04
  P02 -->|"Zoom-in Data & Orchestration"| P02A
  P02 -->|"Zoom-in Serving, Web & Ops"| P02B
  P02A & P02B --> P03
  P03 & P04 --> P05
```

| Mã | Poster | Cấp độ C4 & Nội dung chi tiết | Kích thước | Vector SVG / High-DPI PNG |
|---|---|---|---|---|
| **01** | **Full-System Functional Overview** | **C4 Context + Pipeline Blueprint:** `DP1 -> DP4` Batch Medallion & WAP Serving với cổng lục giác `no`/`yes`, làn Streaming 5m, 6 nhóm màn hình QuantVision + Streamlit + Replay 0-HTTP, Watchdog, Maintenance SHA-256, 5-job GitHub CI, AI/ML & Cloud + 8 trụ cột Tech Stack. | `2560 × 2106` | [SVG](01-platform-overview.svg) · [PNG](01-platform-overview.png) |
| **02** | **System Architecture — Master Overview (All Layers)** | **C4 Master Container Map (Tổng quan toàn bộ các Layer trên 1 bản vẽ):** Kết nối trọn vẹn `Outside` ↔ `Control Plane` ↔ `Layers 1-2 Workloads & Storage Buses` ↔ `Layer 3 Serving Gateway, Web & Watchdog` ↔ `GitHub CI/CD & Phase 3 Cloud` kèm nhãn điều hướng sang `02a` và `02b`. | `2560 × 1820` | [SVG](02-system-architecture-overview.svg) · [PNG](02-system-architecture-overview.png) |
| **02a** | **System Architecture — Layers 1 & 2 (Zoom-in)** | **C4 Sub-Diagram 1 (Data, Orchestration & Storage):** Đi sâu vào 5 service của `airflow-platform`, 5 chế độ mount tối thiểu (`rw`, `ro`, `dbt`, `publish`, `backup`), 3 bus lưu trữ (`Local Lake`, `DuckDB`, `PostgreSQL state/serving`) và hộp giải phẫu bên trong `Cosmos 23-node` & `WAP Publish Transaction`. | `2480 × 1580` | [SVG](02a-system-architecture-layers-1-2.svg) · [PNG](02a-system-architecture-layers-1-2.png) |
| **02b** | **System Architecture — Layer 3 (Zoom-in)** | **C4 Sub-Diagram 2 (Serving Gateway, Web, Ops & CI/CD):** Đi sâu vào `FastAPI Serving Gateway & Bounded Read Contract`, 6 module giao diện React 19 (20 màn hình) & Streamlit (`:8502`), 4 cụm `15` view `serving.*` + thanh `Atomic Pointer Join`, `<1s` Rollback, Watchdog, làn 5m Redpanda và 5 job CI. | `2480 × 1560` | [SVG](02b-system-architecture-layer-3-serving-web-ops.svg) · [PNG](02b-system-architecture-layer-3-serving-web-ops.png) |
| **03** | **Medallion & WAP Table Lineage** | **C4 Component & Data Lineage Deep-Dive (7 cột · 50+ khối):** Theo vết từng dataset, bảng, khóa chính (`PK`), số dòng thực tế và 5 cổng kiểm định từ APIs → Raw/Bronze → dbt Bronze & SCD2 → 6 Silver → 11 Gold + 2 Ops → 15 PG Serving Views → UI & Watchdog. | `2560 × 1760` | [SVG](03-medallion-and-wap-table-lineage.svg) · [PNG](03-medallion-and-wap-table-lineage.png) |
| **04** | **Deployment & Runtime Topology** | **C4 Deployment + White-Box Pipeline Topology (Trái – Giữa – Phải):** Cụm **WSL2 Docker Data & Batch** bên trái (mở bung chuỗi bước ngang của Medallion 3 tầng, WAP, Replay 0-HTTP, Backup SHA-256 & Streaming 5m) ↔ **Storage Spine (`LAKE_URI`)** ở giữa ↔ Cụm **Serving, Web UI, AI/ML Harness, 5-job CI & Observability (`ns:*`)** bên phải. | `2640 × 1656` | [SVG](04-deployment-and-runtime-topology.svg) · [PNG](04-deployment-and-runtime-topology.png) |
| **05** | **WAP Sequence, Fault Recovery & ERD** | **Timeline Sequence + Star Schema / Release Pointer ERD:** Luồng tuần tự `flock` + advisory lock + cô lập lỗi giữa chừng + Rollback `<1s`, cùng sơ đồ quan hệ JOIN của 13 Gold/Ops marts và 14 bảng `state.serving_*` ↔ 15 view `serving.*`. | Mermaid | [05-wap-sequence-and-erd.md](05-wap-sequence-and-erd.md) |

> **Lưu ý đồng bộ Phase 3 & AI/ML (27/12/2026):** Khối Phase 3 trên các poster minh họa hướng mở rộng managed (`GCS/R2`, `BigQuery`, `Neon`); quyết định triển khai 3–6 tháng hiện hành ưu tiên **1 VM Oracle Cloud (OCI Always Free), dự phòng AWS Lightsail** giữ nguyên DuckDB, Parquet và PostgreSQL — xem [docs/deployment.md](../../deployment.md#4-cloud-staging--phase-3-dự-kiến), [docs/ai_ml_harness.md](../../ai_ml_harness.md) và [tasks/roadmap.md](../../../tasks/roadmap.md).

---

## Xem trực tiếp 6 Poster

### 01 · Full-System Functional Overview
[![01 Platform Overview](01-platform-overview.png)](01-platform-overview.svg)

### 02 · System Architecture — Master Overview (All Layers)
[![02 System Architecture Master Overview](02-system-architecture-overview.png)](02-system-architecture-overview.svg)

### 02a · System Architecture — Sub-Diagram 1: Layers 1 & 2 (Orchestration, Containers & Storage Buses)
[![02a System Architecture Layers 1 & 2](02a-system-architecture-layers-1-2.png)](02a-system-architecture-layers-1-2.svg)

### 02b · System Architecture — Sub-Diagram 2: Layer 3 (Serving Gateway, QuantVision UI, Ops & CI/CD)
[![02b System Architecture Layer 3](02b-system-architecture-layer-3-serving-web-ops.png)](02b-system-architecture-layer-3-serving-web-ops.svg)

### 03 · Component & Data Lineage Deep-Dive (Every Table, Grain & Quality Gate)
[![03 Medallion & WAP Table Lineage](03-medallion-and-wap-table-lineage.png)](03-medallion-and-wap-table-lineage.svg)

### 04 · Deployment & White-Box Runtime Topology (Docker Batch Cluster ↔ Storage Spine ↔ Serving/Ops Plane)
[![04 Deployment & Runtime Topology](04-deployment-and-runtime-topology.png)](04-deployment-and-runtime-topology.svg)
