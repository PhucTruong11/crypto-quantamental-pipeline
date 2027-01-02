# C4 Architecture Poster Suite — Crypto & DeFi Quantamental Platform

**Bản đang vận hành** · [AWS Lightsail Mumbai v0.0.5](../../deployment.md#aws-live) (`https://quantvision.duckdns.org`) · **Bộ sơ đồ vẽ tay chi tiết (gồm bản chuyên sâu AI Harness v0.3 & ML Platform v0.2):** [Excalidraw 5-Diagram Suite](../excalidraw/README.md).

Bộ **7 poster kiến trúc C4 Editorial Blueprint** (SVG + High-DPI PNG) kèm **tài liệu Sequence & ERD (`05`)** — trong đó **Poster 06 (AWS Lightsail Live v0.0.5)** giữ nguyên bố cục AWS Architecture Center gốc và cập nhật đầy đủ hiện trạng thực tế (`ap-south-1`, `quantvision.duckdns.org`, Selective SSH CD, 6 DAG UTC, Dual Watermark + `known_gaps`, S3 DR `02:30 UTC`); các poster **01–04** giữ chi tiết kỹ thuật nền tảng `P0–P6`. Kiến trúc **AI Harness v0.3** và **ML Platform v0.2** được đặt tập trung trong [Excalidraw 05 — AI Harness v0.3](../excalidraw/05-ai-harness.png) và [Excalidraw 03 — AI Harness & ML](../excalidraw/03-ai-ml.png).

- **Đối chiếu thực đo & thiết kế hiện hành:** [P6 Local & Stress Test](../../p6-local.md) · [Cloud Simulation P5-D](../../cloud-simulation.md) · [Diễn tập P5.1–P5.3 + Kafka](../../rehearsal-p5-20261229.md) · [Diễn tập P4 (4 GiB / 2 CPU)](../../rehearsal-p4-20261229.md) · [Kafka Phương án D](../../kafka_streaming_design.md) · [P9 AI Harness & ML Platform](../../ai_ml_harness.md) · [Triển khai P7–P11](../../deployment.md) · [Roadmap](../../../tasks/roadmap.md)

## Danh mục sơ đồ C4

| Mã | Poster | Cấp độ C4 & Nội dung chi tiết | Kích thước | Vector SVG / High-DPI PNG |
|---|---|---|---|---|
| **01** | **Full-System Functional Overview** | **C4 Context + Pipeline Blueprint (`P0–P6` verified → `P7–P11`):** `DP1 -> DP4` Direct Batch (`P2 10H/13D` / `P3 Compact 9 tasks`), **P5-D Outbox & ZSTD Parquet Claim-Check** (đã kiểm chứng `18` task / `8` sự kiện / `0` lag / `1,76 GiB` peak, mặc định tắt), **P6 Release-Keyed Cache + Weak ETag 304** (`20`-req post-TTL p95 `6.712 → 668 ms`), **Backup v2** (`11.409` tệp lake+DuckDB), `local.ps1` Local/Sim, 5-job CI (`208+8 Pytest · 38 Vitest`), `P9` AI/ML & `P7 AWS 0.01 → P11 OCI`. | `2560 × 2110` | [SVG](01-platform-overview.svg) · [PNG](01-platform-overview.png) |
| **02** | **System Architecture — Master Overview (All Layers)** | **C4 Master Container Map (Full-System Enriched +30%):** Tổng quan chi tiết toàn hệ thống trên 1 khung: `Outside` (APIs, `Universe & Contracts`, `quant-p5d` Simulation `:13011–14`, `Ops / Audit Reviewer`) ↔ `Control Plane` (`5` service + dải lịch `6 DAGs UTC` & cách ly `laplaptech_pipeline`) ↔ `Layers 1–2` (`6` workload batch, `3` bus lưu trữ gồm `Claim-Check & Backup v2 Vault`, `P5-D Outbox/Redpanda/Consumer` opt-in, `maintenance v2`/`Rollback CLI` & cầu `Atomic Security-Definer View Boundary` nối `state` ↔ `15` view `serving`) ↔ `Layer 3` (`FastAPI P6 ETag/GZip`, `Watchdog`, `Prom + Grafana` local/AWS, `6` cụm UI + `P6 Local/Sim`, `P9 AI/ML`, Scorecard `P0–P6` & `3` thẻ Guardrails RBAC/QA/DR) ↔ `5-Job CI`, `3 Local Images` & `7` thẻ lộ trình/gate **`P7 AWS 0.01 → P11 OCI`**. | `2680 × 2080` | [SVG](02-system-architecture-overview.svg) · [PNG](02-system-architecture-overview.png) |
| **02a** | **System Architecture — Layers 1 & 2 (Zoom-in)** | **C4 Sub-Diagram 1 (Data, Orchestration & Storage):** Đi sâu vào 5 service `airflow-platform` (`6 DAGs`), 5 chế độ mount (`rw`, `ro`, `dbt`, `publish`, `backup v2` `11.409` tệp), 3 bus lưu trữ (gồm 6 bảng P5-D trong `schema state`) và hộp giải phẫu `P2/P3 Compact dbt` & `WAP 1-TX + Pin PENDING/Lease`. | `2480 × 1580` | [SVG](02a-system-architecture-layers-1-2.svg) · [PNG](02a-system-architecture-layers-1-2.png) |
| **02b** | **System Architecture — Layer 3 (Zoom-in)** | **C4 Sub-Diagram 2 (Serving Gateway, Web, Ops & CI/CD):** Đi sâu vào `FastAPI P6 Release-Keyed + Weak ETag 304 + Pre-GZip lvl 1 Gateway` (`668 ms` p95, `192 ms` `304`, in-memory `snapshot.ts`), 6 cụm QuantVision & Streamlit, `15` view `serving.*`, `<1s` Rollback + `~uuid` Claim-Check, `P5.1–P5.3` Outbox/DLQ CLI, `local.ps1` Local/Sim, 5 job CI và lộ trình `P7–P11`. | `2480 × 1560` | [SVG](02b-system-architecture-layer-3-serving-web-ops.svg) · [PNG](02b-system-architecture-layer-3-serving-web-ops.png) |
| **03** | **Medallion & WAP Table Lineage** | **C4 Component & Data Lineage Deep-Dive (7 cột · 50+ khối):** Theo vết mọi bảng/view, `PK`, `38–50d DECIMAL(38,18)`, `186 FRESH / 0 WARN / 2 main_audit warns`, Backup v2 (`11.409` tệp), `14/14` view MD5-verified, `P5-D Claim-Check Parquet v1`, `P6 ETag Gateway` và `P9 Copilot`. | `2560 × 1760` | [SVG](03-medallion-and-wap-table-lineage.svg) · [PNG](03-medallion-and-wap-table-lineage.png) |
| **04** | **Deployment & Runtime Topology** | **C4 Deployment + White-Box Pipeline Topology (Trái – Giữa – Phải):** Cụm **WSL2 Docker Batch + P5-D Outbox (`opt-in`) + Backup v2** bên trái ↔ **Storage Spine (`LAKE_URI`)** ở giữa ↔ Cụm **P6 Release-Keyed ETag Web, P9 AI/ML, 5-job CI (`202+8 Pytest · 38 Vitest`), `P7 AWS 0.01 → P10 OCI A1 → P11` & Local/Sim Observability** bên phải. | `2640 × 1656` | [SVG](04-deployment-and-runtime-topology.svg) · [PNG](04-deployment-and-runtime-topology.png) |
| **05** | **WAP Sequence, Fault Recovery & ERD** | **Timeline Sequence + Star Schema / Release Pointer ERD:** Luồng tuần tự `flock` + advisory lock + cô lập lỗi giữa chừng + Rollback `<1s`, cùng sơ đồ quan hệ JOIN của 13 Gold/Ops marts và 14 bảng `state.serving_*` ↔ 15 view `serving.*`. | Mermaid | [05-wap-sequence-and-erd.md](05-wap-sequence-and-erd.md) |
| **06** | **AWS Cloud Hosting Architecture (`v0.0.5 Live`)** | **Live AWS Lightsail 4 GB Mumbai (`ap-south-1`, `\$24/mo` VM + `~\$2/mo` S3 DR, `https://quantvision.duckdns.org`):** Bố cục AWS Architecture Center giữ nguyên khung gốc, cập nhật thực tế: `DuckDNS + Lightsail Firewall + Caddy Auto-TLS` (chặn `/metrics` 403), `GitHub Secrets + Selective SSH CD` (`deploy_remote.sh`, chờ batch chạy xong, `/api/ready`), 6 DAG UTC gồm Deribit Options, `v0.0.5` (`Dual Watermark` + `state.known_gaps` + `HEALTHY/DEGRADED/FAILED`), `S3 DR` (`crypto-quant-dr-phuc-truong`, `02:30 UTC` + Local Restore Drill) và Always-On Monitoring `<=350 MiB`. | `2040 × 956` | [SVG](06-aws-cloud-hosting-architecture.svg) · [PNG](06-aws-cloud-hosting-architecture.png) |

> **Cập nhật hiện trạng (2027-01-02):** **Poster 06** đã đồng bộ theo môi trường AWS Lightsail Mumbai `v0.0.5` đang chạy thật. Để xem kiến trúc **AI Harness v0.3 (Multi-User BYOK, 2–3 cửa sổ song song, Local MCP)** và **ML Platform v0.2 (Point-in-Time Lab & Shadow Ops)**, mở [Excalidraw 03 — AI Harness & ML](../excalidraw/03-ai-ml.png).

---

## Xem trực tiếp 7 Poster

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

### 06 · AWS Lightsail Live Architecture (ap-south-1 Mumbai · v0.0.5 · Selective CD · S3 DR)
[![06 AWS Lightsail Live Architecture](06-aws-cloud-hosting-architecture.png)](06-aws-cloud-hosting-architecture.svg)
