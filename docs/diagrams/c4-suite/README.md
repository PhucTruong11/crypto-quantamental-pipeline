# C4 Architecture Poster Suite — Crypto & DeFi Quantamental Platform

**Bản đang vận hành** · [Sơ đồ AWS v0.0.1](../aws-v0.0.1.svg). Poster 06 giữ tên thiết kế cũ 0.01 và cả phương án tương lai. Xem [phạm vi triển khai](../../deployment.md#aws-live) trước khi dùng các poster để vận hành.

Bộ **9 poster kiến trúc C4 Editorial Blueprint** (SVG + High-DPI PNG) kèm **tài liệu Sequence & ERD (`05`)** — cập nhật đồng bộ theo hiện trạng **2026-12-29** đã kiểm chứng **`P0–P6 Local`** và lộ trình đã duyệt **`P7 AWS 0.01 → P8 Vận hành → P9 AI Harness & ML Platform → P10 Oracle OCI A1 → P11 Dài hạn`**.

- **Đối chiếu thực đo & thiết kế hiện hành:** [P6 Local & Stress Test](../../p6-local.md) · [Cloud Simulation P5-D](../../cloud-simulation.md) · [Diễn tập P5.1–P5.3 + Kafka](../../rehearsal-p5-20261229.md) · [Diễn tập P4 (4 GiB / 2 CPU)](../../rehearsal-p4-20261229.md) · [Kafka Phương án D](../../kafka_streaming_design.md) · [P9 AI Harness & ML Platform](../../ai_ml_harness.md) · [Triển khai P7–P11](../../deployment.md) · [Roadmap](../../../tasks/roadmap.md)

## Phân cấp bộ sơ đồ (Từ Tổng quan -> Zoom-in từng Layer -> Lineage, Deployment, Cloud & P9 AI/ML)

```mermaid
flowchart TD
  P01["01 · Full-System Functional Overview<br/>3 Layers + DP1..DP4 + P5-D Outbox/Claim-Check + P6 Release-Keyed/ETag + P7-P11 Roadmap"]
  P02["02 · System Architecture — Master Overview (All Layers)<br/>Outside + Control Plane (6 DAGs) + Layers 1-2 (P5-D Opt-In) + Layer 3 (P6 ETag/GZip & Local/Sim) + CI & P7-P11"]
  P02A["02a · System Architecture — Zoom-in Layers 1 & 2<br/>Airflow 6 DAGs, 5 Mount Modes, Backup v2 (11.4k SHA-256), P2/P3 Compact dbt & 4-Scope WAP + P5-D State"]
  P02B["02b · System Architecture — Zoom-in Layer 3<br/>P6 Release-Keyed Cache + Weak ETag 304 (668 ms p95), P5-D Outbox/DLQ, Local/Sim Modes & P7-P11"]
  P03["03 · Component & Data Lineage Deep-Dive<br/>7 Cột · 50+ Bảng/View, 38-50d Decimal, 186 FRESH / 2 Warns, Backup v2 & P5-D Claim-Check Parquet"]
  P04["04 · Deployment & White-Box Runtime Topology<br/>Docker Batch + P5-D Outbox (Trái) <-> Storage Spine LAKE_URI (Giữa) <-> P6 ETag Web, Local/Sim, CI & P7-P11 (Phải)"]
  P05["05 · WAP Sequence, Fault Recovery & Gold/Serving ERD<br/>Trục thời gian 1-TX Swap, Rollback <1s & Star Schema / Release Pointer ERD"]
  P06["06 · AWS 0.01 Cloud Hosting Architecture (P7 Lightsail 4 GB -> P10 OCI A1 -> P11)<br/>18 Core AWS Tiles: P7 Restricted Net/Caddy vs P8 WAF/CF, Lightsail 4 GB ($24/mo · No Harness), S3 DR & On-VM Prom <=350M"]
  P07["07 · P9 AI Harness Topology (Planned · Compact Poster 04 Style)<br/>Inputs & Contracts (Trái) <-> FastAPI AI Harness Core (Chính) <-> Filtered LLM API, UX, 20-Q Eval >=95% & Ops (Phải)"]
  P08["08 · P9 ML Platform Topology (Planned · Compact Poster 04 Style)<br/>P9.0 Evidence & Specs (Trái) <-> Local CPU S4 PIT Lab & S5 Training Core (Chính) <-> Shadow S6, PSI Drift & P9.4 (Phải)"]

  P01 --> P02
  P01 --> P04
  P02 -->|"Zoom-in Data & Orchestration"| P02A
  P02 -->|"Zoom-in Serving, Web & Ops"| P02B
  P02A & P02B --> P03
  P03 & P04 --> P05
  P04 -->|"Cloud Target (P7-P11)"| P06
  P04 -->|"P9.1A / S3 & P9.4 (Planned)"| P07
  P04 -->|"P9.1B-P9.4 / S4-S6 (Planned)"| P08
```

| Mã | Poster | Cấp độ C4 & Nội dung chi tiết | Kích thước | Vector SVG / High-DPI PNG |
|---|---|---|---|---|
| **01** | **Full-System Functional Overview** | **C4 Context + Pipeline Blueprint (`P0–P6` verified → `P7–P11`):** `DP1 -> DP4` Direct Batch (`P2 10H/13D` / `P3 Compact 9 tasks`), **P5-D Outbox & ZSTD Parquet Claim-Check** (đã kiểm chứng `18` task / `8` sự kiện / `0` lag / `1,76 GiB` peak, mặc định tắt), **P6 Release-Keyed Cache + Weak ETag 304** (`20`-req post-TTL p95 `6.712 → 668 ms`), **Backup v2** (`11.409` tệp lake+DuckDB), `local.ps1` Local/Sim, 5-job CI (`208+8 Pytest · 38 Vitest`), `P9` AI/ML & `P7 AWS 0.01 → P11 OCI`. | `2560 × 2110` | [SVG](01-platform-overview.svg) · [PNG](01-platform-overview.png) |
| **02** | **System Architecture — Master Overview (All Layers)** | **C4 Master Container Map (Full-System Enriched +30%):** Tổng quan chi tiết toàn hệ thống trên 1 khung: `Outside` (APIs, `Universe & Contracts`, `quant-p5d` Simulation `:13011–14`, `Ops / Audit Reviewer`) ↔ `Control Plane` (`5` service + dải lịch `6 DAGs UTC` & cách ly `laplaptech_pipeline`) ↔ `Layers 1–2` (`6` workload batch, `3` bus lưu trữ gồm `Claim-Check & Backup v2 Vault`, `P5-D Outbox/Redpanda/Consumer` opt-in, `maintenance v2`/`Rollback CLI` & cầu `Atomic Security-Definer View Boundary` nối `state` ↔ `15` view `serving`) ↔ `Layer 3` (`FastAPI P6 ETag/GZip`, `Watchdog`, `Prom + Grafana` local/AWS, `6` cụm UI + `P6 Local/Sim`, `P9 AI/ML`, Scorecard `P0–P6` & `3` thẻ Guardrails RBAC/QA/DR) ↔ `5-Job CI`, `3 Local Images` & `7` thẻ lộ trình/gate **`P7 AWS 0.01 → P11 OCI`**. | `2680 × 2080` | [SVG](02-system-architecture-overview.svg) · [PNG](02-system-architecture-overview.png) |
| **02a** | **System Architecture — Layers 1 & 2 (Zoom-in)** | **C4 Sub-Diagram 1 (Data, Orchestration & Storage):** Đi sâu vào 5 service `airflow-platform` (`6 DAGs`), 5 chế độ mount (`rw`, `ro`, `dbt`, `publish`, `backup v2` `11.409` tệp), 3 bus lưu trữ (gồm 6 bảng P5-D trong `schema state`) và hộp giải phẫu `P2/P3 Compact dbt` & `WAP 1-TX + Pin PENDING/Lease`. | `2480 × 1580` | [SVG](02a-system-architecture-layers-1-2.svg) · [PNG](02a-system-architecture-layers-1-2.png) |
| **02b** | **System Architecture — Layer 3 (Zoom-in)** | **C4 Sub-Diagram 2 (Serving Gateway, Web, Ops & CI/CD):** Đi sâu vào `FastAPI P6 Release-Keyed + Weak ETag 304 + Pre-GZip lvl 1 Gateway` (`668 ms` p95, `192 ms` `304`, in-memory `snapshot.ts`), 6 cụm QuantVision & Streamlit, `15` view `serving.*`, `<1s` Rollback + `~uuid` Claim-Check, `P5.1–P5.3` Outbox/DLQ CLI, `local.ps1` Local/Sim, 5 job CI và lộ trình `P7–P11`. | `2480 × 1560` | [SVG](02b-system-architecture-layer-3-serving-web-ops.svg) · [PNG](02b-system-architecture-layer-3-serving-web-ops.png) |
| **03** | **Medallion & WAP Table Lineage** | **C4 Component & Data Lineage Deep-Dive (7 cột · 50+ khối):** Theo vết mọi bảng/view, `PK`, `38–50d DECIMAL(38,18)`, `186 FRESH / 0 WARN / 2 main_audit warns`, Backup v2 (`11.409` tệp), `14/14` view MD5-verified, `P5-D Claim-Check Parquet v1`, `P6 ETag Gateway` và `P9 Copilot`. | `2560 × 1760` | [SVG](03-medallion-and-wap-table-lineage.svg) · [PNG](03-medallion-and-wap-table-lineage.png) |
| **04** | **Deployment & Runtime Topology** | **C4 Deployment + White-Box Pipeline Topology (Trái – Giữa – Phải):** Cụm **WSL2 Docker Batch + P5-D Outbox (`opt-in`) + Backup v2** bên trái ↔ **Storage Spine (`LAKE_URI`)** ở giữa ↔ Cụm **P6 Release-Keyed ETag Web, P9 AI/ML, 5-job CI (`202+8 Pytest · 38 Vitest`), `P7 AWS 0.01 → P10 OCI A1 → P11` & Local/Sim Observability** bên phải. | `2640 × 1656` | [SVG](04-deployment-and-runtime-topology.svg) · [PNG](04-deployment-and-runtime-topology.png) |
| **05** | **WAP Sequence, Fault Recovery & ERD** | **Timeline Sequence + Star Schema / Release Pointer ERD:** Luồng tuần tự `flock` + advisory lock + cô lập lỗi giữa chừng + Rollback `<1s`, cùng sơ đồ quan hệ JOIN của 13 Gold/Ops marts và 14 bảng `state.serving_*` ↔ 15 view `serving.*`. | Mermaid | [05-wap-sequence-and-erd.md](05-wap-sequence-and-erd.md) |
| **06** | **AWS 0.01 Cloud Hosting Architecture** | **AWS Architecture Center Style — `P7` Lightsail 4 GB (`\$24/mo · \$27–\$30/mo` tổng, mạng hạn chế, không Harness/Kafka/LapLapTech/RDS/MWAA/MSK, `\$44/mo` nếu nâng 8 GB) → `P8` Ops → `P10` OCI A1 → `P11` (18 Core Tiles):** Phân tách rõ phần nền `P7` (`Caddy TLS`, `SSM Free/.env`, `SSE-S3`, `1-Read Warm-Up`, bỏ cap `0,08 CPU` web) với phần mở rộng tùy chọn `P8` (`Route 53`, `WAFv2`, `CloudFront`, `KMS CMK`), cụm `AZ-A · P7 Lightsail 4 GB`, `S3 Backup v2 + pg_dump + Claims + Local/Glacier Mirror (RPO<=24h, RTO<=4h)`, **Always-On On-VM Monitoring (`<=350 MiB`, 4 dịch vụ gồm Linux Collector, private ports, auth ON) + SNS (`Disk 70/85/95%`) + AWS Budgets (`50/80/100%`)**. | `2040 × 956` | [SVG](06-aws-cloud-hosting-architecture.svg) · [PNG](06-aws-cloud-hosting-architecture.png) |
| **07** | **P9 AI Harness Topology (`Planned`)** | **Compact Poster 04 Style (`1` khối chính + `2` khối phụ 2 bên · `P9.1A / S3` & `P9.4`, bám sát [ai_ml_harness.md](../../ai_ml_harness.md)):** **Trái (`4` thẻ):** `PG 16 Serving RO (15 views)`, `P9.0 Manifests & Prompts`, `Opt-In Hooks (P5-D & P9.4)` & `Blocked Actions` ↔ **Khối chính (`FastAPI AI Harness Core`):** Guard + đồng hồ UTC `P6.1` + Release Cache, 1 Orchestrator (`AI RISSER`), 4 công cụ RO + kiểm chứng SQL/Python (`0` LLM math), luồng mẫu `PARTIAL` & fallback bảng `\$0` ↔ **Phải (`4` thẻ):** `Filtered LLM API`, `QuantVision Copilot Panel`, `20-Q Golden & Red-Team Eval (>=95%)` & `Audit Ledger / FinOps`. | `2040 × 1160` | [SVG](07-ai-harness-architecture.svg) · [PNG](07-ai-harness-architecture.png) |
| **08** | **P9 ML Platform Topology (`Planned`)** | **Compact Poster 04 Style (`1` khối chính + `2` khối phụ 2 bên · `P9.1B / S4 → P9.2 / S5 → P9.3 / S6 → P9.4`):** **Trái (`4` thẻ):** `Raw Archive & P9.0 Manifests`, `Market/Flow & Gated DeFi (90–180d)`, `Pre-Registration & Stat Rigor` & `Privilege Separation (3 Roles)` ↔ **Khối chính (`Offline Local CPU Research & Training Core`):** DuckDB Replay cô lập (`0` leakage), Local CPU + MLflow (Feast trì hoãn), chứng minh `1` mã BTC → `50` mã, nhãn `24h` mở cửa, walk-forward toàn cục UTC, điều kiện dừng & đóng gói artifact ↔ **Phải (`4` thẻ):** `Shadow Batch Scorer (S6)`, `Forecast Contract Ledger`, `PSI Drift & Rollback Kill-Switch` & `P9.4 Opt-In P5-D / RO Serving`. | `2040 × 1160` | [SVG](08-ml-platform-architecture.svg) · [PNG](08-ml-platform-architecture.png) |

> **Cập nhật 29/12/2026 (`P0–P6` verified → `P7–P11`):** Toàn bộ 7 poster đã đồng bộ theo hệ thống hiện tại (**P4/P5** `1,56–1,76 GiB` peak, `18/18` task, `8` sự kiện Claim-Check, `0` lag, backup v2 `11.409` tệp SHA-256; **P6 Local** release-keyed cache + Weak ETag `304` giảm `20`-req post-TTL p95 từ `6.712 → 668 ms`, chế độ `Local` `1.073 MiB` vs `Simulation` `:13011–14`) và lộ trình đã duyệt (**P7 AWS 0.01** `4 GB / 2 vCPU · \$24/mo` không Harness/Kafka, giám sát luôn bật trên AWS `<= 350 MiB` và chỉ bật khi cần ở local → **P8 Vận hành 24–48h** → **P9 AI/ML Harness** → **P10 Oracle OCI A1 ARM64 từ tháng 4+** → **P11 Iceberg/Trino dài hạn**). Tại mốc 29/12, cloud còn là thiết kế. Bản triển khai ngày 30/12 được ghi ở [sơ đồ AWS v0.0.1](../aws-v0.0.1.svg).

---

## Xem trực tiếp 9 Poster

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

### 06 · AWS 0.01 Cloud Hosting Architecture (P7 Lightsail 4 GB → P10 OCI A1 → P11 Scale-Out)
[![06 AWS Cloud Hosting Architecture](06-aws-cloud-hosting-architecture.png)](06-aws-cloud-hosting-architecture.svg)

### 07 · P9 AI Harness Topology — Read-Only Serving Copilot, Grounding & 20-Q Eval (Planned · Poster 04 Style)
[![07 P9 AI Harness Architecture](07-ai-harness-architecture.png)](07-ai-harness-architecture.svg)

### 08 · P9 ML Platform Topology — Point-in-Time Lab, 24h Alpha Training & Shadow Ops (Planned · Poster 04 Style)
[![08 P9 ML Platform Architecture](08-ml-platform-architecture.png)](08-ml-platform-architecture.svg)
