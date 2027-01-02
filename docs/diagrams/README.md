# System Architecture Diagrams — Crypto & DeFi Quantamental Platform

**[QuantVision · Bộ 5 bản đồ Excalidraw vẽ tay](excalidraw/README.md)** · [01 Hệ thống Lightsail](excalidraw/01-system.png) · [02 Luồng dữ liệu](excalidraw/02-flows.png) · [03 AI Harness & ML](excalidraw/03-ai-ml.png) · [04 CI/CD, Resilience & S3 DR](excalidraw/04-cicd-resilience.png) · [05 AI Harness v0.3 Chuyên sâu](excalidraw/05-ai-harness.png)

**[AWS v0.0.1 · Sơ đồ triển khai thực tế](aws-v0.0.1.svg)** · [Giải thích các luồng](../deployment.md#aws-live). Poster C4 `06` phản ánh hiện trạng AWS Lightsail Mumbai `v0.0.5`; kiến trúc **AI Harness v0.3** và **ML Platform v0.2** được trình bày tại [Excalidraw 05 (AI Harness)](excalidraw/05-ai-harness.png) và [Excalidraw 03 (AI + ML)](excalidraw/03-ai-ml.png).

[![QuantVision trên Lightsail](aws-v0.0.1.svg)](aws-v0.0.1.svg)

**Bộ sơ đồ C4 ([C4 Architecture Suite](c4-suite/README.md)):** [01 Overview](c4-suite/01-platform-overview.png) · [02 System Master](c4-suite/02-system-architecture-overview.png) · [02a Layers 1–2](c4-suite/02a-system-architecture-layers-1-2.png) · [02b Layer 3 Serving & Ops](c4-suite/02b-system-architecture-layer-3-serving-web-ops.png) · [03 Table Lineage](c4-suite/03-medallion-and-wap-table-lineage.png) · [04 Deployment Topology](c4-suite/04-deployment-and-runtime-topology.png) · [05 WAP Sequence & ERD](c4-suite/05-wap-sequence-and-erd.md) · [06 AWS Live v0.0.5](c4-suite/06-aws-cloud-hosting-architecture.png)

**Đọc sơ đồ theo phiên bản.** Các poster ngày 27/12 còn nhánh 5 phút đã nghỉ. Xem [kiến trúc batch](../architecture.md) và [luồng được kiểm chứng ngày 28/12](../batch-runtime-20261228.md) trước khi dùng sơ đồ để vận hành.

## 1. Bộ sơ đồ — C4 Architecture Suite (`c4-suite/`)

Bộ 6 poster SVG/PNG sắc nét cùng tài liệu Sequence & ERD phản ánh đúng trạng thái sau PR #36–#38 (Serving WAP chạy local, DefiLlama 90 ngày, Watchdog `--check-serving`, QuantVision 20 màn hình):

| # | Sơ đồ | Nội dung chính | Vector SVG / PNG / Docs |
|---|---|---|---|
| **01** | **Platform Overview** (`2560×2106`) | Toàn cảnh 3 tầng (`DP1→DP4` + cổng lục giác, làn 5m, 6 nhóm màn hình QuantVision + Streamlit + 0-HTTP Replay, Watchdog, Maintenance SHA-256, 5-job CI & 8 trụ cột tech stack). | [SVG](c4-suite/01-platform-overview.svg) · [PNG](c4-suite/01-platform-overview.png) |
| **02** | **System Architecture Master** (`2560×1820`) | Bản đồ tổng quan mọi container/bus từ Outside → Airflow Control Plane → Layers 1–2 → Layer 3 → CI/CD & Cloud. | [SVG](c4-suite/02-system-architecture-overview.svg) · [PNG](c4-suite/02-system-architecture-overview.png) |
| **02a** | **Layers 1 & 2 Zoom-in** (`2480×1580`) | Chi tiết 5 service `airflow-platform`, 5 mount modes (`rw/ro/dbt/publish/backup`), bus Lake/DuckDB/PG và giải phẫu Cosmos 23 node & WAP. | [SVG](c4-suite/02a-system-architecture-layers-1-2.svg) · [PNG](c4-suite/02a-system-architecture-layers-1-2.png) |
| **02b** | **Layer 3 Zoom-in** (`2480×1560`) | Chi tiết FastAPI Serving Gateway, 6 cụm UI QuantVision, 15 view `serving.*`, `<1s` Rollback, Watchdog, làn 5m Redpanda & 5 job CI. | [SVG](c4-suite/02b-system-architecture-layer-3-serving-web-ops.svg) · [PNG](c4-suite/02b-system-architecture-layer-3-serving-web-ops.png) |
| **03** | **Medallion & WAP Table Lineage** (`2560×1760`) | 7 cột theo vết 50+ bảng/view, khóa chính `PK`, số dòng thực tế và 5 cổng kiểm định từ API đến UI. | [SVG](c4-suite/03-medallion-and-wap-table-lineage.svg) · [PNG](c4-suite/03-medallion-and-wap-table-lineage.png) |
| **04** | **Deployment & Runtime Topology** (`2640×1656`) | Bố cục cụm Docker Data/Batch (trái) ↔ Storage Spine `LAKE_URI` (giữa) ↔ cụm `ns:*` Serving/UI/AI-ML/CI/Ops (phải) với white-box pipeline ngang. | [SVG](c4-suite/04-deployment-and-runtime-topology.svg) · [PNG](c4-suite/04-deployment-and-runtime-topology.png) |
| **05** | **WAP Sequence, Fault Recovery & ERD** | Sơ đồ tuần tự `flock` + advisory lock + cô lập lỗi + Rollback `<1s`, cùng Star Schema Gold/Ops và ERD `state.* ↔ serving.*`. | [05-wap-sequence-and-erd.md](c4-suite/05-wap-sequence-and-erd.md) |

> Xem trang tổng hợp hiển thị trực tiếp cả bộ tại [c4-suite/README.md](c4-suite/README.md).

### Bản lưu trữ sơ đồ trước đó (`04–10`, mốc thiết kế 26/12)

| # | Sơ đồ | Góc nhìn kiến trúc (lưu trữ) | SVG / PNG |
|---|---|---|---|
| **04** | **Platform Overview (v1)** (`2240×2360`) | Bản overview v1 trước khi tách bộ `c4-suite`. | [SVG](04-overview.svg) · [PNG](04-overview.png) |
| **05** | **System Diagram (v1)** (`2240×1380`) | Bản 25 luồng cơ bản. | [SVG](05-system-diagram.svg) · [PNG](05-system-diagram.png) |
| **06** | **Deployment Topology (v1)** (`2240×1380`) | Bản đối chiếu Local → Cloud v1. | [SVG](06-deployment-topology.svg) · [PNG](06-deployment-topology.png) |
| **07** | **CI/CD, WAP & Fault Recovery (v1)** (`2240×1420`) | Bản 4 cổng CI & 4 luồng hồi phục v1. | [SVG](07-ci-cd-recovery.svg) · [PNG](07-ci-cd-recovery.png) |
| **10** | **System Diagram Deep-Dive (7 Layers)** (`2600×2160`) | Bản 7 tầng vật lý v1. | [SVG](10-system-diagram-detailed.svg) · [PNG](10-system-diagram-detailed.png) |

> Các hình 04–10 giữ nguyên mốc thiết kế 26/12 để không gãy liên kết cũ. Dùng bộ [`c4-suite/`](c4-suite/README.md), [kiến trúc hiện tại](../architecture.md) và [nhật ký](../../HISTORY.md) cho bản mới nhất.

## 2. Trạng thái triển khai

| Phần hệ thống | Đã có trong repo | Nơi đối chiếu |
|---|---|---|
| Nguồn | Binance, OKX, DefiLlama bulk và lịch sử theo ngày | [Luồng nạp](../ingestion_design.md) |
| DuckDB | 4 view Bronze, 6 model Silver, 11 model Gold kể cả lịch sử có điều kiện, 2 model Ops | [Model và grain](../dbt_medallion_design.md) |
| Điều phối | 6 DAG. Hourly và Daily dùng Cosmos, History có 3 task riêng | [DAG và lịch](../airflow_orchestration_design.md) |
| Công bố | PostgreSQL, 4 nhóm phiên bản, 14 view nghiệp vụ | [Write–Audit–Publish](../dbt_medallion_design.md#thiết-kế-công-bố-một-phiên-bản) |
| Người đọc | [QuantVision](../../web/README.md) có Serving và preview | [Hợp đồng truy vấn](../../dashboard/data.py) |

## 3. Các sơ đồ chi tiết

### 3.1. Từ hai nguồn DeFi đến bảng điểm và trang phân tích

```mermaid
flowchart LR
    BULK["Bulk hoặc bản chụp chờ"] --> BRZ["Raw và Bronze"] --> STG["stg_protocol_fundamental"]
    STG --> FACT["fact_protocol_fundamental"]
    FACT --> SCORE["Screener theo ngày chốt"]
    FACT --> SNAP["Bản chụp"]
    HIST["API lịch sử"] --> INPUT["119 ngày"] --> H90["fact_defillama_history"]
    H90 --> UI["Lịch sử DeFi · 90 ngày"]
```

Sơ đồ chỉ quan hệ dữ liệu. Các đầu ra đi qua Daily hoặc History rồi tới Serving trước khi xuất hiện trên bản web dùng PostgreSQL.

### 3.2. Khi nào người dùng thấy bản mới?

```mermaid
flowchart TD
    A["Audit Bronze và freshness nguồn"] --> B["Cosmos và test dbt"]
    B -->|Hourly| H["Làm mới Ops"]
    B -->|Daily| W
    D["History · Nạp và kiểm lịch sử DeFi"]
    H --> W["Publisher"]
    D --> W
    W --> C{"Ghi ứng viên và audit đạt?"}
    C -->|Có| P["Đổi con trỏ trong transaction"]
    C -->|Không| K["Giữ bản đang đọc"]
    P --> V[("Bản Serving hiện hành")]
    K --> V
    V --> R["Reader của dashboard"]
    M["Watchdog theo lịch riêng"] -.->|Kiểm serving_releases| V
```

Nếu một bước bắt buộc trước publisher lỗi, pipeline dừng và các view tiếp tục đọc phiên bản cũ. Watchdog đọc trạng thái đã lưu theo lịch riêng, không phải task nối sau publisher.


### 3.3. Chỉnh sửa sơ đồ

Bộ C4 gồm SVG có thể chỉnh sửa và PNG để xem. Hai [bản đồ Excalidraw](excalidraw/README.md) có tệp nguồn riêng và PNG gốc nhúng bản vẽ.
