# QuantVision · Bộ 5 bản đồ kiến trúc Excalidraw

[Về dự án](../../../README.md) · [Tổng mục lục sơ đồ](../README.md) · [Bộ C4](../c4-suite/README.md)

Chọn ảnh để phóng to. Để chỉnh sửa từng khối, chữ, biểu tượng hoặc đường nối, tải **tệp `.excalidraw`** hoặc **PNG gốc** (*Download raw file*, đã nhúng sẵn scene Excalidraw) rồi kéo trực tiếp vào [Excalidraw](https://excalidraw.com/). Các bản `-preview.png` dùng để tải nhanh trên GitHub.

## 01 · Hệ thống trên AWS Lightsail (Mumbai · Bản mở rộng đầy đủ các lớp)

[PNG gốc · 11 006 × 9 427](01-system.png) · [Tệp Excalidraw](01-system.excalidraw)

Bản đồ tổng thể mở rộng đầy đủ các tầng vận hành thật (`647` thành phần, `44` biểu tượng công nghệ, `113` luồng liên kết):
- **Trái:** GitHub Actions CI + Selective SSH CD (`deploy_remote.sh`, Path Router `0s/10s/60s`, Active-Batch Wait Guard, Post-Deploy Gate `/health` + `/ready`), thông số Lightsail 4 GB (`BudgetDocker` `1 GiB / 1 CPU / 256 PID`, `airflow_meta` tách biệt), bộ Ingestion & Self-Healing (`flock`, Raw Archive SHA-256, Listing/Delisting Guard, Selective Gap Repair `1/3/6/24h`, Deribit `1,732+` hợp đồng) và Private Ops SSH + Retention 90 ngày.
- **Giữa:** Metadata Catalog & Lineage, Apache Airflow 3 + Cosmos (đủ **6 DAG UTC + 1 manual**, `flock` & shared pool), Lakehouse Medallion + Hợp đồng phân tích (`Calendar Rolling Windows RANGE INTERVAL`, `RANKED != PARTIAL`, loại `std_vol_5m_usd` khỏi ML, `108/108` dbt tests), PostgreSQL 16 với **Dual Watermark**, `state.known_gaps`, cổng **WAP 3 trạng thái (`HEALTHY / DEGRADED / FAILED`)**, `StateStore.migrate()`, nhánh **P5-D Kafka / Redpanda Outbox (`Opt-In · Default OFF`)** và cụm Observability `<= 350 MiB`.
- **Phải:** S3 DR (`02:30 UTC`, SSE-S3, Scoped IAM, Local Docker Restore Drill), `DuckDNS → Caddy Auto-TLS :443` (chặn `/metrics 403`) → `QuantVision Web` (`20` màn hình, ETag `304`), `Quant Copilot v0.3` (`dev-ai-harness`, 2–3 cửa sổ song song BYOK) và khối **Local-Only** (`scripts.mcp_server` + `23-Case Golden Eval`).

[![01 Hệ thống trên AWS Lightsail](01-system-preview.png)](01-system.png)

[Cấu hình Lightsail](../../../infra/aws/compose.yaml) · [Runbook AWS](../../../infra/aws/README.md) · [Lịch chạy Airflow](../../airflow_orchestration_design.md)

## 02 · Từ một nến đến Dashboard & Copilot (Luồng dữ liệu đánh số — có P5-D Kafka)

[PNG gốc · 13 857 × 11 538](02-flows.png) · [Tệp Excalidraw](02-flows.excalidraw)

Bắt đầu từ **B1** bên trái, lần theo nhánh sửa nến thiếu **G**, lịch sử DeFi **H**, quyền chọn Deribit **D**, cổng kiểm định công bố **P** đến khi PostgreSQL chuyển con trỏ nguyên tử, tiếp nối nhánh **K (`P5-D Kafka / Redpanda Outbox + ZSTD Claim-Check`, `Opt-In · Default OFF`)**, rồi đọc nhánh phục vụ web **R**, AI Copilot **A**, MCP cục bộ **M** và giám sát **O** bên phải.

[![02 Đường đi dữ liệu đánh mã từ nguồn tới Dashboard và Copilot](02-flows-preview.png)](02-flows.png)

| Mã | Nhánh xử lý chính | Mã nguồn đối chiếu |
|---|---|---|
| `X · B` | Airflow/Cosmos điều phối nạp dữ liệu, kiểm định và chạy dbt trên DuckDB | [Hourly](../../../infra/dags/crypto_quant_batch_hourly.py) · [Daily](../../../infra/dags/crypto_quant_batch_daily.py) |
| `G` | Dual watermark, `state.known_gaps` và tự động tải bù từ Raw trước rồi mới gọi API | [Ingestion design](../../ingestion_design.md) · [gap_repair.py](../../../src/ingestion/gap_repair.py) |
| `H · D` | Lịch sử hồi cứu DefiLlama 90 ngày và chuỗi quyền chọn Deribit độc lập ngoài Binance WAP | [History DAG](../../../infra/dags/crypto_quant_defillama_history.py) · [options.py](../../../dashboard/options.py) |
| `P` | Cổng chất lượng 3 trạng thái (`HEALTHY` / `DEGRADED >=90%` / `FAILED <90%`) và Rollback `<1s` | [quality_governance.py](../../../src/ops/quality_governance.py) · [wap.py](../../../src/load/wap.py) |
| `K` | **P5-D Kafka / Redpanda (`Opt-In · Default OFF`):** `outbox-relay` → `serving.release.v1` (4p) → `serving-consumer` xác minh SHA-256 Claim-Check ZSTD / đẩy `serving.dlq.v1` | [outbox.py](../../../src/load/outbox.py) · [claim_check.py](../../../src/ingestion/claim_check.py) · [Kafka P5-D](../../kafka_streaming_design.md) |
| `R` | FastAPI đọc 15 view `serving.*` trong giao dịch `REPEATABLE READ`, cache 60s + Weak ETag `304` | [main.py](../../../web/backend/main.py) · [data.py](../../../dashboard/data.py) |
| `A · M` | AI Copilot v0.3 BYOK (1 cửa sổ / 2–3 cửa sổ song song, tool RO, Hybrid Completion) & MCP stdio *(nhánh `dev-ai-harness`)* | [Thiết kế AI & ML](../../ai_ml_harness.md) · `web/backend/harness/engine.py` · `scripts/mcp_server.py` |
| `O` | Quant Exporter, Prometheus 30s, Grafana Alerting, P5-D lag monitor và Watchdog `:30 UTC` | [Watchdog](../../../infra/dags/crypto_quant_watchdog.py) · [operations.md](../../operations.md) |

## 03 · AI Harness v0.3 (Multi-User BYOK) & ML Platform v0.2 (Point-in-Time)

[PNG gốc · 13 333 × 9 300](03-ai-ml.png) · [Tệp Excalidraw](03-ai-ml.excalidraw)

Tách bạch hoàn toàn hai nhánh trí tuệ nhân tạo xoay quanh trục dữ liệu đã kiểm định ở giữa:
- **Bên trái (`AI Harness v0.3 · dev-ai-harness`):** Giao diện `1 cửa sổ` ↔ `So sánh 2–3 cửa sổ song song` (`sessionStorage`, `POST /api/copilot/models` tải model sống theo key cá nhân), lớp bảo vệ đa người dùng (chống spoof proxy IP, giới hạn `24/phút`, chống trùng theo `tabId:slot`, `Semaphore(12)→503`), cổng chặn mã lạ `0 ms / 0 token`, **Hybrid Tool Completion (`budget=4`)**, 6 tool Python chỉ đọc, hậu kiểm số `verify_numeric_grounding`, **Local MCP Server (`scripts/mcp_server.py`)** và bộ **23 ca đánh giá (`quick` / `hard` / `full`)**.
- **Bên phải (`ML Platform v0.2 · Planned · Local CPU`):** Phòng nghiên cứu Point-in-Time chống rò rỉ dữ liệu tương lai trên DuckDB cô lập (`complete_watermark`, loại `known_gaps`, cửa sổ lịch `RANGE INTERVAL`, loại `std_vol_5m_usd`, tách `RANKED` / `PARTIAL`), nhãn mở cửa 24h, Walk-Forward toàn cục UTC + quy tắc dừng sớm, đóng gói artifact ký SHA-256 sang Shadow Batch Scorer (`S6`) và giám sát PSI Drift + Kill-Switch.

[![03 Kiến trúc AI Harness v0.3 Multi-User BYOK và ML Platform v0.2](03-ai-ml-preview.png)](03-ai-ml.png)

[Thiết kế AI & ML](../../ai_ml_harness.md) · [Roadmap](../../../tasks/roadmap.md#versions) · *(mã nguồn trên nhánh `dev-ai-harness`: `plan/ai_harness.md`, `scripts/eval_copilot.py`)*

## 04 · CI/CD Chọn Lọc, Điều Phối Airflow (`X1–X6`), Tự Phục Hồi v0.0.5 & S3 DR

[PNG gốc · 13 333 × 10 580](04-cicd-resilience.png) · [Tệp Excalidraw](04-cicd-resilience.excalidraw)

Mô tả trọn vẹn vòng đời CI/CD, điều phối runtime, tự phục hồi và sao lưu trên **AWS Lightsail 4 GB Mumbai (`ap-south-1`)**:
- **Trái (`CI` & `CD`):** Cổng PR 5 job (`ruff`, `pytest + PG16`, `dbt 108/108`, `Vitest + Vite + Playwright`, `lineage --check`, `Gitleaks`) → triển khai SSH chọn lọc qua [deploy_remote.sh](../../../infra/aws/deploy_remote.sh) (bỏ qua 0s khi chỉ sửa docs, chờ container batch đang chạy xong qua `X4` mới restart, tự kiểm `/api/health` + `/api/ready` + warm-up `/api/dashboard`).
- **Giữa (`G` & `W` · v0.0.5 Resilience):** Tách `observed_wm` / `complete_wm`, bảng `state.known_gaps` (`1h / 3h / 6h / 24h`), tự động sửa nến thiếu (Raw trước rồi mới gọi API), cửa sổ lịch `RANGE INTERVAL`, cổng WAP 3 trạng thái và Rollback `<1s`.
- **Phải (`X1–X6` Điều phối Airflow, S3 DR & Ops):** Đủ **6 DAG UTC + 1 manual** (`Hourly :05` → `Deribit :05`, `Daily 00:15`, `History 01:45`, `Maintenance 02:00`, `Watchdog :30`, `Platform Check`), `Shared Pool + BudgetDocker (1 GiB / 1 CPU / 256 PID)`, `flock + Advisory Lock`, nhánh **P5-D Kafka Outbox (`K · opt-in`)**, sao lưu `02:30 UTC` kiểm SHA-256 lên `s3://crypto-quant-dr-phuc-truong`, diễn tập restore Docker và cụm Prometheus/Grafana `<= 350 MiB`.

[![04 CI/CD chọn lọc, Điều phối Airflow, Tự phục hồi v0.0.5 và S3 DR](04-cicd-resilience-preview.png)](04-cicd-resilience.png)

[Workflow Deploy AWS](../../../.github/workflows/deploy-aws.yml) · [Script Deploy Remote](../../../infra/aws/deploy_remote.sh) · [Vận hành](../../operations.md)

## 05 · Kiến trúc chuyên sâu AI Harness v0.3 (Multi-User BYOK · Grounding · MCP · Eval)

[PNG gốc · 13 485 × 10 124](05-ai-harness.png) · [Tệp Excalidraw](05-ai-harness.excalidraw)

Bản đồ white-box tách riêng hoàn toàn cho nhánh **Quant Copilot v0.3 (`dev-ai-harness` · đã kiểm chứng cục bộ)** với **411 thành phần, 20 biểu tượng công nghệ, 64 luồng đánh mã (`U · S · H · T · L · M · E`)**:
- **Trái (`Client UI · Caddy Edge · Fail-Closed Safety`):** Chế độ `1 cửa sổ (760px)` ↔ `So sánh 2–3 cửa sổ song song (1340px)` qua `Promise.allSettled`, kho key chỉ nằm ở `sessionStorage` (`X-LLM-Api-Key`), Caddy `:443` + bộ phân giải IP chống giả mạo XFF (`_is_trusted_proxy`), giới hạn `24 req/phút` + `tabId:slot` chống xung đột `409` sau NAT, `BoundedSemaphore(12) → 503` bảo vệ RAM Lightsail 4 GB và **4 cổng an toàn đóng chặt (`safety.py`)**: Unicode NFKC/ZWJ, ẩn secret, chặn SQLi/prompt injection và **cổng chặn mã ngoài danh mục `0 ms / 0 token`**.
- **Giữa (`Orchestrator · 6 Read-Only Tools · Grounding`):** `HarnessSnapshot` đọc 15 view `serving.*` trong 1 giao dịch `REPEATABLE READ 5s`, bộ lập kế hoạch kết hợp (`Deterministic` + `BYOK Call 1` + **Hybrid Tool Completion `budget<=4`** + Pydantic Allowlist), **6 công cụ Python chỉ đọc** + `ReleaseKeyedToolCache` (tự hủy khi WAP đổi release; `get_data_quality` luôn bỏ qua cache), `TOOL_EVIDENCE` → `Call 2` (bỏ phần `thought`) → máy trạng thái **Graceful Fallback** → hậu kiểm số **`verify_numeric_grounding`** (hiểu số Việt Nam `\$1.600`, `5m`, ngày tháng) → 4 chế độ trả về (`llm_grounded` · `deterministic` · `fallback_det` · `rejected`).
- **Phải (`5 BYOK APIs · Local MCP · 23-Case Eval`):** Adapter chống SSRF khóa cứng 5 host HTTPS (`Google AI Studio`, `Groq Cloud`, `OpenAI`, `xAI`, `OpenRouter`) kèm ánh xạ lỗi dễ hiểu; **Local Read-Only MCP Server (`scripts/mcp_server.py`)** qua `JSON-RPC 2.0 stdio` tái sử dụng trực tiếp 6 tool; và bộ **23 ca đánh giá (`scripts/eval_copilot.py` — `quick / hard / full`)** + Prometheus `/metrics` nội bộ.

[![05 Kiến trúc chuyên sâu AI Harness v0.3 Multi-User BYOK](05-ai-harness-preview.png)](05-ai-harness.png)

[Thiết kế AI & ML](../../ai_ml_harness.md) · *(mã nguồn nhánh `dev-ai-harness`: `web/backend/harness/{engine,providers,safety,tools}.py`, `scripts/mcp_server.py`, `scripts/eval_copilot.py`)*

---

### Tham khảo phong cách thiết kế

Cấu trúc phân vùng, mật độ luồng đánh số và nét vẽ tay Excalidraw học hỏi từ [Multi-channel Data & AI Platform](https://github.com/Babyfat012/multi-channel-data-ai-platform/tree/main/docs/diagrams) và [E-Wallet Data & AI Platform](https://github.com/HuyyGiaa/ewallet-data-ai-platform/tree/main/docs/architecture). Biểu tượng công nghệ từ [SVG Logos](https://github.com/gilbarbara/logos) và [Simple Icons](https://github.com/simple-icons/simple-icons) qua Iconify.
