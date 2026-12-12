# Bộ Sơ đồ Kiến trúc Chi tiết — Crypto & DeFi Quantamental Platform

Bộ 4 poster kiến trúc full-scale dưới đây mô tả trọn vẹn hệ thống từ **các phần đã nghiệm thu thực tế** (`Phase 1A` ingestion 50 mã, Raw `SHA-256`, Bronze `DECIMAL(38,18)`, 4 view `main_bronze`, Docker `1 GiB / 0 swap`, PostgreSQL RBAC, GitHub Actions CI) đến **kiến trúc đích hoàn chỉnh** (`Phase 1B–1C` Silver/Gold & WAP, `Phase 2` 5m Anomaly Radar, `Phase 3` Non-US Cloud).

Mỗi sơ đồ có cả bản **Vector `.svg`** (phóng to không vỡ nét) và bản **High-DPI `.png`**:

| # | Sơ đồ | Góc nhìn kiến trúc | File Vector & PNG |
|---|---|---|---|
| **04** | **Platform Overview** (`2240×2360`) | Toàn cảnh 3 lớp: `Layer 1` Data Platform (`DP1 → DP4` kèm flowchart từng bước, cổng kiểm định lục giác & làn streaming `5m` qua Redpanda), `Layer 2` Analytics/UI & 0-HTTP Replay, `Layer 3` Observability/Maintenance & Zero-Rewrite Cloud Promotion, cùng dải `Shared Services` 7 trụ cột. | [SVG](04-overview.svg) · [PNG](04-overview.png) |
| **05** | **System Diagram** (`2240×1380`) | Các đơn vị triển khai (container, CLI, DB, storage, cloud) gắn tag runtime/profile cùng **25 luồng dữ liệu đánh số theo màu**: `B1–B10` (Batch & WAP), `R1–R7` (5m Radar & DLQ), `S1–S3` (State & 0-HTTP Replay), `O1–O2` (Airflow `BudgetDockerOperator`), `C1–C3` (Cloud Promotion). | [SVG](05-system-diagram.svg) · [PNG](05-system-diagram.png) |
| **06** | **Deployment Topology** (`2240×1380`) | Đối chiếu hạ tầng **Windows 11 + WSL2 Docker (`8192 MiB` budget dùng chung `airflow-platform`)** với **Phase 3 Non-US Cloud (`ap-singapore-1` / EU + GCS/R2 + BigQuery + Public BI)** và GitHub Actions SaaS qua **9 đường mạng đánh số (`1–9`)**, bind mount & cấu hình chuyển đổi. | [SVG](06-deployment-topology.svg) · [PNG](06-deployment-topology.png) |
| **07** | **CI/CD, WAP & Fault Recovery** (`2240×1420`) | 4 cổng kiểm thử phát hành (`J1` Python/Ruff/dbt 2-run hash, `J2` Docker cgroup & PG RBAC, `J3` Gitleaks full history, `J4` nghiệm thu 50 mã `331.836` ô số) và 4 quy trình tự hồi phục (`W1` 0-HTTP Replay & Receipt Guard, `W2` Crash Recovery 2 pha, `W3` WAP Gate, `W4` Streaming Offset/DLQ). | [SVG](07-ci-cd-recovery.svg) · [PNG](07-ci-cd-recovery.png) |

---

### Đối chiếu với dữ liệu thực tế

**08 · Raw → Bronze → dbt** ([SVG](08-raw-bronze-2026-12-12.svg) · [PNG](08-raw-bronze-2026-12-12.png)) ghi lại **lượt bù đầu tiên** ngày 12/12/2026, dừng trước 08/12 lúc 02:00 UTC cho nến giờ. Sơ đồ chỉ rõ đường dẫn lake 50 mã, thứ tự ghi watermark và số dòng từng view. Xem [nhật ký](../../HISTORY.md) để biết kết quả các lượt sau.

### Các bản sơ đồ tóm tắt trước đó
- [03 — Kiến trúc đích theo lớp (bảng trắng)](03-phuong-an-b-bang-trang.svg) · [PNG](03-phuong-an-b-bang-trang.png)
- [01 — Kiến trúc tổng thể](01-kien-truc-tong-the.svg) · [PNG](01-kien-truc-tong-the.png)
- [02 — Sơ đồ kỹ thuật (bản A)](02-phuong-an-a-so-do-ky-thuat.svg) · [PNG](02-phuong-an-a-so-do-ky-thuat.png)
