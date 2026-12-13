# Tích hợp airflow-platform

## Hướng dẫn phải đọc khi thay hạ tầng

Platform trên máy này ở `D:/Dev/Project/airflow-platform`. Đọc lần lượt `AGENTS.md`, `ARCHITECTURE.md`, `ONBOARDING.md`, rồi `resources.json`, `compose.yaml`, `compose.laplaptech.yaml` và overlay đang sử dụng. Nếu thiếu platform, xác định lại đường dẫn trước khi provision. Giữ các đăng ký, credentials, volumes và trạng thái DAG của những project đang dùng chung. Metadata `airflow_meta` dành riêng cho Airflow.

## Hồ sơ project

| Mục | Giá trị |
|---|---|
| Project key | `crypto_quant` |
| Runtime | `crypto-quant-runtime:local-v1`, build từ `Dockerfile` |
| DAG | `infra/dags`, prefix `crypto_quant_`, overlay `infra/platform.overlay.yaml` |
| Warehouse | `warehouse-laplaptech:5432/crypto_quant_dev` trên `laplaptech-lab`; từ host dùng `WAREHOUSE_HOST_PORT` của platform |
| Quyền | `crypto_quant_owner` tạo bảng trong `state` và `serving`; `crypto_quant_reader` chỉ đọc bảng Serving |
| Dữ liệu riêng | Bind mounts `.local/lake`, `.local/duckdb`; broker volume `crypto-quant_broker-data` |
| Config | `.env`, `.local/owner.env` và `.local/reader.env`; giữ ngoài Git và build context |
| Điều phối | `BudgetDockerOperator` đọc `projects.crypto_quant.tasks.check`, 1024 MiB / 1 CPU, 2 slot của `platform_memory` |
| Service tùy chọn | Streamlit 384 MiB / 0.5 CPU; Redpanda 768 MiB / 1 CPU; đăng ký trong `external_services` |
| Runbook | [Docker local](docs/docker-local.md) |
| Trạng thái | Hạ tầng local đã kiểm chứng ngày 29/11/2026 bằng DAG thủ công. Scheduler chung tắt, DAG Crypto paused. |

## Quy tắc triển khai

- Dùng image riêng cho xử lý của project. Dùng registry chung cho CPU/RAM/pool và giữ caps tương ứng khi chạy CLI.
- Kiểm tra identity/role bằng login project trước khi ghi. Chỉ dùng admin trong bước provision. Giữ quyền mặc định cho bảng mà owner tạo trong schema `serving`.
- Kiểm tra effective Compose, Docker thực tế, import và một lượt chạy có kiểm soát trước khi mở lịch DAG mới. DAG kiểm chứng hạ tầng giữ `schedule=None` và paused khi tạo.
- Kiểm tra run/task toàn platform và client SQL trước khi thay policy, recreate hoặc dừng dịch vụ chung. Dùng wrapper `platform.ps1` khi cần đầy đủ DAG mounts của cả hai repo. Không dùng `down -v` để dừng stack.
- Trạng thái onboarding hạ tầng và phạm vi kiểm chứng được ghi trong runbook. Thiết kế batch/realtime đầy đủ nằm trong các tài liệu kiến trúc.

## Codex data workflow

- Apply `data-pipeline-engineering` for ingestion/dbt/data-quality work and `market-data-quality` for Binance/OKX/DefiLlama semantics. Add `shared-airflow-operations` for shared infrastructure changes; read the live platform contract above.
- The folder currently contains a Crypto & DeFi lakehouse; distinguish implemented paths from phase plans. Do not assume stock-model training is present.
- `project_warehouse` MCP is local/read-only: `crypto_quant_dev` as `crypto_quant_reader`, limited to Serving by database privileges. It reads `.local/reader.env` internally and maps the Docker host to the platform's Windows host port. Do not use `.local/owner.env` for MCP.
- Confirm UTC candle boundaries, closed/open candle status, instrument/venue units, deduplication key and replay/watermark semantics for affected data. Read docs/ingestion_design.md and docs/dbt_medallion_design.md as relevant.
- MCP setup does not start Docker, unpause DAGs, ingest market history or implement planned phases. Read the current runbook before any such requested action.


<!-- de-foundation -->
## DE Foundation

Đọc `../DE_Foundation/rules/core.md` từ gốc dự án và chọn skill liên quan trước khi làm.
Giữ chỉ dẫn riêng của dự án và quyền đã được giao. Phản hồi bằng tiếng Việt.
Khi bàn giao, ghi phiên bản, kiểm tra thực tế và phần chưa chạy.
<!-- /de-foundation -->
