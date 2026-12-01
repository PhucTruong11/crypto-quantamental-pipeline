# Crypto & DeFi Lakehouse

Pipeline dữ liệu cho danh mục 50 tài sản crypto thuộc 5 nhóm ngành. Hệ thống kết hợp giá và orderflow từ Binance, nến ngày từ OKX để đối soát, cùng TVL, phí và doanh thu giao thức từ DefiLlama. Dữ liệu phục vụ phân tích thị trường, so sánh ngành, xếp hạng tài sản và phát hiện bất thường khi nến 5 phút đóng.

## Kiến trúc

[![Sơ đồ Crypto & DeFi Lakehouse từ API qua Raw và Bronze tới Gold, dashboard và radar 5 phút](docs/diagrams/03-phuong-an-b-bang-trang.png)](docs/diagrams/03-phuong-an-b-bang-trang.svg)

Nhấn vào sơ đồ để mở bản SVG. Batch theo giờ và theo ngày đưa dữ liệu qua Raw, Bronze, Silver và Gold. Streamlit đọc bản đã công bố từ lớp Serving. Nhánh realtime dự kiến dùng `asset_baseline_7d` do batch tạo để đánh giá nến 5 phút.

| Lớp | Công nghệ và trách nhiệm |
|---|---|
| **Thu thập** | Python lấy nến Binance `1h`/`1d`, nến OKX `1Dutc` và snapshot DefiLlama theo ngày. |
| **Lưu trữ và trạng thái** | Raw lưu payload gốc trong JSONL.gz kèm SHA-256. Bronze lưu Parquet theo ngày UTC. PostgreSQL giữ watermark và trạng thái lần chạy. |
| **Xử lý và phục vụ** | dbt + DuckDB chuẩn hóa dữ liệu và dựng Gold trong thiết kế local. Streamlit đọc `gold_export` hoặc PostgreSQL Serving bằng quyền chỉ đọc. |
| **Điều phối** | Docker Compose CLI chạy Phase 1A với scheduler chung tắt. Thiết kế Phase 1C dùng Airflow và Cosmos trên `airflow-platform`. |
| **Realtime** | Phase 2 dự kiến nối Binance WebSocket → Redpanda → detector → bảng cảnh báo và Telegram/Discord. |

## Trạng thái

- **Hạ tầng local đã kiểm chứng.** Airflow chạy thành công một DAG thủ công để kiểm tra quyền PostgreSQL, build model mẫu bằng dbt/DuckDB và đọc lại kết quả Parquet. Streamlit kết nối được bằng tài khoản reader, Redpanda đã qua kiểm tra gửi và nhận message. [Runbook Docker](docs/docker-local.md)
- **Kết nối nguồn đã kiểm tra từ Docker.** Binance trả dữ liệu nến `1h`/`1d`, OKX trả nến `1Dutc`, DefiLlama trả bốn response bulk. [Thiết kế ingestion](docs/ingestion_design.md)
- **Phase 1A lên kế hoạch cho 30/11/2026.** Mục tiêu là ghi dữ liệu thật vào Raw/Bronze, kiểm watermark và chứng minh lượt chạy lại không nhân đôi dữ liệu. [Kế hoạch Phase 1A](docs/phase-1a-plan-2026-11-30.md)

## Chạy local

Project dùng lại warehouse PostgreSQL của `airflow-platform` qua mạng `laplaptech-lab`. Database `crypto_quant_dev`, runtime image và lake thuộc riêng project. `.env.example` mô tả biến cấu hình. `.env` và credentials trong `.local/` được giữ ngoài Git.

- Đọc cách chuẩn bị môi trường, chạy kiểm tra runtime và vận hành từng service. [Runbook Docker](docs/docker-local.md)
- Đọc các giới hạn tài nguyên, quyền truy cập và cách phối hợp với project dùng chung scheduler. [Quy ước tích hợp platform](AGENTS.md)

## GitHub và kiểm thử

Workflow `CI` kiểm Python, dbt/DuckDB fixture, Docker runtime với PostgreSQL tạm và secret trong lịch sử Git. Các mẫu PR/issue hỗ trợ ghi bằng chứng kiểm thử và công việc theo phase. [Hướng dẫn GitHub và phạm vi CI](docs/github.md)

## Tài liệu thiết kế

[Mục lục](docs/README.md) · [Yêu cầu](docs/VN_stock_pipeline_requirements.md) · [Ingestion](docs/ingestion_design.md) · [dbt Medallion](docs/dbt_medallion_design.md) · [Airflow và Cosmos](docs/airflow_orchestration_design.md) · [Realtime](docs/kafka_streaming_design.md) · [Triển khai](docs/VN_stock_pipeline_deployment_architecture.md)
