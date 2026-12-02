# Crypto & DeFi Quantamental Pipeline — Project Vision & Documentation Hub

> Phiên bản: 2.0 (Chốt Phương án 1: `Binance` + `OKX` + `DefiLlama`) | Trạng thái: Sẵn sàng dựng code Phase 1 & vẽ kiến trúc Whimsical

---

## 1. Tầm nhìn Dự án (Project Vision)

Xây dựng một hệ thống **Data Engineering Lakehouse End-to-End** hoàn chỉnh cho thị trường **Crypto & DeFi (50 mã Curated thuộc 5 ngành)** — chạy bền 4–6 tháng trên hạ tầng chi phí gần **\$0**, hợp lệ công khai làm portfolio thực chiến, và trả lời được các câu hỏi phân tích định lượng (Quantamental):

- **Dữ liệu thị trường + Orderflow (`1h` / `1d`):** Nến OHLCV, `taker_buy_ratio`, `avg_trade_size_usd`, hiệu ứng thanh khoản 3 phiên **Á – Âu – Mỹ**.
- **Dữ liệu cơ bản On-chain (`1d`):** TVL, Protocol Fees 30d, Protocol Revenue 30d, Capital Efficiency (`Fee / TVL`), `P/S` chuẩn hoá theo `parentProtocol`.
- **Phân tích định lượng nâng cao:** Tương quan 5 ngành, tách **Residual Alpha** khỏi **BTC-Beta**, Screener 6 nhân tố xếp hạng Percentile trong ngành có xử lý `NULL` minh bạch (`RANKED` / `PARTIAL` / `NOT_RANKABLE`).
- **Realtime Insight gọn đúng chất (Phase 2):** **Live 5m Anomaly Radar** dùng **Mini-Lambda Pattern** (`Binance WS :443` → `Redpanda/Kafka` → `Anomaly Detector` đối chiếu `gold.asset_baseline_7d` của tầng Batch).

---

## 2. Bản đồ Tài liệu (Reading Map)

Để chạy trên máy này, xem [Docker local và Airflow dùng chung](docker-local.md). Runbook ghi các cổng thật, biến môi trường, quyền PostgreSQL và cách thử riêng DAG Crypto.

Khảo sát nguồn: [baseline ngày 02/12/2026](api-quality-2026-12-02.md) và [xử lý ngoại lệ, kiểm thử lại](data-quality-followup-2026-12-02.md). Các mốc triển khai và số đo trước/sau nằm trong [HISTORY.md](../HISTORY.md).

### Sơ đồ kiến trúc

[![Kiến trúc Crypto và DeFi. Ba API cấp dữ liệu cho batch trong Docker Compose. Radar ghép nến WebSocket với baseline do batch công bố.](diagrams/01-kien-truc-tong-the.png)](diagrams/01-kien-truc-tong-the.svg)

Nhấn vào hình để mở bản vector. Lần theo mũi tên xanh ngọc để xem dữ liệu đi từ nguồn tới dashboard, nét đứt tím để xem Airflow và dbt điều phối tác vụ, nét chấm xám để tìm nơi lưu trạng thái. Mũi tên cam đánh dấu đường xử lý lỗi.

Sơ đồ tổng thể mô tả thiết kế v2.0. Batch ở Phase 1 cung cấp baseline 7 ngày cho radar tùy chọn ở Phase 2. Bản SVG nhúng logo từ Simple Icons 14.15.0 và có thể mở ngoại tuyến.

### A. Tài liệu Tổng thể (High-Level & Operations)
| Tài liệu | Nội dung cốt lõi | Đọc khi nào? |
|---|---|---|
| [VN_stock_pipeline_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_architecture.md) | Kiến trúc tổng thể v2.0, luồng dữ liệu, 10 bài học từ Stress-Test 50 mã, lộ trình Phase 1–3 | Bắt đầu dự án / trình bày tổng quan |
| [VN_stock_pipeline_requirements.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_requirements.md) | Yêu cầu chức năng (`FR`), phi chức năng (`NFR`), từ điển khái niệm, Decision Log & câu hỏi nghiệp vụ | Đối chiếu tiêu chí hoàn thành (Definition of Done) |
| [VN_stock_pipeline_deployment_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_deployment_architecture.md) | `docker-compose.yml` theo profile, cấu hình Cloud (VPS SG/EU + R2/GCS + BigQuery), CI offline & Runbook | Khi dựng Docker, viết CI hoặc đưa lên Cloud |

### B. Tài liệu Chuyên sâu 4 Trụ cột Kỹ thuật (Component Deep-Dives)
| Trụ cột | Tài liệu | Điểm nhấn Kỹ thuật DE cần nắm |
|---|---|---|
| **1. Ingestion** | [ingestion_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/ingestion_design.md) | 12 cột Binance + OKX cross-check + 3 bulk API DefiLlama (`parentProtocol`); `ThreadPool(6)` + `TokenBucket`; 5 lớp phòng thủ (`exchangeInfo`, `close_time < now`, `STALE_SYMBOL`, `Decimal`, `dt = date(bar_ts)`); atomic write & Replay từ Raw `.jsonl.gz` |
| **2. Airflow & Cosmos** | [airflow_orchestration_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/airflow_orchestration_design.md) | 4 DAG (`batch_hourly`, `batch_daily`, `watchdog`, `maintenance`); tối ưu `< 20s` (không map 50 task); tự phục hồi sau mất điện qua `lookback_days` động; Cosmos `LoadMode.DBT_MANIFEST` chỉ ở `batch_daily`; pool `dbt_duckdb=1` & WAP gate |
| **3. dbt Medallion** | [dbt_medallion_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/dbt_medallion_design.md) | 1 bộ SQL chạy cả `DuckDB` (dev/CI) & `BigQuery` (prod); Hive Partition Pruning động; SCD2 `snap_dim_asset`; `safe_ratio` & `asset_baseline_7d`; 4 singular cross-check tests + Data Contracts + tách hẳn Serving khỏi `.duckdb` |
| **4. Kafka / Redpanda** | [kafka_streaming_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/kafka_streaming_design.md) | Phase 2 **Live 5m Anomaly Radar** theo Mini-Lambda Pattern; WebSocket `:443` (`x=true`); topic `raw.kline_5m` (3 partitions, key=`symbol`) & `dlq.kline_5m`; manual offset commit + idempotent Postgres upsert; 4 luật phát hiện bất thường & giám sát lag |

---

## 3. Lộ trình Thực thi theo Thứ tự (Execution Roadmap)

```mermaid
flowchart LR
    P0["Spike 50 mã<br/>(ĐÃ XONG 27/11/2026)<br/>Khóa 10 rủi ro thực tế"] --> P1A["Phase 1A (Tuần 1–2)<br/>Ingestion + LakeWriter +<br/>Postgres State + Fixtures CI"]
    P1A --> P1B["Phase 1B (Tuần 3–4)<br/>dbt Bronze/Silver/Gold +<br/>Tests đối soát + Idempotency CI"]
    P1B --> P1C["Phase 1C (Tuần 5–6)<br/>Airflow 4 DAGs + Cosmos +<br/>gold_export + Streamlit 4 tab"]
    P1C --> P2["Phase 2 (Tuần 7–9)<br/>WS :443 -> Redpanda -> Anomaly<br/>Detector + Telegram Alert"]
    P2 --> P3["Phase 3 (Tháng 3–4)<br/>VPS SG/EU + R2/GCS + BigQuery +<br/>Public Portfolio Dashboard"]
```
