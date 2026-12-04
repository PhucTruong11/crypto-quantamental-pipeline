# Tài liệu Crypto & DeFi Quantamental Lakehouse

Project thu thập giá/orderflow từ Binance, nến ngày OKX để đối soát và TVL/fees/revenue từ DefiLlama cho danh mục mục tiêu 50 tài sản. Mục lục phân biệt vận hành hiện có, thiết kế cần triển khai và bằng chứng lịch sử.

## Đọc từ đâu?

1. [README tổng quan](../README.md): insight, cấu trúc repo và lộ trình.
2. [Review mẫu 10 mã ngày 04/12](api-review-10-2026-12-04.md): dữ liệu đã kiểm, Decimal và các case còn mở.
3. [Kế hoạch code Phase 1A](phase-1a-implementation-plan.md): các slice tiếp theo cho Raw/Bronze/state.
4. [Checklist nghiệm thu Phase 1A](phase-1a-plan-2026-11-30.md): watermark, rerun, replay và phục hồi lỗi.
5. [Docker local](docker-local.md): lệnh vận hành trên shared platform của máy này.

Đã kiểm chứng hạ tầng local và công cụ khảo sát/xuất mẫu API; chưa nghiệm thu ingestion nghiệp vụ Raw/Bronze/watermark. Số đo có ngày và cửa sổ cụ thể nằm trong báo cáo cùng [HISTORY.md](../HISTORY.md).

## Thiết kế và phạm vi

| Tài liệu | Nội dung | Trạng thái |
|---|---|---|
| [requirements.md](requirements.md) | Phạm vi, FR/NFR và câu hỏi phân tích | Tiêu chí đích; không phải danh sách đã hoàn thành |
| [architecture.md](architecture.md) | Các lớp dữ liệu, flow, model và phase gate | Thiết kế tổng thể |
| [deployment.md](deployment.md) | Ranh giới shared platform và lộ trình local → staging → production | Local có runbook; cloud chưa triển khai |
| [ingestion_design.md](ingestion_design.md) | Binance/OKX/DefiLlama, Raw/Bronze, lookback, replay | Thiết kế Phase 1A; probe API đã có riêng |
| [dbt_medallion_design.md](dbt_medallion_design.md) | Silver/Gold, quantamental, kiểm chất lượng và publish | Model nghiệp vụ chưa triển khai |
| [airflow_orchestration_design.md](airflow_orchestration_design.md) | Các DAG nghiệp vụ và chính sách điều phối | DAG nghiệp vụ chưa triển khai; scheduler chung giữ tắt |
| [kafka_streaming_design.md](kafka_streaming_design.md) | Nến WebSocket 5m, Redpanda, detector và DLQ | Phase 2 tùy chọn; producer/detector chưa triển khai |

## Vận hành và triển khai

| Tài liệu | Dùng khi |
|---|---|
| [AGENTS.md](../AGENTS.md) | Kiểm tra hợp đồng project, đường dẫn platform, quyền và resource policy |
| [docker-local.md](docker-local.md) | Bật thành phần cần thiết, chạy kiểm chứng và giữ lịch các project dùng chung |
| [github.md](github.md) | Chạy CI offline, mở PR và promote develop → main |
| [phase-1a-implementation-plan.md](phase-1a-implementation-plan.md) | Viết từng slice ingestion và test tương ứng |
| [phase-1a-plan-2026-11-30.md](phase-1a-plan-2026-11-30.md) | Đọc checklist nghiệm thu đã lập ngày 30/11; cửa sổ chạy mới phải chọn rõ |

Quy trình thay hạ tầng phải đọc các tài liệu platform theo [AGENTS.md](../AGENTS.md). Các tên warehouse/network có `laplaptech` là định danh đang dùng chung, không phải tài liệu của domain khác.

## Bằng chứng và lịch sử

| Tài liệu | Phạm vi đo |
|---|---|
| [api-quality-2026-12-02.md](api-quality-2026-12-02.md) | Baseline khảo sát 50 mã ngày 02/12; archive và giới hạn nguồn |
| [data-quality-followup-2026-12-02.md](data-quality-followup-2026-12-02.md) | Xử lý coverage TAO, mapping/null và điều tra lệch giá |
| [api-review-10-2026-12-04.md](api-review-10-2026-12-04.md) | Kiểm lại mẫu 10 mã nhận ngày 03/12; chưa chứng minh Bronze/watermark |
| [HISTORY.md](../HISTORY.md) | Nhật ký triển khai, cửa sổ dữ liệu, kết quả và việc còn mở |

Giữ báo cáo cũ để đối chiếu; chúng không xác nhận trạng thái API hoặc Docker ở thời điểm đọc. Payload, manifest và cấu hình thật nằm trong `.local/`, ngoài Git.

## Sơ đồ

[![Kiến trúc đích Crypto & DeFi Lakehouse](diagrams/03-phuong-an-b-bang-trang.png)](diagrams/03-phuong-an-b-bang-trang.svg)

- [Bản 01: kiến trúc tổng thể](diagrams/01-kien-truc-tong-the.svg).
- [Bản 02: sơ đồ kỹ thuật](diagrams/02-phuong-an-a-so-do-ky-thuat.svg).
- [Bản 03: phương án B chi tiết](diagrams/03-phuong-an-b-bang-trang.svg).

Các sơ đồ mô tả kiến trúc đích. Phase 1A là Raw/Bronze/state; Phase 1B là model dbt; Phase 1C là DAG nghiệp vụ, publish và dashboard; Phase 2 là radar tùy chọn; Phase 3 là cloud sau khi local đạt nghiệm thu.
