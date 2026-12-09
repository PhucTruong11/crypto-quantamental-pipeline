# Tài liệu Crypto & DeFi Lakehouse

## Từ Raw đến Silver

| Thứ tự | Đọc để làm gì |
|---|---|
| 1 | [Raw và provenance](raw-data-guide.md) — mở response BTC, xem kiểu cột Parquet và lần từ một nến về dữ liệu gốc. |
| 2 | [Bronze hiện có](bronze-implementation-guide.md) — tên bốn view, grain, kết quả đối soát và lệnh build trên lake đã lưu. |
| 3 | [Quy ước dbt](dbt-development-guide.md) — profile, macro, YAML, ref và test khóa ghép. |
| 4 | [Viết Silver](silver-implementation-guide.md) — mẫu incremental, receipt cũ/mới, NULL, backfill và các ca nghiệm thu. |
| 5 | [Kế hoạch Silver, Gold, Tests & Freshness](dbt-silver-gold-test-freshness-plan.md) — lộ trình 6 slice, hợp đồng Gold, 5 tầng test, freshness 2 lớp và thứ tự 4 PR. |

## Thiết kế và vận hành

| Phạm vi | Tài liệu |
|---|---|
| Mục tiêu phân tích và kiến trúc đích | [Yêu cầu](requirements.md) · [Kiến trúc và luồng dữ liệu](architecture.md) |
| Ingestion local | [Hợp đồng nguồn](ingestion_design.md) · [CLI, watermark và version danh mục](ingestion-runbook.md) |
| Mô hình phân tích | [Thiết kế Silver, Gold và publication](dbt_medallion_design.md) |
| Vận hành trên máy | [Docker local](docker-local.md) · [Hợp đồng shared Airflow](../AGENTS.md) · [GitHub và CI](github.md) |
| Các phase sau | [DAG nghiệp vụ](airflow_orchestration_design.md) · [Streaming 5 phút](kafka_streaming_design.md) · [Local → cloud](deployment.md) |

## Bằng chứng đã lưu

- [Nghiệm thu ingestion 50 mã, 05/12](reports/phase-1a-acceptance-2026-12-05.md) gồm độ phủ từng mã, watermark, replay và fault recovery.
- [Mẫu 10 mã, 04/12](reports/api-review-10-2026-12-04.md), [khảo sát 50 mã, 02/12](reports/api-quality-2026-12-02.md) và [điều tra TAO, giá, mapping/NULL](reports/data-quality-followup-2026-12-02.md) ghi nhận các lượt khảo sát trước nghiệm thu.
- [HISTORY](../HISTORY.md) ghi ngày và phạm vi từng phép đo. Payload và artifact của từng lượt nằm trong lake local.

## Sơ đồ kiến trúc đích

- **Bộ 4 Poster kỹ thuật chi tiết ([Mục lục sơ đồ](diagrams/README.md)):**
  - [04 — Overview toàn cảnh 3 lớp](diagrams/04-overview.svg)
  - [05 — System Diagram (Deployable Units & 25 luồng đánh số)](diagrams/05-system-diagram.svg)
  - [06 — Deployment Topology (Local 8 GB → Non-US Cloud)](diagrams/06-deployment-topology.svg)
  - [07 — CI/CD, WAP & Fault Recovery](diagrams/07-ci-cd-recovery.svg)
- **Các bản tóm tắt trước đó:** [Kiến trúc đích theo lớp (bản B)](diagrams/03-phuong-an-b-bang-trang.svg) · [Bản 01 tổng thể](diagrams/01-kien-truc-tong-the.svg) · [Bản A kỹ thuật](diagrams/02-phuong-an-a-so-do-ky-thuat.svg)
