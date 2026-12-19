# Tài liệu Crypto & DeFi Lakehouse

**Bắt đầu với [một nến BTC đi qua hệ thống](architecture.md).** Nếu đang tự viết dbt, mở ngay [bài thực hành](dbt/README.md) và [mã model Silver](../dbt/models/silver/stg_ohlcv_1h.sql) cạnh nhau.

## Hai cách đọc cùng một hệ thống

**Góc nhìn hệ thống** — Trả lời ai chạy việc gì, dữ liệu nằm ở đâu và sự cố nào ảnh hưởng người dùng.

**Góc nhìn kỹ thuật** — Mở code, lần theo điều kiện rẽ nhánh và kiểm kết quả bằng dữ liệu nhỏ.

| Tình huống | System · Thành phần phối hợp | Technical · Cách kiểm chứng |
|---|---|---|
| 08h đã có nến nhưng 09h chưa có | [Máy host, container và database](architecture.md#system-design--ai-gọi-ai-và-ai-giữ-dữ-liệu) | [Trình tự ghi và nhánh replay](ingestion_design.md#trình-tự-một-lượt-ghi) |
| Cùng nến bị gửi lại với hai giá | [Lúc nào dữ liệu đổi ở mỗi lớp?](architecture.md#khi-nào-người-dùng-thấy-dữ-liệu-mới) | [Thử A, A, B với Python](ingestion_design.md#thử-xung-đột-a-a-b-ngay-trong-bộ-nhớ) · [Lab dbt bốn lượt](dbt/README.md#8-bài-lab-độc-lập--viết-model-sửa-nến-rồi-gửi-lại-bản-cũ) |
| Tổng đúng số dòng nhưng chỉ số sai | [Độ phủ và cửa sổ phụ thuộc](dbt_medallion_design.md#ví-dụ-thiết-kế-một-fact-có-thể-kiểm-chứng) | [Cách đọc manifest, compiled SQL và kết quả test](dbt/README.md#nhìn-vào-artifact-để-xác-nhận) |
| Task báo thành công nhưng UI trống | [Đường đi từ máy host đến warehouse](docker-local.md#theo-dấu-một-container-từ-windows-đến-postgresql) | [Phạm vi thực của verify_runtime](airflow_orchestration_design.md#mổ-xẻ-task-verify_runtime) |
| Muốn đưa dữ liệu đến người dùng | [Công bố và khôi phục phiên bản](dbt_medallion_design.md#thiết-kế-công-bố-một-phiên-bản) | [Kiểm trước khi phát hành](deployment.md#từ-một-thay-đổi-code-đến-quyết-định-phát-hành) · [Ghép Gold với sự kiện](kafka_streaming_design.md#hợp-đồng-giữa-gold-và-consumer) |

**Nếu chỉ có thời gian thực hành một bài**, chọn lab dbt bốn lượt. Bạn có thể quan sát một dòng đổi từ 60% lên 62% rồi giữ 62% khi đọc lại bản cũ, hoàn toàn trên dữ liệu mô phỏng.

## Đọc theo stack

| Tôi muốn hiểu | Tài liệu chính | Tự kiểm khi đọc xong |
|---|---|---|
| Sản phẩm giải quyết vấn đề gì? | [Yêu cầu và thuật ngữ](requirements.md) · [Case study tám chương](case-study/README.md) | Khi nào dữ liệu phí chưa đủ để xếp hạng? |
| Công nghệ nào chịu trách nhiệm phần nào? | [Kiến trúc và lựa chọn công nghệ](architecture.md) · [Sơ đồ](diagrams/README.md) | Vì sao dùng cả DuckDB và PostgreSQL? |
| Python, HTTP, Raw, Parquet, state | [Ingestion từ CLI đến watermark](ingestion_design.md) | Vì sao chạy hai lần có thể thêm file Raw nhưng không thêm nến? |
| dbt Core, DuckDB, SQL, Jinja, YAML | [Thực hành từ Bronze đến Silver](dbt/README.md) | Khi nào Jinja chạy, khi nào SQL chạy? Vì sao sửa macro chưa chắc cập nhật hàng cũ? |
| Mô hình dữ liệu, dim, fact, SCD2 | [Thiết kế Medallion và kiểm chất lượng](dbt_medallion_design.md) | Join ngành theo thời gian thế nào để một nến không bị đếm hai lần? |
| Docker, Compose, Postgres, Streamlit | [Môi trường và runbook](docker-local.md) | Mount nào chứa dữ liệu thật? Reader được đọc gì? |
| Airflow và Cosmos | [Task, DAG, retry và lịch bù](airflow_orchestration_design.md) | Vì sao chạy lại DAG ngày cũ chưa chắc lấy lại được snapshot? |
| Kafka, Redpanda, WebSocket | [Thiết kế radar 5 phút](kafka_streaming_design.md) | Nếu consumer dừng sau khi ghi DB, điều gì có thể bị lặp? |
| GitHub Actions và cloud | [Kiểm thử, staging và production](deployment.md) | CI xanh đã chứng minh điều gì và còn thiếu phép thử nào? |

## Đọc theo việc đang làm

- **Truy vết dữ liệu** — [Xem Raw BTC](ingestion_design.md#xem-raw-btc) → [view Bronze](dbt/README.md#2-bronze-đọc-parquet-như-thế-nào) → [Silver chạy lại](dbt/README.md#4-viết-silver-và-chạy-lần-hai).
- **Tự viết model** — [Chọn grain](dbt_medallion_design.md) → [macro và SQL](dbt/README.md#3-từ-jinja-đến-sql) → [YAML và test](dbt/README.md#6-viết-yaml-và-kiểm-lỗi) → [build trên file riêng](dbt/README.md#7-thực-hành-trên-file-tạm).
- **Phát triển tiếp** — [Phụ lục SQL mẫu Gold, freshness và kiểm thử](dbt/gold-plan.md). Chỉ mở khi thiết kế phần tiếp theo.

## Phạm vi đã kiểm chứng

Mốc ghi nhận ngày 19/12/2026 trên bộ lake 12/12 gồm bốn view Bronze, seed danh mục, snapshot, bốn bảng staging incremental và hai dimension. Kết quả ghi trong [README dự án](../README.md) là `PASS=174 WARN=0 ERROR=0`, bao gồm tài nguyên được dựng và test. Đó là kết quả của lần đo lịch sử.

Gold, Ops/freshness dbt, công bố Serving nghiệp vụ, DAG batch và radar hoàn chỉnh còn trong thiết kế. Sơ đồ kiến trúc đích mô tả cả những phần này.

## Bằng chứng đã lưu

- [Nghiệm thu ingestion 50 mã, 05/12](reports/phase-1a-acceptance-2026-12-05.md) gồm độ phủ từng mã, watermark, replay và fault recovery.
- [Mẫu 10 mã, 04/12](reports/api-review-10-2026-12-04.md), [khảo sát 50 mã, 02/12](reports/api-quality-2026-12-02.md) và [điều tra TAO, giá, mapping/NULL](reports/data-quality-followup-2026-12-02.md) ghi nhận các lượt khảo sát trước nghiệm thu.
- [HISTORY](../HISTORY.md) ghi ngày và phạm vi từng phép đo (bao gồm lượt catch-up ngày `2026-12-12`: `53,177` dòng Bronze, `683/683` Raw `SHA-256`).

[Xem thư viện sơ đồ SVG, PNG, Excalidraw và Mermaid](diagrams/README.md).
