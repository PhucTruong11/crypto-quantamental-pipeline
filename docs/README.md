# Tài liệu Crypto & DeFi Lakehouse

[**Xem bộ 5 sơ đồ Excalidraw QuantVision**](#excalidraw) · [Chú giải luồng và mã nguồn](diagrams/excalidraw/README.md)

[v0.0.5.2 local · R29–R36](../tasks/roadmap.md#reliability) · [Cách phục hồi nến](ingestion_design.md#gap-repair) · [Diễn tập phát hành](operations.md#r36)

[v0.0.4 local · Kiểm định BTC/USDT 1H 2024–2026](reports/v004-btc-readiness.md) · [Roadmap R1–R10](../tasks/roadmap.md#btc-readiness)

**v0.0.1** · [Dashboard](https://quantvision.duckdns.org/) · [Sơ đồ AWS](diagrams/aws-v0.0.1.svg) · [Hạ tầng đang chạy](deployment.md#aws-live) · [Khôi phục](../infra/aws/README.md) · [Các phiên bản tiếp theo](../tasks/roadmap.md#versions)

**Bắt đầu với [kiến trúc đang chạy](architecture.md)**. Theo một nến BTC từ API đến dashboard, sau đó xem [hai luồng cập nhật](architecture.md#hai-luồng-cập-nhật) để hiểu vì sao ngày giá, giờ giao dịch và ngày nhận dữ liệu DeFi có thể khác nhau.

| Bạn muốn biết | Đọc theo thứ tự |
|---|---|
| Hệ thống hoạt động thế nào? | [Nguồn và dịch vụ](architecture.md) → [DAG và mốc UTC](airflow_orchestration_design.md#cách-đọc-lịch-và-mốc-dữ-liệu) → [14 view nghiệp vụ](dbt_medallion_design.md#từ-gold-đến-14-view-nghiệp-vụ) |
| Số trên web lấy từ đâu? | [QuantVision](../web/README.md#đọc-bản-đã-công-bố) → [truy vấn](../dashboard/data.py) → [bản công bố](docker-local.md#kiểm-tra-bản-đã-công-bố) |
| Dữ liệu đủ ngày nhưng có dùng được không? | [Độ mới từng mã](dbt_medallion_design.md#hai-lớp-kiểm-tra-độ-mới) → [snapshot và lịch sử DeFi](ingestion_design.md#lịch-sử-defillama-theo-ngày-utc) → [điều kiện tính điểm](dbt_medallion_design.md#độ-mới-của-screener-và-cảnh-báo) |

<a id="excalidraw"></a>
## Kiến trúc QuantVision · Excalidraw

### 01 · Hệ thống trên AWS Lightsail

[![Airflow điều phối dữ liệu từ bốn nguồn qua kho dữ liệu đến web, cùng các nhánh triển khai, giám sát và sao lưu S3](diagrams/excalidraw/01-system-preview.png)](diagrams/excalidraw/01-system.png)

[Xem ảnh gốc](diagrams/excalidraw/01-system.png) · [Tải bản Excalidraw](diagrams/excalidraw/01-system.excalidraw)

### 02 · Từ một nến đến Dashboard & Copilot (có nhánh P5-D Kafka)

[![Luồng nạp dữ liệu, sửa nến thiếu, kiểm định, công bố, nhánh Kafka P5-D, đọc dashboard và Copilot](diagrams/excalidraw/02-flows-preview.png)](diagrams/excalidraw/02-flows.png)

[Xem ảnh gốc](diagrams/excalidraw/02-flows.png) · [Tải bản Excalidraw](diagrams/excalidraw/02-flows.excalidraw) · [Tra cứu mã luồng](diagrams/excalidraw/README.md)

### 03 · AI Harness v0.3 & ML Platform v0.2

[![Kiến trúc AI Harness v0.3 Multi-User BYOK và ML Platform v0.2](diagrams/excalidraw/03-ai-ml-preview.png)](diagrams/excalidraw/03-ai-ml.png)

[Xem ảnh gốc](diagrams/excalidraw/03-ai-ml.png) · [Tải bản Excalidraw](diagrams/excalidraw/03-ai-ml.excalidraw)

### 04 · CI/CD Chọn Lọc, Điều Phối Airflow, Tự Phục Hồi v0.0.5 & S3 DR

[![CI/CD chọn lọc, Điều phối Airflow, Tự phục hồi v0.0.5 và S3 DR](diagrams/excalidraw/04-cicd-resilience-preview.png)](diagrams/excalidraw/04-cicd-resilience.png)

[Xem ảnh gốc](diagrams/excalidraw/04-cicd-resilience.png) · [Tải bản Excalidraw](diagrams/excalidraw/04-cicd-resilience.excalidraw)

### 05 · Kiến trúc chuyên sâu AI Harness v0.3

[![Kiến trúc chuyên sâu AI Harness v0.3 Multi-User BYOK](diagrams/excalidraw/05-ai-harness-preview.png)](diagrams/excalidraw/05-ai-harness.png)

[Xem ảnh gốc](diagrams/excalidraw/05-ai-harness.png) · [Tải bản Excalidraw](diagrams/excalidraw/05-ai-harness.excalidraw)

## Hai cách đọc cùng một hệ thống

**Góc nhìn hệ thống** — Trả lời ai chạy việc gì, dữ liệu nằm ở đâu và sự cố nào ảnh hưởng người dùng.

**Góc nhìn kỹ thuật** — Mở code, lần theo điều kiện rẽ nhánh và kiểm kết quả bằng dữ liệu nhỏ.

| Tình huống | System · Thành phần phối hợp | Technical · Cách kiểm chứng |
|---|---|---|
| 08h đã có nến nhưng 09h chưa có | [Máy host, container và database](architecture.md#system-design--ai-gọi-ai-và-ai-giữ-dữ-liệu) | [Trình tự ghi và nhánh replay](ingestion_design.md#trình-tự-một-lượt-ghi) |
| Cùng nến bị gửi lại với hai giá | [Lúc nào dữ liệu đổi ở mỗi lớp?](architecture.md#khi-nào-người-dùng-thấy-dữ-liệu-mới) | [Thử A, A, B với Python](ingestion_design.md#thử-xung-đột-a-a-b-ngay-trong-bộ-nhớ) · [Lab dbt bốn lượt](dbt/README.md#8-bài-lab-độc-lập--viết-model-sửa-nến-rồi-gửi-lại-bản-cũ) |
| Tổng đúng số dòng nhưng chỉ số sai | [Độ phủ và cửa sổ phụ thuộc](dbt_medallion_design.md#ví-dụ-thiết-kế-một-fact-có-thể-kiểm-chứng) | [Cách đọc manifest, compiled SQL và kết quả test](dbt/README.md#nhìn-vào-artifact-để-xác-nhận) |
| Task báo thành công nhưng UI trống | [Đường đi từ máy host đến warehouse](docker-local.md#theo-dấu-một-container-từ-windows-đến-postgresql) | [Phạm vi thực của verify_runtime](airflow_orchestration_design.md#mổ-xẻ-task-verify_runtime) |
| Muốn đưa dữ liệu đến người dùng | [Công bố và khôi phục phiên bản](dbt_medallion_design.md#thiết-kế-công-bố-một-phiên-bản) | [Kiểm trước khi phát hành](deployment.md#từ-một-thay-đổi-code-đến-quyết-định-phát-hành) |

**Nếu chỉ có thời gian thực hành một bài**, chọn lab dbt bốn lượt. Bạn có thể quan sát một dòng đổi từ 60% lên 62% rồi giữ 62% khi đọc lại bản cũ, hoàn toàn trên dữ liệu mô phỏng.

## Đọc theo stack

| Tôi muốn hiểu | Tài liệu chính | Tự kiểm khi đọc xong |
|---|---|---|
| Sản phẩm giải quyết vấn đề gì? | [Yêu cầu và thuật ngữ](requirements.md) · [Case study tám chương](case-study/README.md) | Khi nào dữ liệu phí chưa đủ để xếp hạng? |
| Công nghệ nào chịu trách nhiệm phần nào? | [Kiến trúc và lựa chọn công nghệ](architecture.md) · [Sơ đồ](diagrams/README.md) | Vì sao dùng cả DuckDB và PostgreSQL? |
| Python, HTTP, Raw, Parquet, state | [Ingestion từ CLI đến watermark](ingestion_design.md) | Vì sao chạy hai lần có thể thêm file Raw nhưng không thêm nến? |
| dbt Core, DuckDB, SQL, Jinja, YAML | [Thực hành từ Bronze đến Silver](dbt/README.md) | Khi nào Jinja chạy, khi nào SQL chạy? Vì sao sửa macro chưa chắc cập nhật hàng cũ? |
| Mô hình dữ liệu, dim, fact, SCD2 | [Thiết kế Medallion và kiểm chất lượng](dbt_medallion_design.md) | Join ngành theo thời gian thế nào để một nến không bị đếm hai lần? |
| Docker, Compose, Postgres, QuantVision | [Môi trường và runbook](docker-local.md) | Mount nào chứa dữ liệu thật? Reader được đọc gì? |
| Airflow và Cosmos | [Task, DAG, retry và lịch bù](airflow_orchestration_design.md) | Vì sao chạy lại DAG ngày cũ chưa chắc lấy lại được snapshot? |
| Kafka cho batch | [Thiết kế và nghiệm thu](../tasks/batch-kafka-plan.md) | [D sau Serving](kafka_streaming_design.md) khác lab Raw thế nào? [Đo P2](batch-runtime-p2-20261229.md). |
| Vận hành 24/7 | [AWS và phương án chuyển cloud](deployment.md#aws-live) · [CI](deployment.md#github-và-ci) | Khi nào chuyển máy chủ và khi nào phải quay lại? |
| Phát triển tiếp | [Roadmap P0–P11](../tasks/roadmap.md) · [Batch + Kafka](../tasks/batch-kafka-plan.md) · [Bài học từ 5 repo](model_lessons.md) · [Quản trị dữ liệu](../tasks/roadmap.md#governance) · [Quant Research](quant_research.md) · [ML Platform](ai_ml_harness.md#ml-track) · [Vận hành mô hình](ai_ml_harness.md#ml-ops) · [AI Harness](ai_ml_harness.md#ai-track) | Cần kiểm chứng gì trước khi làm Quant, ML rồi mới đến Copilot? |

## Đọc theo việc đang làm

- **Truy vết dữ liệu** — [Xem Raw BTC](ingestion_design.md#xem-raw-btc) → [view Bronze](dbt/README.md#2-bronze-đọc-parquet-như-thế-nào) → [Silver chạy lại](dbt/README.md#4-viết-silver-và-chạy-lần-hai).
- **Tự viết model** — [Chọn grain](dbt_medallion_design.md) → [macro và SQL](dbt/README.md#3-từ-jinja-đến-sql) → [YAML và test](dbt/README.md#6-viết-yaml-và-kiểm-lỗi) → [build trên file riêng](dbt/README.md#7-thực-hành-trên-file-tạm).
- **Đọc SQL đang chạy** — [Gold](../dbt/models/gold/) · [Ops](../dbt/models/ops/) · [test dbt](../dbt/tests/). [Phụ lục 19/12](dbt/gold-plan.md) lưu thiết kế ban đầu để so sánh.

## Phạm vi đã kiểm chứng

[P3 · Profile Compact, giám sát và số đo](compact.md) · [P4 · Phục hồi và benchmark](rehearsal-p4-20261229.md) · [P5 · Hai DAG với Kafka trong 4 GiB / 2 CPU](rehearsal-p5-20261229.md) · [Cloud Simulation · 4 giao diện](cloud-simulation.md) · [P6 trước khi lên AWS](p6-local.md)

Local đã có batch, dbt, Ops, các DAG Airflow, PostgreSQL và hai giao diện. [Hướng dẫn toàn hệ thống](full-system-walkthrough.md) đi từ nến BTC tới Serving. Luồng 5 phút đã nghỉ. Batch thật đi thẳng từ Raw qua kiểm tra tới Bronze. [Kết quả đo trên Docker](batch-runtime-20261228.md) tách hai DAG khỏi phép thử [Kafka P5](../tasks/batch-kafka-plan.md) trên kho cô lập. AWS đã vận hành batch trực tiếp. Harness còn ở bước kế hoạch.


## Bằng chứng đã lưu

- [Rà soát 2 cảnh báo `main_audit`, 27/12](reports/data-quality-warnings-review-2026-12-27.md) gồm đối soát Raw SHA-256 cho `METIS` (`24/12`, `26/12`), kiểm kê khoảng trống DefiLlama (`18` ngày) và quyết định giữ nguyên ngưỡng cảnh báo minh bạch.
- [Nghiệm thu ingestion 50 mã, 05/12](reports/phase-1a-acceptance-2026-12-05.md) gồm độ phủ từng mã, watermark, replay và fault recovery.
- [Mẫu 10 mã, 04/12](reports/api-review-10-2026-12-04.md), [khảo sát 50 mã, 02/12](reports/api-quality-2026-12-02.md) và [điều tra TAO, giá, mapping/NULL](reports/data-quality-followup-2026-12-02.md) ghi nhận các lượt khảo sát trước nghiệm thu.
- [HISTORY](../HISTORY.md) ghi ngày và phạm vi từng phép đo (bao gồm lượt catch-up ngày `2026-12-12`: `53,177` dòng Bronze, `683/683` Raw `SHA-256`).

[Xem thư viện sơ đồ Excalidraw, SVG, PNG và Mermaid](diagrams/README.md).
