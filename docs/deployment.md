# Triển khai Crypto & DeFi: local → staging → production

> Cập nhật cấu trúc tài liệu: 2026-12-04. Local sử dụng `airflow-platform` có sẵn; staging/cloud là kế hoạch chưa triển khai.
> Xem [kiến trúc](architecture.md), [yêu cầu](requirements.md), [runbook local](docker-local.md) và [AGENTS.md](../AGENTS.md).

## 1. Ranh giới triển khai

| Thành phần | Project Crypto sở hữu | Hạ tầng dùng chung |
|---|---|---|
| Runtime | `crypto-quant-runtime:local-v1`, build từ [Dockerfile](../Dockerfile) | Airflow chỉ điều phối, không cài dependencies nghiệp vụ vào control plane |
| Điều phối | `infra/dags`, prefix `crypto_quant_`, overlay project | Airflow tại `D:/Dev/Project/airflow-platform` |
| State/Serving | Database `crypto_quant_dev`; schema `state`, `serving`; owner/reader riêng | Server `warehouse-laplaptech:5432` trên `laplaptech-lab` |
| Airflow metadata | Không ghi dữ liệu Crypto vào đây | Instance metadata riêng, database `airflow_meta` |
| Lake/DuckDB | `.local/lake`, `.local/duckdb` | Không dùng file DuckDB của project khác |
| Service tùy chọn | Streamlit và Redpanda theo profile | Tài nguyên đăng ký trong resource registry chung |

Không tạo thêm stack Airflow/PostgreSQL độc lập từ ví dụ Compose. [compose.yaml](../compose.yaml) khai báo runtime/UI/broker của Crypto; [platform.ps1](../platform.ps1) ghép đủ Compose và overlay của shared platform. Biến thực tế theo [.env.example](../.env.example); credentials thật ở `.env`, `.local/owner.env`, `.local/reader.env` ngoài Git.

## 2. Local hiện có

| Target | Cấu hình |
|---|---|
| Runtime check | 1 GiB RAM, 1 CPU, 256 PID; lấy policy hiện hành từ platform |
| DuckDB/dbt | Profile `crypto_quant`, target `dev` hoặc `smoke`, 1 thread |
| Warehouse | `crypto_quant_dev`; owner ghi `state`/`serving`, reader chỉ đọc Serving |
| Lake trong runtime | `/data/lake` từ `.local/lake`; DuckDB ở `/data/duckdb` |
| UI tùy chọn | Streamlit host port `8502`, chỉ đọc Serving/Gold export |
| Broker tùy chọn | Redpanda trên network dùng chung, volume riêng project |
| Scheduler | Giữ tắt trong cửa sổ chạy CLI Phase 1A; DAG Crypto giữ paused |

Lệnh start/stop, kiểm identity, resource caps và kiểm chứng hạ tầng có tại [docker-local.md](docker-local.md). Trước khi thay shared services, đọc platform contract và kiểm drain toàn platform; không tự bật scheduler để thử riêng Crypto. Dọn Airflow metadata là việc quản trị platform, không phải task maintenance của project.

Các bằng chứng hạ tầng và dữ liệu có ngày riêng trong [HISTORY.md](../HISTORY.md). Kết quả smoke/dbt fixture không thay kiểm chứng ingestion nghiệp vụ.

## 3. Điều kiện hoàn tất local

1. Triển khai [Phase 1A](phase-1a-implementation-plan.md): Raw bền vững, Bronze đúng partition UTC và state commit sau ghi thành công.
2. Đối soát key/count/checksum, lookback, replay offline và lỗi giữa bước ghi file/commit state; dùng [checklist nghiệm thu](phase-1a-plan-2026-11-30.md).
3. Chốt Decimal theo dữ liệu thật và policy thiếu metric/chênh giá trong [review 10 mã](api-review-10-2026-12-04.md).
4. Triển khai Silver/Gold, WAP và Serving; dashboard đọc bản công bố bằng reader, không mở file `.duckdb` đang ghi.
5. Chỉ đưa DAG nghiệp vụ vào shared platform sau khi import, resource policy và một run có kiểm soát đạt; giữ nguyên lịch các project khác.

## 4. Cloud staging — Phase 3 dự kiến

| Lớp | Hướng triển khai trong phạm vi project | Kiểm chứng trước promote |
|---|---|---|
| Compute | Runtime image của project trên VPS/VM; kiểm API truy cập được tại region chọn | Cùng image/dependency versions và giới hạn tài nguyên đo được |
| Lake | Chọn một adapter R2/S3-compatible hoặc GCS cho `LAKE_URI` | Raw checksum, quy tắc publish object và replay khớp local |
| Transform | `dbt-bigquery` là target dự kiến; hiện profile repo mới có DuckDB | Kiểm dialect, precision và dữ liệu đối soát giữa hai engine |
| State/Serving | PostgreSQL riêng cho môi trường, owner/reader riêng | Kiểm identity, quyền và khả năng restore state |
| Dashboard | Streamlit đọc Serving/Gold đã publish | Freshness/completeness hiển thị đúng, reader không ghi được |
| Secrets/CI | Credentials theo môi trường, CI offline và phát hành image đã kiểm chứng | Không đưa dữ liệu thật hoặc secret vào Git/image |

Adapter cloud, target dbt production và workflow deploy chưa tồn tại trong repo. Lựa chọn dịch vụ, region, ngân sách và quyền triển khai cần được chốt ở phase cloud; tài liệu này không provision tài nguyên hoặc cam kết free tier.

## 5. Gate production

- Kết quả staging đối chiếu local đạt theo cùng grain/key, cửa sổ UTC và policy chất lượng.
- Watermark không đi trước dữ liệu đã ghi bền vững; chạy lại sau lỗi không nhân đôi khóa hoặc ghi đè bản mới bằng dữ liệu cũ.
- Bản Serving chỉ publish sau các phép audit liên quan; rollback giữ được phiên bản sạch gần nhất.
- Có backup state và thử restore trên môi trường cô lập; giữ Raw và thông tin phiên bản để replay.
- Có log theo run/symbol/dataset, cảnh báo freshness/gap và theo dõi dung lượng, tài nguyên, chi phí thực tế.
- Quyền reader/writer đúng scope; chỉ bật lịch đã được chấp thuận sau run có kiểm soát.

Producer/detector realtime chỉ thêm khi [Phase 2](kafka_streaming_design.md) đạt kiểm chứng riêng; broker local đã có không đồng nghĩa luồng streaming đã triển khai.

## 6. CI và tài liệu vận hành

[github.md](github.md) là nguồn về workflow đang chạy: Python/dbt fixtures, Docker runtime với PostgreSQL tạm và Gitleaks. CI không chạy ingestion live, không mở lịch hoặc deploy cloud.

[ingestion_design.md](ingestion_design.md), [dbt_medallion_design.md](dbt_medallion_design.md) và [airflow_orchestration_design.md](airflow_orchestration_design.md) giữ thiết kế chi tiết. Tránh sao chép Dockerfile, Compose, profile dbt và `.env.example` vào nhiều tài liệu rồi dùng nhầm phiên bản.

## Lịch sử chỉnh tài liệu

- **2026-12-04:** Đổi tên từ tài liệu deployment mang tên domain cũ; bỏ template Compose độc lập, database/role giả định và ví dụ cấu hình không khớp repo. Tham chiếu trực tiếp runbook/config hiện hành; giữ roadmap staging/production của Crypto.
