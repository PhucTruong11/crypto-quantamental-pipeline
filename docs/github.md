# GitHub và CI

Repo của project là [PhucTruong11/crypto-quantamental-pipeline](https://github.com/PhucTruong11/crypto-quantamental-pipeline). Bộ CI dùng Python 3.13, các dependencies trong `requirements.txt` và công cụ kiểm thử trong `requirements-ci.txt`.

## Luồng làm việc

Tạo nhánh công việc từ `develop`, mở pull request vào `develop`, rồi promote sang `main` bằng pull request sau khi đạt kiểm chứng của phase. Dùng mẫu PR để ghi mục đích, kết quả kiểm tra và ảnh hưởng dữ liệu. Hai mẫu issue hỗ trợ ghi lỗi dữ liệu và theo dõi đầu việc theo phase.

Workflow `CI` chạy khi có PR vào `main` hoặc `develop`, khi push vào hai nhánh này hoặc `ci/**`, và hỗ trợ chạy thủ công sau khi workflow có trên nhánh mặc định. Lượt mới trên cùng ref thay thế lượt đang chạy. Jobs dùng runner GitHub-hosted với quyền `contents: read`.

| Check | Phạm vi kiểm chứng |
|---|---|
| `Python & dbt` | Ruff, compile Python, identity guard, test offline probe/export API và build lại bốn view Bronze cùng `platform_probe` trên DuckDB tạm. Kiểm Decimal, nến đóng, null/partial, checksum/replay và đọc Parquet fixture. |
| `Docker runtime` | Build Dockerfile của project. Tạo PostgreSQL 16 riêng trong job với owner/reader fixture, chạy entrypoint hiện có dưới giới hạn 1 GiB / 1 CPU, kiểm rollback, dbt và Parquet. Thử reader đọc Serving và bị từ chối ghi hoặc đọc schema State. |
| `Secrets` | Gitleaks v8.30.1 quét toàn bộ lịch sử Git mà checkout tải về, che giá trị phát hiện trong log. |

Target `smoke` kiểm `platform_probe`. [Test Bronze](../tests/integration/test_dbt_bronze.py) dùng target `dev`, lake Parquet fixture và file DuckDB riêng. [Test ingestion](../tests/integration/test_phase1a_pipeline.py) kiểm watermark, backfill, replay, fault recovery và đổi danh mục bằng nguồn offline. PostgreSQL trong job Docker kiểm runtime và quyền reader. Bằng chứng StateStore trên PostgreSQL thật thuộc [lượt nghiệm thu local](reports/phase-1a-acceptance-2026-12-05.md).

Actions được pin theo SHA. Dependabot kiểm phiên bản Actions hằng tháng. DAG nghiệp vụ cần một lượt import và kiểm chứng riêng trên shared platform khi triển khai.

## Chạy lại kiểm tra trên máy

Từ root repo, tạo môi trường riêng rồi chạy Ruff và pytest. Test dbt tự tạo file trong thư mục tạm của pytest.

```powershell
uv venv .local/ci-venv --python 3.13
uv pip install --python .local/ci-venv/Scripts/python.exe -r requirements-ci.txt
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Phần Docker/PostgreSQL chạy trên runner CI. File `tests/ci/postgres.sql` tạo database và role fixture, dành cho PostgreSQL dùng một lần của job. Mỗi container runtime dùng lake và DuckDB trong tmpfs. Kết quả smoke test local ngày 29/11/2026 được ghi riêng trong runbook Docker.

## Thiết lập trang repository

Description đề xuất bằng tiếng Anh để người xem GitHub hiểu phạm vi và trạng thái của project.

> Crypto & DeFi quantamental lakehouse. Binance, OKX and DefiLlama ingestion with exact Raw/Bronze data, incremental watermarks and replay validation. Built with Python, dbt, DuckDB, PostgreSQL and Airflow; local ingestion validated, analytics in development.

Topics đề xuất là `data-engineering`, `crypto`, `defi`, `quantamental`, `lakehouse`, `python`, `dbt`, `duckdb`, `postgresql`, `apache-airflow` và `docker`. Thêm Website khi có dashboard public đã kiểm chứng.

Sau khi workflow chạy thành công trên GitHub, có thể tạo ruleset cho `main` và `develop` yêu cầu PR cùng ba checks ở bảng trên. Với repo một người, đặt số approval bắt buộc bằng 0 để chủ repo vẫn merge được sau khi CI đạt. Chặn force push và xóa hai nhánh dài hạn. Đây là cấu hình đề xuất để áp dụng trong Settings sau khi các check đã được GitHub ghi nhận.

Khi chuyển cloud, bổ sung workflow phát hành image đã kiểm chứng và deploy qua environment staging/production. Phạm vi hiện tại là CI và quy trình review cho phase local.
