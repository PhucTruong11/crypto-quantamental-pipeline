# GitHub và CI

Repo của project là [PhucTruong11/crypto-quantamental-pipeline](https://github.com/PhucTruong11/crypto-quantamental-pipeline). Bộ CI dùng Python 3.13, các dependencies trong `requirements.txt` và công cụ kiểm thử trong `requirements-ci.txt`.

## Luồng làm việc

Tạo nhánh công việc từ `develop`, mở pull request vào `develop`, rồi promote sang `main` bằng pull request sau khi đạt kiểm chứng của phase. Dùng mẫu PR để ghi mục đích, kết quả kiểm tra và ảnh hưởng dữ liệu. Hai mẫu issue hỗ trợ ghi lỗi dữ liệu và theo dõi đầu việc theo phase.

Workflow `CI` chạy khi có PR vào `main` hoặc `develop`, khi push vào hai nhánh này hoặc `ci/**`, và hỗ trợ chạy thủ công sau khi workflow có trên nhánh mặc định. Lượt mới trên cùng ref thay thế lượt đang chạy. Jobs dùng runner GitHub-hosted với quyền `contents: read`.

| Check | Phạm vi kiểm chứng |
|---|---|
| `Python & dbt` | Ruff, compile Python, identity guard, test offline probe/export API và build lại `platform_probe` hai lần trên DuckDB tạm. Kiểm Decimal, nến đóng, null/partial, checksum/replay và đọc Parquet fixture. |
| `Docker runtime` | Build Dockerfile của project. Tạo PostgreSQL 16 riêng trong job với owner/reader fixture, chạy entrypoint hiện có dưới giới hạn 1 GiB / 1 CPU, kiểm rollback, dbt và Parquet. Thử reader đọc Serving và bị từ chối ghi hoặc đọc schema State. |
| `Secrets` | Gitleaks v8.30.1 quét toàn bộ lịch sử Git mà checkout tải về, che giá trị phát hiện trong log. |

Mỗi job tự tạo môi trường thử. Các mật khẩu `ci-*-only` trong fixture chỉ dùng cho PostgreSQL tạm của GitHub-hosted runner. Workflow xử lý fixture offline bằng target `smoke`, lake tạm và database DuckDB tạm. Actions checkout/setup-python được pin commit SHA; Dependabot kiểm cập nhật Actions mỗi tháng.

## Phạm vi hiện tại và phần cần bổ sung

Code hiện có gồm runtime hạ tầng, model `platform_probe`, DAG kiểm chứng `crypto_quant_platform_check` và ba script khảo sát/điều tra/xuất mẫu API trong `scripts/`. CI kiểm các đường chạy fixture cùng quyền đọc của reader. Kiểm tra build lại model fixture chỉ chứng minh tính lặp lại của model mẫu.

Các test probe đã kiểm nến đóng, khoảng thiếu, mapping/null và replay archive offline. Test nghiệp vụ ghi Bronze, watermark, merge lookback và crash recovery vẫn cần triển khai theo [plan Phase 1A](phase-1a-plan-2026-11-30.md). Test API được gom trong `tests/unit/test_api_probe.py` và `test_export_api_review.py`; fixture hữu hạn không gọi nguồn live từ CI.

`BudgetDockerOperator` và resource policy thuộc repo `airflow-platform`. Check Python hiện biên dịch cú pháp file DAG. Kiểm tra DagBag thật cần image platform và policy đúng phiên bản. Khi triển khai DAG nghiệp vụ, tích hợp bước import riêng theo hợp đồng platform và đối chiếu với [runbook local](docker-local.md).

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

> Crypto & DeFi quantamental lakehouse in development. Binance, OKX and DefiLlama data with Python, dbt, DuckDB, PostgreSQL and Airflow. Local infrastructure validated; ingestion implementation planned.

Topics đề xuất là `data-engineering`, `crypto`, `defi`, `quantamental`, `lakehouse`, `python`, `dbt`, `duckdb`, `postgresql`, `apache-airflow` và `docker`. Thêm Website khi có dashboard public đã kiểm chứng.

Sau khi workflow chạy thành công trên GitHub, có thể tạo ruleset cho `main` và `develop` yêu cầu PR cùng ba checks ở bảng trên. Với repo một người, đặt số approval bắt buộc bằng 0 để chủ repo vẫn merge được sau khi CI đạt. Chặn force push và xóa hai nhánh dài hạn. Đây là cấu hình đề xuất để áp dụng trong Settings sau khi các check đã được GitHub ghi nhận.

Khi chuyển cloud, bổ sung workflow phát hành image đã kiểm chứng và deploy qua environment staging/production. Phạm vi hiện tại là CI và quy trình review cho phase local.
