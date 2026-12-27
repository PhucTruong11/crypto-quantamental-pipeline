# GitHub CI, triển khai local và lộ trình cloud

[Mục lục](README.md) · [Docker](docker-local.md) · [Airflow](airflow_orchestration_design.md) · [Sơ đồ CI và phục hồi](diagrams/07-ci-cd-recovery.svg)

## GitHub và CI

**Theo một thay đổi.** Giả sử sửa phép chia trong macro. Chạy test với mẫu số bằng 0 và NULL, kiểm SQL compile, so bản dựng đầu với incremental trong DuckDB riêng. Mở PR từ nhánh `dev-<chủ-đề>`. Đọc từng job của [workflow](../.github/workflows/), kiểm đúng những model bị thay đổi đã chạy. CI hiện kiểm fixture. Việc merge không tự bù dữ liệu, tái tạo Silver cũ hay phát hành cloud.

Repo của project là [PhucTruong11/crypto-quantamental-pipeline](https://github.com/PhucTruong11/crypto-quantamental-pipeline). Bộ CI dùng Python 3.13, các dependencies trong `requirements.txt` và công cụ kiểm thử trong `requirements-ci.txt`.

### Luồng làm việc

Dùng nhánh `dev-<chủ-đề>` và mở PR vào nhánh tích hợp phù hợp. Ví dụ [PR #38](https://github.com/PhucTruong11/crypto-quantamental-pipeline/pull/38) vào thẳng `main`. Kiểm tra đúng SHA của PR, sau đó kiểm tra lại SHA merge trên nhánh đích. Ghi kết quả kiểm thử và phạm vi dữ liệu chịu ảnh hưởng.

Workflow `CI` chạy khi có PR vào `main` hoặc `develop`, khi push vào hai nhánh này hoặc `ci/**`, và hỗ trợ chạy thủ công sau khi workflow có trên nhánh mặc định. Lượt mới trên cùng ref thay thế lượt đang chạy. Jobs dùng runner GitHub-hosted với quyền `contents: read`.

| Check | Phạm vi kiểm chứng |
|---|---|
| `Python & dbt` | Ruff, compile Python, identity guard, test offline probe/export API và build lại bốn view Bronze cùng `platform_probe` trên DuckDB tạm. Kiểm Decimal, nến đóng, null/partial, checksum/replay và đọc Parquet fixture. |
| `Docker runtime` | Build image, tạo PostgreSQL 16 dùng một lần, kiểm runtime với lake tạm, migration Serving, quyền reader và [kiểm thử WAP](../tests/integration/test_serving_wap_postgres.py). |
| `Secrets` | Gitleaks v8.30.1 quét toàn bộ lịch sử Git mà checkout tải về, che giá trị phát hiện trong log. |

Target `smoke` kiểm `platform_probe`. [Test Bronze](../tests/integration/test_dbt_bronze.py) dùng target `dev`, lake Parquet fixture và file DuckDB riêng. [Test ingestion](../tests/integration/test_phase1a_pipeline.py) kiểm watermark, backfill, replay, fault recovery và đổi danh mục bằng nguồn offline. PostgreSQL trong job Docker kiểm runtime và quyền reader. Bằng chứng StateStore trên PostgreSQL thật thuộc [lượt nghiệm thu local](reports/phase-1a-acceptance-2026-12-05.md).

[Workflow QuantVision](../.github/workflows/web.yml) chạy riêng khi thay đổi `web/**`, `dashboard/data.py`, `infra/runtime/db.py` hoặc chính workflow đó, và hỗ trợ chạy thủ công. PR chỉ thay DAG có thể chỉ hiện ba job trên. CI không kiểm trạng thái scheduler, đường dẫn lake hay dữ liệu thật trên máy vận hành.

### Chạy lại kiểm tra trên máy

Từ root repo, tạo môi trường riêng rồi chạy Ruff và pytest. Test dbt tự tạo file trong thư mục tạm của pytest.

```powershell
uv venv .local/ci-venv --python 3.13
uv pip install --python .local/ci-venv/Scripts/python.exe -r requirements-ci.txt
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Phần Docker/PostgreSQL chạy trên runner CI. File `tests/ci/postgres.sql` tạo database và role fixture, dành cho PostgreSQL dùng một lần của job. Mỗi container runtime dùng lake và DuckDB trong tmpfs. Kết quả smoke test local ngày 29/11/2026 được ghi riêng trong runbook Docker.

### Thiết lập trang repository

Description đề xuất bằng tiếng Anh để người xem GitHub hiểu phạm vi và trạng thái của project.

> Crypto & DeFi lakehouse for Binance, OKX and DefiLlama. Airflow and Cosmos orchestrate Python ingestion and dbt on DuckDB. PostgreSQL serves audited releases to QuantVision and Streamlit.

Topics đề xuất là `data-engineering`, `crypto`, `defi`, `quantamental`, `lakehouse`, `python`, `dbt`, `duckdb`, `postgresql`, `apache-airflow` và `docker`. Thêm Website khi có dashboard public đã kiểm chứng.

Sau khi workflow chạy thành công trên GitHub, có thể tạo ruleset cho `main` và `develop` yêu cầu PR cùng ba checks ở bảng trên. Với repo một người, đặt số approval bắt buộc bằng 0 để chủ repo vẫn merge được sau khi CI đạt. Chặn force push và xóa hai nhánh dài hạn. Đây là cấu hình đề xuất để áp dụng trong Settings sau khi các check đã được GitHub ghi nhận.

Khi chuyển cloud, bổ sung workflow phát hành image đã kiểm chứng và deploy qua environment staging/production. Phạm vi hiện tại là CI và quy trình review cho phase local.

## 1. Ranh giới triển khai

| Thành phần | Project Crypto sở hữu | Hạ tầng dùng chung |
|---|---|---|
| Runtime | `crypto-quant-runtime:local-v1`, build từ [Dockerfile](../Dockerfile) | Airflow chỉ điều phối, không cài dependencies nghiệp vụ vào control plane |
| Điều phối | `infra/dags`, prefix `crypto_quant_`, overlay project | Airflow tại `D:/Dev/Project/airflow-platform` |
| State/Serving | Database `crypto_quant_dev`; schema `state`, `serving`; owner/reader riêng | Server `warehouse-laplaptech:5432` trên `laplaptech-lab` |
| Airflow metadata | Không ghi dữ liệu Crypto vào đây | Instance metadata riêng, database `airflow_meta` |
| Lake/DuckDB | [Mount theo môi trường](docker-local.md#xác-định-đúng-bộ-dữ-liệu) và file DuckDB của Crypto | Không dùng file DuckDB của project khác |
| Service tùy chọn | Streamlit và Redpanda theo profile | Tài nguyên đăng ký trong resource registry chung |

Không tạo thêm stack Airflow/PostgreSQL độc lập từ ví dụ Compose. [compose.yaml](../compose.yaml) khai báo runtime/UI/broker của Crypto; [platform.ps1](../platform.ps1) ghép đủ Compose và overlay của shared platform. Biến thực tế theo [.env.example](../.env.example); credentials thật ở `.env`, `.local/owner.env`, `.local/reader.env` ngoài Git.

## 2. Local hiện có

| Target | Cấu hình |
|---|---|
| Runtime check | 1 GiB RAM, 1 CPU, 256 PID; lấy policy hiện hành từ platform |
| DuckDB/dbt | Profile `crypto_quant`, target `dev` hoặc `smoke`, 1 thread |
| Warehouse | `crypto_quant_dev`; owner ghi `state`/`serving`, reader chỉ đọc Serving |
| Lake trong runtime | `/data/lake` từ `.local/phase1a/2026-12-05/lake` với DAG mặc định hoặc `.local/lake` với Compose công cụ |
| UI tùy chọn | [QuantVision](../web/README.md) 3001 và [Streamlit](../dashboard/README.md) 8502 dùng Serving. Preview trên 3000 và 8503 |
| Broker tùy chọn | Redpanda trên network dùng chung, volume riêng project |
| Scheduler | Dùng chung toàn platform. Phân biệt trạng thái container, trạng thái pause từng DAG và lịch khai báo |

Lệnh start/stop, kiểm identity, resource caps và kiểm chứng hạ tầng có tại [docker-local.md](docker-local.md). Trước khi thay shared services, đọc platform contract và kiểm drain toàn platform; không tự bật scheduler để thử riêng Crypto. Dọn Airflow metadata là việc quản trị platform, không phải task maintenance của project.

Các bằng chứng hạ tầng và dữ liệu có ngày riêng trong [HISTORY.md](../HISTORY.md). Kết quả smoke/dbt fixture không thay kiểm chứng ingestion nghiệp vụ.

## 3. Điều kiện hoàn tất local

1. [CLI ingestion](ingestion_design.md) đã đạt Raw/Bronze/watermark trên lake local.
2. [Nghiệm thu 50 mã](reports/phase-1a-acceptance-2026-12-05.md) ghi lại đối soát, replay và phục hồi sau lỗi.
3. [Bốn view Bronze](dbt/README.md#2-bronze-đọc-parquet-như-thế-nào) đã giữ nguyên dữ liệu từ Parquet, gồm Decimal và lý do NULL của DefiLlama.
4. Silver, Gold, Ops và [WAP](dbt_medallion_design.md#thiết-kế-công-bố-một-phiên-bản) đã có mã thực thi. Xác nhận phiên bản bằng [truy vấn reader](docker-local.md#kiểm-tra-bản-đã-công-bố) rồi so ngày chốt trên giao diện với dữ liệu nguồn.
5. Sau khi đổi DAG, kiểm import và task graph trên platform. Khi thay đổi code đóng gói, dựng lại image trước khi chạy. Một lượt kiểm thử riêng lẻ không xác nhận lịch định kỳ. Không thay trạng thái dự án khác.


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

## Từ một thay đổi code đến quyết định phát hành

Giả sử sửa `safe_ratio` để xử lý một trường hợp mới. Một commit thay macro có thể ảnh hưởng nhiều model dù file SQL của chúng không đổi. Khi bàn giao, cần xác định cả **phiên bản code** và **phiên bản dữ liệu** sẽ bị ảnh hưởng.

| Câu hỏi | Bằng chứng nên thu | Khi nào dừng? |
|---|---|---|
| Logic có đúng trên một hàng? | Fixture có mẫu số dương, bằng 0, NULL, tử số bằng 0 | Kết quả sai kỳ vọng hoặc mất khác biệt giữa 0 và NULL |
| Model nhận đúng công thức? | SQL compiled, danh sách node phụ thuộc macro, kiểu cột và test YAML | Chỉ smoke đạt hoặc thiếu model bị ảnh hưởng trong tập chọn |
| Hàng đã lưu có đổi theo công thức mới? | Dựng từ đầu ở database A, chạy incremental ở bản sao B có dữ liệu cũ rồi so theo khóa | A khác B vì receipt cũ bị bỏ qua. Cần kế hoạch tính lại lịch sử |
| Môi trường chạy đúng code? | Commit, phiên bản dependency, định danh image đã build và target | Venv đã sửa nhưng container vẫn dùng image cũ |
| Người dùng có đọc cùng phiên bản? | Phiên bản đang công bố, số hàng, độ mới và truy vấn thử bằng reader | Màn hình ghép bảng từ hai lượt khác nhau |

### Đọc đúng kết quả CI

[ci.yml](../.github/workflows/ci.yml) tách ba nhóm kiểm tra. Nếu push riêng lên `dev-silver` mà chưa có PR, tên nhánh đó không nằm trong bộ lọc push hiện tại. Khi mở PR vào `develop` hoặc `main`, kiểm trạng thái của đúng commit mới nhất. Job Docker dùng PostgreSQL tạm, không xác nhận tài khoản hay dữ liệu warehouse ở máy phát triển.

Khi test thất bại, giữ nguyên commit đầu vào và xác định lớp sai trước khi chạy lại. Fixture HTTP lỗi thường cần xem payload đã giả lập và validator. Test dbt lỗi cần xem node, SQL biên dịch và dòng vi phạm. Runtime lỗi cần tách lỗi build image khỏi lỗi khởi tạo DB, phân quyền và round trip Parquet.

### Khôi phục ba lớp độc lập

- **Runtime** — Đưa phiên bản image đã kiểm về phục vụ. Việc này không hoàn tác các dòng mà phiên bản trước vừa ghi.
- **Dữ liệu** — Nếu lỗi chỉ ở công thức, dùng lại Raw hoặc Bronze đúng phiên bản và dựng lại phần phụ thuộc trong vùng riêng. Nếu mất một phần lake, so file, hash, phạm vi và state trước khi tiếp tục lấy mới.
- **Công bố** — Trong kiến trúc đích, chuyển người đọc về bản tốt gần nhất, rồi đối soát bản sửa. Thử khôi phục trên môi trường cô lập và đo thời gian cho tới khi reader đọc lại được kết quả nhất quán.

Cần đo riêng **RPO** (mức mất dữ liệu tối đa chấp nhận được, quy theo thời gian) và **RTO** (thời gian mục tiêu để phục hồi dịch vụ). Ví dụ giả lập, sự cố lúc 11h, bản khôi phục có dữ liệu đến 10h30, reader hoạt động lại lúc 11h20. Cửa sổ có nguy cơ mất là 30 phút, thời gian khôi phục quan sát được là 20 phút. Đây là phép tính minh họa, chưa phải cam kết vận hành của dự án.

## Ví dụ chuyển một partition lên cloud

1. Chọn một ngày đóng có cả Binance, OKX và snapshot DeFi, lưu manifest đầu vào cùng version code. Chạy lại cùng dữ liệu ở hai môi trường.
2. Thay thao tác đổi tên file local bằng quy trình ghi object có phiên bản, kiểm xong mới chuyển manifest được phép đọc. Thử ngắt trước khi chuyển manifest. Reader phải tiếp tục thấy bản cũ.
3. Khi chuyển adapter, kiểm cách đọc Parquet, kiểu số thập phân, hàm UTC, JSON và sinh chuỗi giờ. So cả hai chiều theo khóa và giá trị, tách các trường metadata biến đổi. Không giả định chỉ sửa profiles là đủ.
4. Thử replay không có HTTP, restore state vào môi trường riêng rồi so mốc với dữ liệu bền vững. Đo thời gian, chi phí quét và dữ liệu truyền đi trước khi tăng số mã. Giữ bản đã công bố để rollback nếu độ phủ hoặc độ mới không đạt.
