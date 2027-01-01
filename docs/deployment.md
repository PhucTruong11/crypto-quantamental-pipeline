# GitHub CI, triển khai local và AWS Lightsail

**v0.0.5.2 local** · Nếu thay SQL state, cần [xác nhận migration và kiểm tra chỉ đọc](operations.md#r36) trước checkout. Giữ xác nhận Serving riêng theo cùng SHA.

[Mục lục](README.md) · [Docker](docker-local.md) · [Airflow](airflow_orchestration_design.md) · [Sơ đồ CI và phục hồi](diagrams/07-ci-cd-recovery.svg)

## GitHub và CI

Nhánh P8.7–P8.10 chuyển build sang CI, lấy ba digest GHCR từ cùng lượt chạy và kiểm stack trước khi xác nhận deploy. Đọc [điều kiện phát hành, migration và rollback](operations.md) và [phạm vi đã kiểm](reports/p87-p810.md) trước lần chạy đầu.

**Theo một thay đổi.** Giả sử sửa phép chia trong macro. Chạy test với mẫu số bằng 0 và NULL, kiểm SQL compile, so bản dựng đầu với incremental trong DuckDB riêng. Mở PR từ nhánh `dev-<chủ-đề>`. Đọc từng job của [workflow](../.github/workflows/), kiểm đúng những model bị thay đổi đã chạy. CI hiện kiểm fixture. Sau push vào main, CI thành công có thể kích hoạt [CD lên AWS](operations.md). Không tự bù dữ liệu hay tái tạo Silver cũ.

Repo của project là [PhucTruong11/crypto-quantamental-pipeline](https://github.com/PhucTruong11/crypto-quantamental-pipeline). Bộ CI dùng Python 3.13, các dependencies trong `requirements.txt` và công cụ kiểm thử trong `requirements-ci.txt`.

### Luồng làm việc

Dùng nhánh `dev-<chủ-đề>` và mở PR vào nhánh tích hợp phù hợp. Ví dụ [PR #38](https://github.com/PhucTruong11/crypto-quantamental-pipeline/pull/38) vào thẳng `main`. Kiểm tra đúng SHA của PR, sau đó kiểm tra lại SHA merge trên nhánh đích. Ghi kết quả kiểm thử và phạm vi dữ liệu chịu ảnh hưởng.

Workflow `CI` chạy khi có PR vào `main` hoặc `develop`, khi push vào hai nhánh này hoặc `ci/**`, và hỗ trợ chạy thủ công sau khi workflow có trên nhánh mặc định. Lượt mới trên cùng ref thay thế lượt đang chạy. Jobs dùng runner GitHub-hosted với quyền `contents: read`.

| Check | Phạm vi kiểm chứng |
|---|---|
| `Python & dbt` | Ruff, compile Python, identity guard, test offline probe/export API và build lại bốn view Bronze cùng `platform_probe` trên DuckDB tạm. Kiểm Decimal, nến đóng, null/partial, checksum/replay và đọc Parquet fixture. |
| `Docker runtime` | Build image, tạo PostgreSQL 16 dùng một lần, kiểm runtime với lake tạm, migration Serving, quyền reader và [kiểm thử WAP](../tests/integration/test_serving_wap_postgres.py). |
| `Operations contracts` | Kiểm Bash, retry deploy, Compose và Prometheus. |
| `Secrets` | Gitleaks v8.30.1 quét toàn bộ lịch sử Git mà checkout tải về, che giá trị phát hiện trong log. |

Target `smoke` kiểm `platform_probe`. [Test Bronze](../tests/integration/test_dbt_bronze.py) dùng target `dev`, lake Parquet fixture và file DuckDB riêng. [Test ingestion](../tests/integration/test_phase1a_pipeline.py) kiểm watermark, backfill, replay, fault recovery và đổi danh mục bằng nguồn offline. PostgreSQL trong job Docker kiểm runtime và quyền reader. Bằng chứng StateStore trên PostgreSQL thật thuộc [lượt nghiệm thu local](reports/phase-1a-acceptance-2026-12-05.md).

[Workflow QuantVision](../.github/workflows/web.yml) chạy riêng khi thay đổi `web/**`, `dashboard/data.py`, `infra/runtime/db.py` hoặc chính workflow đó, và hỗ trợ chạy thủ công. CI push gọi cả hai job web qua workflow dùng chung. PR chỉ thay DAG có thể chỉ hiện các job nền. CI không kiểm trạng thái scheduler, đường dẫn lake hay dữ liệu thật trên máy vận hành.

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

[QuantVision](https://quantvision.duckdns.org/) · [Phiên bản v0.0.1](https://github.com/PhucTruong11/crypto-quantamental-pipeline/releases/tag/v0.0.1) · [Roadmap](../tasks/roadmap.md#versions). Phần About giới thiệu nền dữ liệu và dashboard trên AWS. Các topic mô tả cả thành phần thử nghiệm trong repo.

Sau khi workflow chạy thành công trên GitHub, có thể tạo ruleset cho `main` và `develop` yêu cầu PR cùng các checks ở bảng trên. Với repo một người, đặt số approval bắt buộc bằng 0 để chủ repo vẫn merge được sau khi CI đạt. Chặn force push và xóa hai nhánh dài hạn. Đây là cấu hình đề xuất để áp dụng trong Settings sau khi các check đã được GitHub ghi nhận.

CI kiểm mã nguồn. Phát hành tag trên GitHub không tự triển khai image lên VM.

## 1. Ranh giới triển khai

Bảng sau mô tả local. [Bản AWS](#aws-live) có Airflow, metadata và warehouse riêng.

| Thành phần | Project Crypto sở hữu | Hạ tầng dùng chung |
|---|---|---|
| Runtime | `crypto-quant-runtime:local-v1`, build từ [Dockerfile](../Dockerfile) | Airflow chỉ điều phối, không cài dependencies nghiệp vụ vào control plane |
| Điều phối | `infra/dags`, prefix `crypto_quant_`, overlay project | Airflow tại `D:/Dev/Project/airflow-platform` |
| State/Serving | Database `crypto_quant_dev`; schema `state`, `serving`; owner/reader riêng | Server `warehouse-laplaptech:5432` trên `laplaptech-lab` |
| Airflow metadata | Không ghi dữ liệu Crypto vào đây | Instance metadata riêng, database `airflow_meta` |
| Lake/DuckDB | [Mount theo môi trường](docker-local.md#xác-định-đúng-bộ-dữ-liệu) và file DuckDB của Crypto | Không dùng file DuckDB của project khác |
| Service tùy chọn | Redpanda theo profile | Tài nguyên đăng ký trong resource registry chung |

Ở local, dùng [platform.ps1](../platform.ps1) để ghép [Compose](../compose.yaml) với platform dùng chung. Chỉ dùng gói [infra/aws](../infra/aws/README.md) cho môi trường độc lập.

## 2. Local hiện có

| Target | Cấu hình |
|---|---|
| Runtime check | 1 GiB RAM, 1 CPU, 256 PID; lấy policy hiện hành từ platform |
| DuckDB/dbt | Profile `crypto_quant`, target `dev` hoặc `smoke`, 1 thread |
| Warehouse | `crypto_quant_dev`; owner ghi `state`/`serving`, reader chỉ đọc Serving |
| Lake trong runtime | `/data/lake` từ `.local/phase1a/2026-12-05/lake` với DAG mặc định hoặc `.local/lake` với Compose công cụ |
| UI tùy chọn | [QuantVision](../web/README.md) 3001 dùng Serving và 3000 dùng preview |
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


<a id="4-cloud-staging--phase-3-dự-kiến"></a>
<a id="aws-live"></a>
## 4. QuantVision v0.0.1 trên AWS Lightsail

[Dashboard](https://quantvision.duckdns.org/) · [Compose](../infra/aws/compose.yaml) · [Runbook và phục hồi](../infra/aws/README.md) · [Nhật ký](../HISTORY.md)

[![Luồng AWS v0.0.1](diagrams/aws-v0.0.1.svg)](diagrams/aws-v0.0.1.svg)

Một máy Ubuntu 24.04 tại Mumbai (2 vCPU, 4 GB RAM, 80 GB SSD) chạy Docker Compose. Việc tách container vẫn để lại một điểm lỗi chung là máy và đĩa. Không có broker, Streamlit hay dịch vụ ML/LLM trong cụm này.

| Ranh giới | Hoạt động |
|---|---|
| Truy cập | DuckDNS trỏ tên miền về máy chủ. [Caddy](../infra/aws/Caddyfile) kết thúc TLS và chuyển yêu cầu đến FastAPI phục vụ React và API đọc. Airflow, Grafana và Prometheus bind loopback, quản trị qua SSH. |
| Điều phối | P7 khởi tạo 9 dịch vụ với scheduler tắt. Bản vận hành thêm scheduler qua profile `p8-scheduler`. Airflow lưu metadata trong PostgreSQL riêng và tạo task Docker theo [hạn mức](../infra/aws/resources.json). CLI và bootstrap chỉ chạy khi gọi. |
| Lưu trữ | Raw, Bronze Parquet và DuckDB nằm trên đĩa máy. PostgreSQL nghiệp vụ giữ watermark trong state và các view Serving. Không dùng DB hay mạng local của LapLapTech. |
| Công bố | dbt kiểm Silver, Gold và Ops. Publisher kiểm khóa, số dòng và chỉ tiêu trước khi chuyển view. Reader đọc 4 scope có cutoff độc lập. Không dùng thời gian web vừa tải để kết luận dữ liệu mới. |
| Vận hành | Collector ghi số đo host. Exporter đọc file và Serving. Prometheus thu metrics từ exporter và web, Grafana hiển thị. Các dịch vụ nền có chính sách `unless-stopped`. |
| Phục hồi | [backup_s3.sh](../infra/aws/backup_s3.sh) kiểm gói DR, nén và tải lên S3 với SSE-S3. Đây là kho sao lưu ngoài VM. Không suy ra lịch chạy hay khả năng phục hồi từ sự tồn tại của thư mục S3. |

**Bằng chứng vận hành AWS.** Mốc P7 ngày 30/12/2026 lúc 06:00 UTC ghi 186 FRESH, 14 NOT_CONFIGURED, không WARN/STALE và mở lịch 5 DAG (Platform Check tạm dừng). Ngày 01/01/2027 sau khi deploy PR #57 (`main @ 4652156`), kiểm tra thực tế ghi nhận `10/10` container không OOM/restart, `10/10` rule Prometheus `inactive`, Grafana đủ 10 panel, Deribit chạy ổn định 5 kỳ Hourly liên tiếp (`1.722` hợp đồng BTC/ETH, RAM host đỉnh `58,4%`), và benchmark HTTPS đạt `p50 487,8 ms` / `p95 946,4 ms` (HTTP 200 warm) cùng `p50 151,5 ms` / `p95 153,1 ms` (HTTP 304 ETag). Vẫn cần đủ 72 giờ và diễn tập khôi phục trực tiếp từ S3 để chốt [tiêu chí v0.0.2](../tasks/roadmap.md#versions).

### Giám sát theo môi trường

Local chỉ bật giám sát khi đo tải hoặc chẩn đoán. Trên VM, bộ thu thập chạy bằng systemd mỗi 15 giây. Prometheus đọc hai target theo [cấu hình AWS](../infra/aws/prometheus.yml).

| Thành phần | Local | AWS 4 GB |
|---|---|---|
| Prometheus | Bật khi cần | Luôn bật |
| Grafana | Bật khi cần | Luôn bật |
| Quant Exporter | Bật cùng Prometheus | Luôn bật |
| Resource Collector | Bật khi cần đo tài nguyên | Luôn bật |
| Chu kỳ thu thập của Prometheus | 30 giây | 30 giây |
| Thời gian lưu số liệu | 3 ngày | 7 ngày, có giới hạn dung lượng |
| Cảnh báo | Tùy chọn | Nên bật |
| RAM mục tiêu cho cả bộ giám sát | ≤350 MiB | ≤350 MiB |

Ở lần nghiệm thu P7, ba container giám sát dùng khoảng 274 MiB. Số này chưa gồm collector trên host. Không suy ra RAM toàn máy từ panel chỉ theo dõi một nhóm container. Cần thử cảnh báo khi mất nguồn và đo lại sau 72 giờ.

<a id="research-budget"></a>
### Phân bổ tài nguyên cho các bản nghiên cứu

Trước khi thêm tải nghiên cứu, hoàn thành [kiểm chứng vận hành và quản trị dữ liệu](../tasks/roadmap.md#versions). Tách quyền đọc Serving khỏi quyền replay và khôi phục. Chỉ dùng bản sao cô lập để diễn tập mất dữ liệu. Thử chuyển lại image cũ và kiểm tính tương thích của schema trước khi tự động hóa triển khai.

Mục tiêu cần đo trước khi mở tính năng theo [roadmap](../tasks/roadmap.md#versions). AWS v0.0.1 tiếp tục chạy batch và web. [Backtest](quant_research.md), dựng tập lịch sử, huấn luyện, MLflow và dự báo thử chạy ở máy nghiên cứu. Không cần broker, Feast hay máy chủ LLM trên Lightsail cho giai đoạn này.

| Hạng mục trên VM | Dự trù MiB |
|---|---:|
| Hệ điều hành và Docker | 500 |
| Airflow | 900 |
| Hai PostgreSQL | 400 |
| Web và Caddy | 300 |
| Giám sát | 350 |
| RAM tăng thêm của Copilot dùng LLM API | 150 |
| Một batch hoặc một lượt suy luận nhẹ | 950 |
| Dự phòng | 546 |
| **Tổng ngân sách giả định** | **4.096** |

Kiểm RAM thực tế hệ điều hành nhận được trước khi áp dụng. Không coi các con số này là giới hạn Compose hay kết quả benchmark.

1. Đo mốc nền với web và giám sát bật, ghi riêng Hourly, Daily và khi nghỉ. Lặp lại cùng dữ liệu, mức tải, trạng thái cache và thời gian đo khi thêm từng tính năng.
2. Theo dõi RAM toàn máy, swap, OOM, CPU burst, thời gian DAG, độ mới, p95 HTTP 200 và 304, tỷ lệ 5xx và chi phí LLM. Không chạy inference đồng thời với batch nặng trong lần thử đầu.
3. Chặn phát hành nếu mất phần dự phòng, có OOM, trễ kỳ dữ liệu hoặc vượt ngưỡng độ trễ và chi phí đã chốt trước thử nghiệm. Tắt Copilot riêng hoặc chuyển inference về máy nghiên cứu. Đối chiếu lại web và Serving sau khi tắt.

### Ngân sách dự kiến

Dùng [giá Lightsail](https://aws.amazon.com/lightsail/pricing/) 24 USD/tháng làm giả định cho máy 4 GB. Dành riêng 3–6 USD/tháng cho snapshot, log và lưu lượng. Kiểm region, thuế, hạn mức, giá thực tế và quyền áp dụng credit trước khi tạo máy. Không bao gồm tên miền hay dịch vụ ML.

| Thời gian | Máy | Tổng dự trù (USD) |
|---|---:|---:|
| 1 tháng | 24 | 27–30 |
| 3 tháng | 72 | 81–90 |
| 5 tháng | 120 | 135–150 |
| 6 tháng | 144 | 162–180 |

Theo [AWS Free Tier](https://aws.amazon.com/free/free-tier-faqs/), kiểm số dư thực, ngày mở tài khoản, loại gói và hạn credit. Không mặc định được đủ 200 USD. Nếu đủ 200 USD và dịch vụ hợp lệ, lên kế hoạch 5–6 tháng trong giới hạn Free Plan (tối đa 6 tháng từ khi mở hoặc đến khi cạn credit). Với 100 USD chỉ dự trù 3 tháng. Đặt cảnh báo 50/80/100%, kiểm hóa đơn tuần đầu, sao lưu ra ngoài trước khi hết hạn. Nếu phải nâng lên 8 GB, tính lại với mốc 44 USD/tháng tiền máy.

**P8 · Điều kiện vận hành.** Đo cả OS, CPU burst, độ trễ lúc mới khởi động, publish, backup và lượt đọc đồng thời. Chạy thử 24–48 giờ có scheduler sau khi được phép. Kiểm lại [mốc P4](rehearsal-p4-20261229.md) và [P5](rehearsal-p5-20261229.md) trên VM thật trước khi chốt. Không dùng tổng RAM container thay cho RAM máy.

**P10 · Diễn tập chuyển sang Oracle.** Chuẩn bị từ tháng 4 hoặc sớm hơn nếu credit ngắn. Thử image ARM64, khôi phục vào bản sao riêng, đối soát release, watermark, số dòng và checksum. Chỉ chuyển writer sau khi dừng writer cũ và có đường quay lại. Theo [OCI Always Free](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm), kiểm lại quota ở home region. Với mức 1.500 OCPU-giờ, 9.000 GB-giờ và 200 GB đĩa tổng, A1 2 OCPU, 10 GB trong 31 ngày dùng 1.488 OCPU-giờ và 7.440 GB-giờ. Chỉ dự kiến 0 USD nếu còn máy, đủ điều kiện và mọi tài nguyên nằm trong hạn mức. [Free Tier không có SLA](https://www.oracle.com/cloud/free/faq/), VM ít hoạt động có thể bị thu hồi.

### Thành phần tối thiểu và phương án thay thế

| Thành phần | OCI · phương án chuyển tiếp | AWS · đang vận hành |
|---|---|---|
| Máy và mạng | A1 Flex, VCN, subnet và quy tắc mạng. Thử ARM64 cho cả image lẫn thư viện native | Lightsail Linux, kiểm kiến trúc image, firewall và IP. Thử 4 GB trước nếu đáp ứng tải, chỉ nâng 8/16 GB khi duyệt chi phí |
| Lưu trữ | Gợi ý 50 GB boot + 100 GB data, tối đa 5 volume backup trong hạn mức. Tài khoản Always Free-only sau trial có 20 GB Object Storage tổng cộng | Đĩa gói VM, dự toán snapshot và bản sao S3 hoặc tải về máy riêng trước khi bật |
| Dịch vụ | PostgreSQL 16, Airflow + Cosmos, runtime Python/dbt, web-serving. Relay và broker sau nghiệm thu D | Giữ Compose và hợp đồng dữ liệu. Chưa cần RDS, MWAA, MSK hay Redshift |
| Lối vào | Chỉ mở web HTTPS qua reverse proxy có kiểm soát truy cập nếu cần public. Giới hạn SSH theo nguồn | Cùng chính sách. Giữ UI Airflow, DB, broker, Docker socket và công cụ quản trị trong mạng riêng |

**Điểm dừng.** Nếu ngân sách không đủ, thử trên local và giảm phạm vi trước khi đề xuất tài nguyên trả phí. Chỉ vận hành một writer khi đổi cloud.

### Khối lượng dữ liệu và giới hạn tài nguyên

[Dự toán batch cũ](../tasks/airflow-web/storage.md) là 61,24 MB/ngày. [History lưu thêm lịch sử DeFi theo ngày chốt](../src/ingestion/defillama_history.py). Hai thư mục ngày 26 và 27/12/2026 lần lượt chiếm 39,51 và 43,73 MB. Giữ mọi phiên bản theo mẫu lớn hơn cho ra khoảng **105 MB/ngày**, tăng 9,45 GB trong 90 ngày, 18,9 GB trong 180 ngày và 38,3 GB trong 365 ngày. Cửa sổ hiển thị 90 ngày không giới hạn dung lượng Raw.

- Số trên chưa gồm dung lượng ban đầu, PostgreSQL, OS, image, log, broker, backup và chỗ trống khi rebuild. Đo riêng từng nhóm ít nhất 7 ngày, gồm cả retry. Dự báo lại theo tốc độ thực và số ngày còn lại.
- Đề xuất cảnh báo đĩa ở 70%, rà retention ở 85%, hoãn backfill và rebuild lớn ở 95%. Xoay log, giới hạn broker, kiểm checksum và khả năng replay trước mọi đề xuất giảm bản lưu. Giữ bằng chứng Raw, manifest và thời điểm nhận.
- Chạy từng tác vụ nặng, giữ khóa writer và pool. Đo RAM đỉnh, CPU, độ trễ Hourly khi Daily chạy, tuổi release và p95 API cả khi thử Kafka. Nếu thiếu tài nguyên, dừng workload thử nghiệm và UI phụ trước. Huấn luyện model trên máy nghiên cứu.

### Kiểm chứng và chuyển nơi chạy

1. **Chuẩn bị bản phát hành.** Kiểm image theo CPU đích, pin digest và phiên bản manifest Cosmos. Tách cấu hình Linux khỏi [wrapper local](../platform.ps1). Đóng gói riêng operator, registry tài nguyên, pool và mount của Crypto. Tách metadata Airflow khỏi state/Serving. Không sao chép dự án dùng chung, mật khẩu local hoặc dữ liệu thật vào image.
2. **Staging cô lập.** Thử kết nối REST và khả năng truy cập hợp lệ từng nguồn từ region đã chọn. Dùng database, volume, credential riêng và lịch tắt. Kiểm import đủ 6 DAG, chạy fixture, thử reader bị từ chối ghi và kiểm cách khởi động lại sau sự cố. Chưa bật webhook.
3. **Đối soát.** Phát lại cùng đầu vào và cutoff UTC trên hai môi trường. So song phương tập khóa, giá trị, NULL, checksum Raw, watermark, 14 view dữ liệu và metadata release theo scope. ID phát sinh riêng có thể khác. Thử lỗi giữa publish và retry. Bản reader thấy phải nguyên vẹn. [Kafka cho batch](../tasks/batch-kafka-plan.md) có tiêu chí riêng.
4. **Chạy thử 24–48 giờ khi được phép.** Tách hẳn đích thử khỏi đích chính. Ghi số kỳ dự kiến/thực nhận, gap, cảnh báo đã giải trình, p95 và chi phí. Yêu cầu không OOM, không trùng khóa, không mất kỳ không giải thích được và không còn lỗi audit chặn publish. Chỉ chuyển khi đã diễn tập phục hồi. Giữ `platform_check` thủ công.
5. **Chuyển quyền ghi.** Ghi lại trạng thái lịch trước chuyển. Chờ hết task và khóa ghi, tạm ngưng riêng writer Crypto tại nguồn theo phạm vi duyệt. Đồng bộ phần chênh cuối, xác minh lại cutoff rồi chuyển web và bật từng lịch đã duyệt trên đích. Chỉ một nơi gửi thông báo. Theo dõi cả kỳ Hourly và Daily đầu tiên.
6. **Quay lại.** Nếu đích lỗi, chặn writer đích và giữ bằng chứng. Dùng release sạch gần nhất để phục vụ đọc. Đồng bộ các kỳ phát sinh về nguồn, xác minh lại khóa và watermark trước khi khôi phục writer và lịch cũ. Không cho hai scheduler cùng ghi một đích.

Mục tiêu phục hồi đề xuất cho bản thử là mất tối đa một ngày dữ liệu khi mất VM và phục hồi trong 4 giờ. Lưu bản sao nhất quán ngoài VM mỗi ngày, gồm Raw, manifest, danh mục, DB nghiệp vụ, metadata cần thiết và phiên bản image. Thử restore trên đích cách ly, đo thời gian và đối soát. [Maintenance hiện tại](../src/ops/maintenance.py) chưa đủ để chứng minh có thể phục hồi toàn hệ thống. Nếu bản sao vượt quota, dùng bản sao mã hóa trên máy riêng hoặc xin ngân sách trước khi chuyển.

BigQuery, GCS hoặc adapter S3 cho lake là lựa chọn nghiên cứu sau này nếu thời gian truy vấn hoặc tải đồng thời vượt khả năng VM. Chưa có target dbt production hay adapter cloud trong repo.

## 5. Gate production

- Kết quả staging đối chiếu local đạt theo cùng grain/key, cửa sổ UTC và policy chất lượng.
- Watermark không đi trước dữ liệu đã ghi bền vững; chạy lại sau lỗi không nhân đôi khóa hoặc ghi đè bản mới bằng dữ liệu cũ.
- Bản Serving chỉ publish sau các phép audit liên quan; rollback giữ được phiên bản sạch gần nhất.
- Có backup state và thử restore trên môi trường cô lập; giữ Raw và thông tin phiên bản để replay.
- Có log theo run/symbol/dataset, cảnh báo freshness/gap và theo dõi dung lượng, tài nguyên, chi phí thực tế.
- Quyền reader/writer đúng scope; chỉ bật lịch đã được chấp thuận sau run có kiểm soát.

Chỉ đưa broker và relay vào staging khi [phương án D](kafka_streaming_design.md) đạt kiểm tra phục hồi và ngân sách.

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

[ci.yml](../.github/workflows/ci.yml) tách các nhóm kiểm tra. Nếu push riêng lên `dev-silver` mà chưa có PR, tên nhánh đó không nằm trong bộ lọc push hiện tại. Khi mở PR vào `develop` hoặc `main`, kiểm trạng thái của đúng commit mới nhất. Job Docker dùng PostgreSQL tạm, không xác nhận tài khoản hay dữ liệu warehouse ở máy phát triển.

Khi test thất bại, giữ nguyên commit đầu vào và xác định lớp sai trước khi chạy lại. Fixture HTTP lỗi thường cần xem payload đã giả lập và validator. Test dbt lỗi cần xem node, SQL biên dịch và dòng vi phạm. Runtime lỗi cần tách lỗi build image khỏi lỗi khởi tạo DB, phân quyền và round trip Parquet.

### Khôi phục ba lớp độc lập

- **Runtime** — Đưa phiên bản image đã kiểm về phục vụ. Việc này không hoàn tác các dòng mà phiên bản trước vừa ghi.
- **Dữ liệu** — Nếu lỗi chỉ ở công thức, dùng lại Raw hoặc Bronze đúng phiên bản và dựng lại phần phụ thuộc trong vùng riêng. Nếu mất một phần lake, so file, hash, phạm vi và state trước khi tiếp tục lấy mới.
- **Công bố** — Trong kiến trúc đích, chuyển người đọc về bản tốt gần nhất, rồi đối soát bản sửa. Thử khôi phục trên môi trường cô lập và đo thời gian cho tới khi reader đọc lại được kết quả nhất quán.

Cần đo riêng **RPO** (mức mất dữ liệu tối đa chấp nhận được, quy theo thời gian) và **RTO** (thời gian mục tiêu để phục hồi dịch vụ). Ví dụ giả lập, sự cố lúc 11h, bản khôi phục có dữ liệu đến 10h30, reader hoạt động lại lúc 11h20. Cửa sổ có nguy cơ mất là 30 phút, thời gian khôi phục quan sát được là 20 phút. Đây là phép tính minh họa, chưa phải cam kết vận hành của dự án.

## Ví dụ chuyển một partition lên cloud

Chỉ dùng phép thử này khi đánh giá object storage làm lake. Giai đoạn VM đầu tiên giữ nguyên filesystem trên volume.

1. Chọn một ngày đóng có cả Binance, OKX và snapshot DeFi, lưu manifest đầu vào cùng version code. Chạy lại cùng dữ liệu ở hai môi trường.
2. Thay thao tác đổi tên file local bằng quy trình ghi object có phiên bản, kiểm xong mới chuyển manifest được phép đọc. Thử ngắt trước khi chuyển manifest. Reader phải tiếp tục thấy bản cũ.
3. Khi chuyển adapter, kiểm cách đọc Parquet, kiểu số thập phân, hàm UTC, JSON và sinh chuỗi giờ. So cả hai chiều theo khóa và giá trị, tách các trường metadata biến đổi. Không giả định chỉ sửa profiles là đủ.
4. Thử replay không có HTTP, restore state vào môi trường riêng rồi so mốc với dữ liệu bền vững. Đo thời gian, chi phí quét và dữ liệu truyền đi trước khi tăng số mã. Giữ bản đã công bố để rollback nếu độ phủ hoặc độ mới không đạt.
