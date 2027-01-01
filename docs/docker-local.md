# Docker local cho Crypto & DeFi

**v0.0.5.2** · [Kiểm schema state](operations.md#r36) trước lượt ingestion đầu tiên với prefix tương ứng. [Task dọn tệp cách ly](airflow_orchestration_design.md) chỉ cần mount ghi thư mục `_quarantine` sau khi xác minh backup. Không thực hiện các bước này trên platform dùng chung khi đang kiểm thử cô lập.

Airflow, Cosmos và PostgreSQL 16 dùng chung với `airflow-platform`. Project sở hữu runtime Python/dbt, lake, file DuckDB, database, hai login và broker riêng. Kiến trúc triển khai và ranh giới tài nguyên được mô tả trong [sơ đồ Deployment Topology](diagrams/06-deployment-topology.svg).

| Thành phần | Địa chỉ hoặc cấu hình local |
|---|---|
| Airflow / Cosmos | [Airflow UI](http://127.0.0.1:8080) · [5 DAG theo lịch và 1 DAG kiểm tra](airflow_orchestration_design.md) |
| Warehouse | Host `127.0.0.1:55434` trên máy này. Trong Docker dùng `warehouse-laplaptech:5432`, database `crypto_quant_dev` |
| DuckDB + dbt | Một thread. DAG đặt `DUCKDB_PATH=/data/duckdb/crypto_quant_gold.duckdb` cho model. [Profile](../dbt/profiles.yml) không có biến này dùng `crypto_quant.duckdb` |
| Lake | `file:///data/lake` trong container. Đường dẫn host tùy theo cách chạy, xem bảng dưới |
| QuantVision | [Serving 3001](http://127.0.0.1:3001) · [Preview 3000](http://127.0.0.1:3000) · [Hướng dẫn](../web/README.md) |
| Redpanda | `crypto-quant-redpanda:9092` trên Docker network, profile `kafka` |

## Cấu hình thử nghiệm riêng

[Compact · chạy thủ công và theo dõi Prometheus/Grafana](compact.md). Không thay registry hay bật scheduler.

## Xác định đúng bộ dữ liệu

| Cách chạy | Đường dẫn mặc định trên host | Cách kiểm |
|---|---|---|
| [Task Airflow](../infra/dags/_crypto_quant_common.py) | `.local/phase1a/2026-12-05/lake`, prefix state `p1a50_`, catalog `.local/duckdb/crypto_quant_gold.duckdb` | Đối chiếu `CRYPTO_QUANT_LAKE_SUBPATH`, `CRYPTO_QUANT_STATE_PREFIX`, `CRYPTO_QUANT_DUCKDB_SUBPATH` và `CRYPTO_QUANT_DUCKDB_FILE` nếu ghi đè |
| [Compose công cụ](../compose.yaml) | `.local/lake` và `.local/duckdb` | Kiểm nguồn mount thực tế và file catalog trước khi đối chiếu với DAG |
| [Preview](../dashboard/preview.py) | Xuất từ catalog Gold sang `.local/dashboard-preview/` | `current` trỏ tới thư mục Parquet đã xuất |
| QuantVision dùng Serving | PostgreSQL trên mạng `laplaptech-lab` | Reader chỉ cần view trong `serving`. Không phụ thuộc vào con trỏ preview |

Tên thư mục `2026-12-05` nhận diện bộ lake ban đầu. Muốn biết dữ liệu mới đến đâu, đọc mốc sự kiện trong bảng. Hai container cùng thấy `/data/lake` có thể đang đọc hai thư mục host khác nhau.

## Kiểm tra bản đã công bố

Dùng kết nối `crypto_quant_reader` tới `crypto_quant_dev` hoặc công cụ đọc Serving được cấp. Ba truy vấn sau chỉ lấy metadata và số tổng hợp.

```sql
select scope, release_id, as_of_utc, published_at, source_hourly_release_id
from serving.serving_releases
where is_current
order by scope
limit 4;

select min(metric_date) as first_day, max(metric_date) as last_day,
       count(distinct metric_date) as days, count(distinct symbol) as symbols,
       count(*) as rows_total, count(distinct (symbol, metric_date)) as keys_total,
       count(coalesce(tvl_usd, fees_usd, revenue_usd)) as with_any_metric,
       count(*) filter (where tvl_usd is not null and fees_usd is not null
                        and revenue_usd is not null) as with_all_metrics
from serving.fact_defillama_history;

select evaluated_at_utc, pipeline_status, fresh_series, warn_series,
       stale_series, not_configured_series, okx_outliers_total
from serving.ops_quality_summary
limit 1;
```

- Khi nâng cấp từ ba scope, [migration 003](../sql/serving/003_serving_history_scope.sql) mở rộng ràng buộc. View lịch sử trong migration 002 đọc con trỏ `history`. Sau khi đổi view, lịch sử có thể trống tới lần publish History đầu tiên. Chuẩn bị sẵn dữ liệu D−1, công bố History và kiểm lại số khóa trước khi mở giao diện. Rollback Daily không đổi History.
- So `as_of_utc` với kỳ cần kiểm và `published_at` với lúc công bố. Xem `source_hourly_release_id` của Daily trước khi so với Hourly mới nhất.
- Với 50 mã đang hoạt động, cửa sổ 90 ngày cần 4.500 khóa duy nhất. So `rows_total` với `keys_total` để phát hiện trùng. Đọc riêng hai cột độ phủ. [Test dbt](../dbt/tests/assert_defillama_history.sql) kiểm chính xác từng khóa mong đợi.
- Đối chiếu thời điểm đánh giá Ops với hiện tại. Một bản từng được đánh giá `HEALTHY` có thể đã cũ. Nếu truy vấn bị từ chối, kiểm tra cấu hình reader và quyền view trước khi làm tiếp.

## Hiểu Docker trước khi chạy lệnh

[Mục lục](README.md) · [Luồng Python](ingestion_design.md) · [Airflow](airflow_orchestration_design.md) · [CI và cloud](deployment.md)

Đọc theo thứ tự [Dockerfile](../Dockerfile) → [Compose](../compose.yaml) → [wrapper platform](../platform.ps1) → [entrypoint](../infra/runtime/entrypoint.py). Mỗi file trả lời một câu hỏi khác nhau.

| Khái niệm | Trong project | Khi thay đổi |
|---|---|---|
| Image | Dockerfile cài dependency rồi copy `src`, `config`, SQL, dbt và runtime vào `/app`. Tiến trình chạy bằng user `quant`. | Sửa SQL hoặc Python trên host cần build lại image nếu chạy bản copy bên trong container. dbt chạy trực tiếp bằng venv thì đọc file host. |
| Container | Một lần chạy image. Entrypoint đọc settings rồi chuyển cho lệnh được truyền. Mặc định chạy `check.py`. | Xóa container làm mất file chỉ nằm ở lớp ghi tạm. Dữ liệu cần giữ phải ở mount. |
| Service và profile | `runtime` thuộc `tools`, Redpanda thuộc `kafka`. Giao diện web dùng [web/compose.yaml](../web/compose.yaml). | Chọn dịch vụ theo nhu cầu. Xem `mem_limit`, `memswap_limit`, `cpus`, `pids_limit` trước khi chạy đồng thời. |
| Bind mount | `./.local/lake:/data/lake` và `./.local/duckdb:/data/duckdb` nối thư mục host với container. `:ro` giới hạn ghi từ container. | Kiểm đường dẫn bên trái khi lake trống. Thay đường dẫn host có thể làm cùng đường dẫn trong container trỏ sang bộ khác. |
| Named volume | `broker-data` lưu dữ liệu Redpanda, Docker quản lý vị trí. | Khi dừng broker phải giữ volume. Tránh lệnh dọn volume để xử lý lỗi kết nối. |
| Network và port | QuantVision lắng nghe 8000 trong container, host mặc định dùng 3001 (Serving) hoặc 3000 (preview). Runtime gọi warehouse qua DNS nội bộ. | `localhost` trong runtime trỏ về runtime. Kiểm network trước khi đổi mật khẩu hay vai trò. |

### Đọc YAML Compose và phân biệt với YAML dbt

Trong `x-limits: &limits`, anchor giữ khối cấu hình chung. `<<: *limits` ghép nó vào runtime. Đây là cách dùng lại cấu trúc YAML. Compose diễn giải các khóa như `services`, `volumes`, `env_file`. dbt lại đọc `models`, `columns` và `data_tests`. Cùng định dạng, hai chương trình xử lý khác nhau.

- [Mẫu môi trường](../.env.example) cho biết tên biến. `.env` có thể cung cấp giá trị để Compose thay các biểu thức biến môi trường. `env_file` trên service xác định biến được truyền vào tiến trình.
- Với DAG kiểm tra, Docker gắn tệp settings và owner chỉ đọc. Entrypoint dùng `override=False` cho settings. Xem [check.py](../infra/runtime/check.py) khi điều tra cách kiểm kết nối.
- **Owner** cho workload ghi đúng database. **Reader** cho [QuantVision](../web/README.md) xem Serving. **Airflow metadata** lưu DAG run và task. Khi reader bị từ chối đọc state, kiểm phạm vi yêu cầu và giữ nguyên role.

### Ba đường dẫn cho cùng một nến

Ví dụ đang đọc bộ nghiệm thu 50 mã. Trên host bắt đầu tại `.local/phase1a/2026-12-05/lake`. Nếu bind thư mục này vào `/data/lake`, Python trong container dùng `file:///data/lake` và dbt trong container dùng `lake_root=/data/lake`. dbt chạy trên Windows phải dùng đường dẫn host tương ứng. `DUCKDB_PATH` chỉ file catalog và các bảng được dbt tạo. Nó không chọn thư mục Parquet.

## Theo dấu một container từ Windows đến PostgreSQL

**Tình huống** — Chạy được Python trên Windows, nhưng cùng workload qua Airflow lại báo thiếu file. Trước khi kiểm SQL, xác định tiến trình nào đang đọc đường dẫn. Có ba hệ quy chiếu khác nhau.

```mermaid
flowchart LR
    H["Windows<br/>root repo"] --> W["platform.ps1"]
    W -->|CRYPTO_QUANT_REPO| O["Overlay Compose"]
    O -->|mount chỉ đọc| A["Airflow thấy file DAG"]
    W -->|CRYPTO_QUANT_HOST_ROOT| A
    A -->|yêu cầu tạo container qua Docker socket| E["Docker Engine"]
    E -->|image và bind mounts| T["Task container<br/>python /app/check.py"]
    T -->|network laplaptech-lab| D[("PostgreSQL")]
    H -->|thư mục dữ liệu host| T
```

1. [platform.ps1](../platform.ps1) ghép Compose nền, overlay LapLapTech và [overlay Crypto](../infra/platform.overlay.yaml). Nó chuẩn hóa đường dẫn repo cho Compose và tính đường dẫn host mà Docker Desktop dùng khi tạo workload.
2. Overlay gắn `infra/dags` vào `/opt/airflow/dags/crypto_quant` ở API server, scheduler và DAG processor. Đây là mount để đọc định nghĩa công việc. Python nghiệp vụ nằm trong image riêng, được copy khi build.
3. [DAG kiểm tra](../infra/dags/crypto_quant_platform_check.py) khai báo mount của container task. Docker Engine cần đường dẫn nguồn nhìn được từ phía host. Task không tự thừa hưởng thư mục của container Airflow.
4. [Entrypoint](../infra/runtime/entrypoint.py) nạp settings rồi thực thi lệnh. [db.connect](../infra/runtime/db.py) đọc file owner khi có, sau đó ưu tiên biến môi trường trùng tên. Hàm kiểm database và user trước kết nối, sau đó đối chiếu danh tính thật cùng các cờ đặc quyền. Sai danh tính thì dừng.

### Phân biệt lỗi từ bằng chứng

| Dấu hiệu | Kiểm ở lớp nào? | Cách phân biệt |
|---|---|---|
| Airflow không thấy DAG | Overlay → thư mục DAG → parser | Xác định file đã được mount và có lỗi import hay chưa. Rebuild image Python riêng không thay mount của parser. |
| DAG có nhưng task không tạo container | Operator → Engine | Xem image tag, source mount, network và ngân sách task. Đến đây chưa có truy vấn nghiệp vụ. |
| Task chạy code trước lần sửa | Image → `/app` | So nơi file được copy trong Dockerfile với đường dẫn mount. Source ở host và source đóng gói có thể khác. |
| Runtime không kết nối được warehouse | DNS → port → login → quyền schema | Tách lỗi phân giải host, từ chối kết nối, identity guard và thiếu quyền. Giữ nguyên role trong lúc chẩn đoán. |
| UI mở được nhưng không có số liệu | [FastAPI](../web/backend/main.py) → [hợp đồng đọc](../dashboard/data.py) | Kiểm reader nhìn thấy các bảng Gold trong `serving` và chúng có cùng ngày chốt. Mặc định không chuyển sang dữ liệu xem thử khi lỗi. |

### Checksum seed khi Cosmos nạp DAG

Cosmos 1.15.1 đọc trực tiếp `/app/dbt/seeds/dim_asset_universe.csv` khi dựng đồ thị Hourly và Daily. [Overlay](../infra/platform.overlay.yaml) gắn riêng [CSV của Crypto](../dbt/seeds/dim_asset_universe.csv) ở chế độ chỉ đọc cho các tiến trình Airflow nạp DAG. Task dbt vẫn dùng bản trong image. Khi đổi seed, tạo lại manifest và build runtime từ cùng phiên bản rồi chạy `tests/unit/test_airflow_dags.py` để kiểm tra tính nhất quán. DAG Hourly cần image có lệnh `audit --verify-cache`. Dựng lại bằng `docker compose --profile tools build runtime` trước khi dùng DAG mới trên máy còn image cũ.

Kiểm tra overlay và nạp DAG trong container CLI tạm khi scheduler đang tắt. `PYTHONPATH` giúp CLI tìm được `crypto_quant` và `budget_docker`. Xác nhận có cả hai DAG và log không còn cảnh báo checksum.

```powershell
./platform.ps1 config --quiet
./platform.ps1 run --rm --no-deps -e PYTHONPATH=/opt/airflow/dags airflow-dag-processor dags list --local
```

Container đang chạy chỉ nhận mount mới sau khi tạo lại. Khi được phép và đã kiểm tra toàn platform không còn công việc chờ hoặc đang chạy theo `ONBOARDING.md`, áp dụng [lệnh cập nhật dịch vụ](#bật-các-thành-phần-cần-dùng) cho các dịch vụ đang bật. Giữ scheduler tắt nếu hiện đang tắt.

### Bộ nhớ và cache dbt cho batch

Profile `dev` dùng một thread và đặt `memory_limit` của DuckDB ở mức 384 MB. Đây là ngân sách của bộ quản lý bộ nhớ DuckDB. Python, Arrow và các cấp phát khác vẫn chịu trần container của platform. Nếu cần đổi khi chạy dbt trực tiếp, đặt `DBT_DUCKDB_MEMORY_LIMIT` trong môi trường tiến trình. Khi sửa profile cho DAG, build lại image runtime trước khi chạy.

Các task Cosmos dùng chung cache phân tích trong `/data/duckdb/.dbt-target/dbt_hourly` hoặc `dbt_daily` dưới khóa ghi DuckDB. Chỉ dùng thư mục cục bộ tin cậy, không đưa cache và SQL biên dịch vào Git. dbt vẫn thực thi model và test. Đổi `--vars` như mốc UTC sẽ khiến dbt phân tích lại. Các task Cosmos tắt xuất JSON, giữ log trong Airflow. `refresh_ops_hourly` dùng chung target của nhóm giờ dưới cùng khóa. Freshness và History vẫn dùng target tạm.

Nếu nghi cache lỗi, chờ tất cả writer dừng, đổi tên riêng thư mục cache của DAG liên quan rồi chạy lại trong cửa sổ được phép. Không di chuyển file DuckDB hoặc thay đổi watermark. Khi so tài nguyên, cố định cutoff, ghi riêng thời gian API và số lần phân tích toàn bộ, đối chiếu khóa và giá trị Serving sau mỗi lượt.

### Vì sao 1 GiB cho runtime vẫn có thể thiếu?

Giới hạn là cho cả tiến trình và các thư viện bên trong. [Writer](../src/common/lake_writer.py) giữ hàng cũ và khóa mới khi merge, tạo bảng Arrow rồi tạo buffer Parquet nén. Kích thước file sau nén trên đĩa không đại diện bộ nhớ đỉnh. Ở khâu khác, runner có thể giữ nhiều nhóm ngày trước khi ghi.

Ví dụ khi một backfill dài bị dừng, ghi lại dataset, khoảng ngày, số dòng và bước cuối đã xong. Đối chiếu trạng thái OOM của container nếu có, RAM đỉnh và dung lượng ổ đĩa. Một mã thoát riêng lẻ chưa đủ kết luận hết RAM. Khi cần chia nhỏ phạm vi, chọn cửa sổ UTC không chồng biên, giữ cùng lake và prefix, đối soát từng đoạn. Chỉ thực hiện khi lượt bù đã được giao.

## Runbook vận hành

Các lệnh dưới đây độc lập theo mục đích. Trước thay đổi dịch vụ chung, kiểm run/task, client SQL, resource registry, writer và trạng thái scheduler theo hợp đồng platform. Khi chỉ học dbt, dùng [file cô lập](dbt/README.md#7-thực-hành-trên-file-tạm) và giữ nguyên hạ tầng.

### Bật các thành phần cần dùng

**Trạng thái đã kiểm chứng ngày 29/11/2026.** DAG `crypto_quant_platform_check` chạy thành công qua `BudgetDockerOperator` trong khoảng 21 giây. Task xác minh login PostgreSQL, rollback dữ liệu thử, build dbt trên DuckDB và đọc lại Parquet. Giới hạn quan sát trong container là 1 GiB RAM, 1 CPU, 256 PID và 0 swap. Reader đọc được bảng mới do owner tạo trong `serving`; quyền INSERT, UPDATE và DELETE đều trả về false.

Airflow API và Streamlit trả HTTP 200. Audit platform ở chế độ active đạt với ngân sách hiệu dụng 4736/8192 MiB và 0 lỗi import DAG. Scheduler chung đang tắt, DAG Crypto đang paused và trạng thái bật lịch của LapLapTech được giữ nguyên. Hai topic đã được tạo và kiểm tra trước khi dừng riêng Redpanda.

Kiểm tra trực tiếp trong container ghi nhận Python 3.13.17, DuckDB 2.0.0, dbt-core 1.12.6, dbt-duckdb 1.11.0, psycopg 3.3.6, Streamlit 1.62.0 và PostgreSQL 16.15. Lượt chạy lại bằng CLI build thành công model fixture và đối soát Parquet. Redpanda cũng gửi và đọc lại đúng payload qua Kafka API trên một topic tạm; topic được dọn và broker được dừng sau phép thử.

Chạy các lệnh từ root `Stock_Prediction` bằng PowerShell. Wrapper ghép Compose gốc, overlay LapLapTech và overlay Crypto. Nếu platform ở vị trí khác, đặt `AIRFLOW_PLATFORM_DIR` trước. Giữ đủ ba file khi recreate control plane để DAG của project vẫn xuất hiện.

```powershell
# Warehouse cho runtime / QuantVision Serving
./platform.ps1 up -d --no-deps --no-build --wait warehouse-laplaptech
docker compose -f web/compose.yaml --profile serving up -d --no-build --wait web-serving

# Mở Airflow UI và cho phép parse DAG, giữ scheduler tắt nếu hiện đang tắt
./platform.ps1 up -d --no-deps --no-build --wait metadata
./platform.ps1 up -d --no-deps --no-build --wait airflow-api-server airflow-dag-processor
```

Lệnh bật scheduler chung là `./platform.ps1 up -d --no-deps --no-build --wait airflow-scheduler`. Scheduler sẽ xử lý lịch của **mọi DAG đang unpause**, bao gồm LapLapTech. Để thử riêng project khi scheduler đang tắt, dùng lượt kiểm chứng thủ công bên dưới.

### Biến môi trường và dựng lại trên máy đã có platform

`python infra/init_env.py` tạo các file thiếu và giữ giá trị đã tồn tại. `.env` chứa URL nguồn, `LAKE_URI`, `DUCKDB_PATH`, `KAFKA_BOOTSTRAP` và timezone. Hai file trong `.local` chứa `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` theo role. Runtime dùng owner; QuantVision Serving chỉ nhận reader. Khi khôi phục warehouse cũ, khôi phục cả credential tương ứng từ bản lưu riêng.

```powershell
python infra/init_env.py
./platform.ps1 up -d --no-deps --no-build --wait metadata warehouse-laplaptech
# Sau khi kiểm tra toàn platform đã drain theo ONBOARDING.md
python -B infra/register.py
python infra/provision.py
docker compose --profile tools build runtime
docker compose --profile tools --profile kafka config --quiet
./platform.ps1 config --quiet
```

Registry đăng ký task và hai service tùy chọn, đồng thời tạo mount point con bên trong thư mục DAG read-only. Provision xác minh login hiện hữu trước khi cấp schema và default privileges. Overlay chỉ được đưa vào control plane sau khi kiểm tra CLI thành công.

### Chạy kiểm chứng

Chạy CLI trong cửa sổ scheduler tắt theo quy ước platform. Thử DAG qua container CLI tạm dùng cùng image Airflow và Docker socket như scheduler. Lệnh này chạy đúng DAG được chỉ định. Runtime dùng fixture trong thư mục tạm, ghi PostgreSQL trong transaction rollback và đọc lại Parquet để đối soát.

```powershell
docker compose --profile tools run --rm --no-deps runtime
./platform.ps1 run --rm --no-deps airflow-scheduler dags test crypto_quant_platform_check
python -B ../airflow-platform/check_resources.py
```

### Chạy hai batch khi scheduler tắt

1. Kiểm `./platform.ps1 config --quiet`, resource audit, import DAG, trạng thái pause, hàng đợi và task đang chạy trên toàn platform. Kiểm tra client SQL và writer ngoài Airflow. Chỉ chạy khi đã được giao đúng cửa sổ, scheduler tắt và không có writer khác. Giữ nguyên pool, khóa và giới hạn Docker.
2. Chốt H là biên giờ UTC đã đóng gần nhất, D là 00:00 UTC cùng ngày. Ghi lại release hiện tại, watermark và RAM nền. Dùng `./platform.ps1 run --rm --no-deps airflow-scheduler dags test -c <JSON> <dag_id>` với JSON đã được serialize thành **một đối số**. Service này chỉ cung cấp container CLI dùng một lần. Lệnh ghi lake, state, DuckDB và Serving thật.
3. Với `crypto_quant_batch_hourly`, truyền `cutoff_utc=H`. Chờ kiểm tra và publish hoàn tất. Đọc lại bản hiện hành bằng reader, kiểm nến mở H−1 giờ và khóa mã/giờ. Nếu thất bại, dừng chuỗi và kiểm report, khóa, watermark và release trước khi tính chuyện chạy lại.
4. Với `crypto_quant_batch_daily`, truyền `cutoff_utc=D` và `as_of_utc=H`. Đối chiếu ngày D−1, liên kết Hourly, thời điểm đánh giá Ops và nguồn snapshot. DAG History có lịch riêng. Không gọi lại khi chỉ kiểm hai batch.
5. Đọc lại `/api/dashboard` sau vòng cache 60 giây. Kiểm tra scheduler, pause, task còn treo, OOM và restart. Xem [kết quả và cách đo](batch-runtime-20261228.md).

Khi mở repo trong VS Code, [cấu hình workspace](../.vscode/settings.json) giới hạn Power User for dbt ở `dbt/`. Giữ bản sao kiểm thử ngoài thư mục này. Nếu thư mục hợp lệ bị đổi tên, cập nhật allowlist trước khi mở lại, vì extension 0.74.2 bỏ qua đường dẫn không tồn tại.

### Ingestion Phase 1A

Nghiệm thu ngày 05/12 dùng lake **`.local/phase1a/2026-12-05/lake`**, prefix **`p1a50_`**; dữ liệu này không nằm trong `.local/lake` mặc định. Giữ `.lake-id` khi backup/copy lake, và dùng cùng prefix khi tiếp tục incremental. Prefix đã gắn một lake không được dùng cho lake rỗng khác. [Báo cáo](reports/phase-1a-acceptance-2026-12-05.md) · [CLI/hợp đồng](ingestion_design.md).

Các lệnh ghi dưới đây chỉ chạy khi có yêu cầu ingestion cụ thể, warehouse đã healthy và không có writer khác. Chúng không bật scheduler; không gọi lại provision cho mỗi lần chạy.

```powershell
# Kiểm scheduler trước; nếu đang bật thì dừng và xem trạng thái platform trước khi tiếp tục.
$schedulerRunning = docker inspect airflow-platform-airflow-scheduler-1 --format '{{.State.Running}}'
if ($schedulerRunning -ne 'false') { throw 'Shared scheduler must remain off' }

$ingestionLake = (Resolve-Path .local/phase1a/2026-12-05/lake).Path
docker run --rm --network laplaptech-lab --memory 1024m --memory-swap 1024m --cpus 1 --pids-limit 256 `
  --read-only --cap-drop ALL --security-opt no-new-privileges --tmpfs /tmp:rw,noexec,nosuid,size=64m `
  --env-file .env --env-file .local/owner.env --env LAKE_URI=file:///data/lake `
  --mount "type=bind,source=$ingestionLake,target=/data/lake" `
  --entrypoint python crypto-quant-runtime:local-v1 -m src.ingestion.cli all `
  --to 2026-12-05T02:00:00Z --state-table-prefix p1a50_
```

Mốc `--to` là cutoff đã nghiệm thu; thay cutoff chỉ khi muốn kéo cửa sổ mới. `all` mặc định 50 mã, `hourly` chỉ Binance 1h, `daily` chỉ hai dataset ngày + snapshot. `audit` đọc Parquet không cần PostgreSQL. Exit 0 chỉ xác nhận execution; đọc riêng `assessment/source_quality` để thấy dữ liệu thiếu và lệch giá.

**Kiểm tra lake sau khi bù.** Xem [nhật ký](../HISTORY.md) để biết mốc mới nhất đã kiểm chứng. Trước khi kéo tiếp, đối chiếu watermark của từng mã và dataset với nến cuối trong Parquet. Không dùng lại cutoff mẫu 05/12. Lệnh `daily` và `all` luôn ghi snapshot DefiLlama theo ngày nhận, kể cả khi `--to` nằm trong quá khứ.

Để kiểm tra lake hiện tại, dùng `audit` với mount `$ingestionLake` chỉ đọc, sau đó [build bốn view Bronze](dbt/README.md#7-thực-hành-trên-file-tạm).

Lệnh dưới đây chỉ dành cho bộ nghiệm thu nguyên trạng 05/12. Script so số dòng và watermark với baseline cố định, nên sẽ báo sai khác trên lake đã bù. Chỉ đọc PostgreSQL và Parquet, ghi kết quả vào file riêng.

```powershell
$evidenceRoot = (Resolve-Path .local/phase1a/2026-12-05).Path
$scriptRoot = (Resolve-Path scripts).Path
docker run --rm --network laplaptech-lab --memory 1024m --memory-swap 1024m --cpus 1 --pids-limit 256 `
  --read-only --cap-drop ALL --security-opt no-new-privileges --tmpfs /tmp:rw,noexec,nosuid,size=64m `
  --env-file .env --env-file .local/owner.env `
  --mount "type=bind,source=$evidenceRoot,target=/evidence" `
  --mount "type=bind,source=$scriptRoot,target=/validation,readonly" `
  --entrypoint python crypto-quant-runtime:local-v1 /validation/verify_phase1a.py /evidence `
  --output /evidence/acceptance-recheck.json
```

Kết nối `project_warehouse` chỉ đọc Serving. Muốn xem tình trạng nạp từ phía reader, dùng `serving.pipeline_health`. Khi kiểm Parquet đã có, xem [hướng dẫn Bronze](dbt/README.md#2-bronze-đọc-parquet-như-thế-nào).

### Broker Kafka tùy chọn

Với [P6.3](kafka_streaming_design.md), `events` là CLI của Quant, chỉ chạy theo yêu cầu. Dùng image `crypto-quant-events:p63` đã build, quyền ghi trạng thái Outbox qua kết nối của ứng dụng và quyền đọc kho claims. Chuẩn bị `.local/owner.env` và `.local/claims` trước khi dùng. Để đo mà không chạm vào hệ thống chung, dùng [hai cụm riêng](p6-local.md#p63). Không chạy `up` toàn profile để thay cho lệnh relay.

Xem [chế độ bật outbox](kafka_streaming_design.md) và [cấu hình thử P5](rehearsal-p5-20261229.md) để chạy với Redpanda 640 MiB trên mạng riêng. Khởi động riêng broker không tự bật việc phát sự kiện trong DAG dùng chung.

Redpanda vẫn có giới hạn 768 MiB và 1 CPU. Cấu hình được kiểm bằng `docker compose --profile kafka config --quiet`. Batch hiện hành không cần broker đang chạy. Khi toàn bộ Airflow dùng ngân sách 7.424/8.192 MiB, riêng Redpanda đã chiếm phần dự phòng còn lại, chưa tính worker và web. Kiểm ngân sách thực trước mọi thử nghiệm.

Các worker nến 5 phút đã nghỉ. Giữ nguyên volume broker, dữ liệu tại `.local/stream-5m` và bảng PostgreSQL lịch sử trên máy cũ. Không dùng topic cũ để nhận việc batch. Xem [kế hoạch và cách phục hồi](../tasks/batch-kafka-plan.md).
