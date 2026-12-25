# Docker local cho Crypto & DeFi

Airflow, Cosmos và PostgreSQL 16 dùng chung với `airflow-platform`. Project sở hữu runtime Python/dbt, lake, file DuckDB, database, hai login và broker riêng. Kiến trúc triển khai và ranh giới tài nguyên được mô tả trong [sơ đồ Deployment Topology](diagrams/06-deployment-topology.svg).

| Thành phần | Địa chỉ hoặc cấu hình local |
|---|---|
| Airflow 3.3.2 / Cosmos 1.15.1 | [Airflow UI](http://127.0.0.1:8080), DAG thủ công `crypto_quant_platform_check` |
| Warehouse | Host `127.0.0.1:55434` trên máy này. Trong Docker dùng `warehouse-laplaptech:5432`, database `crypto_quant_dev` |
| DuckDB + dbt | Trong image, profile `crypto_quant`, target `dev` dùng `/data/duckdb/crypto_quant.duckdb`, một thread |
| Lake | `file:///data/lake` từ `.local/lake`; UI chỉ mount `gold_export` với quyền đọc |
| Streamlit | [Dashboard Serving](http://127.0.0.1:8502) qua reader. Có thể [xem thử Gold local](../dashboard/README.md) trên cổng 8503. |
| Redpanda | `crypto-quant-redpanda:9092` trên Docker network, profile `streaming` |
| Topic | `raw.kline_5m` có 3 partition, 3 ngày / 256 MiB; `dlq.kline_5m` có 1 partition, 14 ngày. Replication 1 cho broker local |

## Hiểu Docker trước khi chạy lệnh

[Mục lục](README.md) · [Luồng Python](ingestion_design.md) · [Airflow](airflow_orchestration_design.md) · [CI và cloud](deployment.md)

Đọc theo thứ tự [Dockerfile](../Dockerfile) → [Compose](../compose.yaml) → [wrapper platform](../platform.ps1) → [entrypoint](../infra/runtime/entrypoint.py). Mỗi file trả lời một câu hỏi khác nhau.

| Khái niệm | Trong project | Khi thay đổi |
|---|---|---|
| Image | Dockerfile cài dependency rồi copy `src`, `config`, SQL, dbt và runtime vào `/app`. Tiến trình chạy bằng user `quant`. | Sửa SQL hoặc Python trên host cần build lại image nếu chạy bản copy bên trong container. dbt chạy trực tiếp bằng venv thì đọc file host. |
| Container | Một lần chạy image. Entrypoint đọc settings rồi chuyển cho lệnh được truyền. Mặc định chạy `check.py`. | Xóa container làm mất file chỉ nằm ở lớp ghi tạm. Dữ liệu cần giữ phải ở mount. |
| Service và profile | `runtime` thuộc `tools`, `ui` thuộc `ui`, Redpanda thuộc `streaming`. Runtime và UI dùng chung image, khác lệnh và quyền. | Chọn dịch vụ theo nhu cầu. Xem `mem_limit`, `memswap_limit`, `cpus`, `pids_limit` trước khi chạy đồng thời. |
| Bind mount | `./.local/lake:/data/lake` và `./.local/duckdb:/data/duckdb` nối thư mục host với container. `:ro` giới hạn ghi từ container. | Kiểm đường dẫn bên trái khi lake trống. Thay đường dẫn host có thể làm cùng đường dẫn trong container trỏ sang bộ khác. |
| Named volume | `broker-data` lưu dữ liệu Redpanda, Docker quản lý vị trí. | Khi dừng broker phải giữ volume. Tránh lệnh dọn volume để xử lý lỗi kết nối. |
| Network và port | UI lắng nghe 8501 trong container, host mặc định dùng 8502. Runtime gọi warehouse qua DNS nội bộ. | `localhost` trong runtime trỏ về runtime. Kiểm network trước khi đổi mật khẩu hay vai trò. |

### Đọc YAML Compose và phân biệt với YAML dbt

Trong `x-limits: &limits`, anchor giữ khối cấu hình chung. `<<: *limits` ghép nó vào runtime. `<<: *runtime` giúp UI kế thừa image và mạng rồi đặt lệnh khác. Đây là cách dùng lại cấu trúc YAML. Compose diễn giải các khóa như `services`, `volumes`, `env_file`. dbt lại đọc `models`, `columns` và `data_tests`. Cùng định dạng, hai chương trình xử lý khác nhau.

- [Mẫu môi trường](../.env.example) cho biết tên biến. `.env` có thể cung cấp giá trị để Compose thay biểu thức như `CRYPTO_UI_PORT`. `env_file` trên service xác định biến được truyền vào tiến trình.
- Với DAG kiểm tra, Docker gắn tệp settings và owner chỉ đọc. Entrypoint dùng `override=False` cho settings. Xem [check.py](../infra/runtime/check.py) khi điều tra cách kiểm kết nối.
- **Owner** cho workload ghi đúng database. **Reader** cho [UI](../infra/runtime/ui.py) xem Serving. **Airflow metadata** lưu DAG run và task. Khi reader bị từ chối đọc state, kiểm phạm vi yêu cầu và giữ nguyên role.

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
| UI mở được nhưng không có số liệu | [ui.py](../infra/runtime/ui.py) → [hợp đồng đọc](../dashboard/data.py) | Kiểm reader nhìn thấy các bảng Gold trong `serving` và chúng có cùng ngày chốt. Mặc định không chuyển sang dữ liệu xem thử khi lỗi. |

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
# Warehouse cho runtime / Streamlit
./platform.ps1 up -d --no-deps --no-build --wait warehouse-laplaptech
docker compose --profile ui up -d --no-build --wait ui

# Mở Airflow UI và cho phép parse DAG, giữ scheduler tắt nếu hiện đang tắt
./platform.ps1 up -d --no-deps --no-build --wait metadata
./platform.ps1 up -d --no-deps --no-build --wait airflow-api-server airflow-dag-processor
```

Lệnh bật scheduler chung là `./platform.ps1 up -d --no-deps --no-build --wait airflow-scheduler`. Scheduler sẽ xử lý lịch của **mọi DAG đang unpause**, bao gồm LapLapTech. Để thử riêng project khi scheduler đang tắt, dùng lượt kiểm chứng thủ công bên dưới.

### Biến môi trường và dựng lại trên máy đã có platform

`python infra/init_env.py` tạo các file thiếu và giữ giá trị đã tồn tại. `.env` chứa URL nguồn, `LAKE_URI`, `DUCKDB_PATH`, `KAFKA_BOOTSTRAP`, timezone và cổng UI. Hai file trong `.local` chứa `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` theo role. Runtime dùng owner; Streamlit chỉ nhận reader. Khi khôi phục warehouse cũ, khôi phục cả credential tương ứng từ bản lưu riêng.

```powershell
python infra/init_env.py
./platform.ps1 up -d --no-deps --no-build --wait metadata warehouse-laplaptech
# Sau khi kiểm tra toàn platform đã drain theo ONBOARDING.md
python -B infra/register.py
python infra/provision.py
docker compose --profile tools build runtime
docker compose --profile tools --profile ui --profile streaming config --quiet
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

`project_warehouse` MCP reader chỉ có Serving nên không dùng để vượt quyền đọc State. Kiểm State ở đây qua runtime owner guard trong phạm vi nghiệm thu đã yêu cầu. Để đọc lake nghiệm thu bằng DuckDB, dùng [hướng dẫn Bronze](dbt/README.md#2-bronze-đọc-parquet-như-thế-nào). Ingestion hiện chạy thủ công qua CLI.

### Profile streaming và RAM

Khi bật toàn bộ Airflow, baseline theo policy là 7424/8192 MiB, đã tính pool task và headroom. Redpanda một mình dùng hết 768 MiB còn lại. Kiểm tra cả các service tùy chọn của project khác trước khi bật. Lệnh dưới đây chuyển từ UI của Crypto sang broker và giữ nguyên dữ liệu topic sau khi dừng.

```powershell
docker compose --profile ui stop ui
docker compose --profile streaming up -d --wait redpanda
./infra/topics.ps1
docker compose --profile streaming stop redpanda
```

Để dừng riêng UI, dùng `docker compose --profile ui stop ui`. Thực hiện dừng shared services theo quy trình drain trong platform. Các DAG nghiệp vụ hourly/daily, producer, detector và bảng Gold nằm ở giai đoạn triển khai pipeline tiếp theo.
