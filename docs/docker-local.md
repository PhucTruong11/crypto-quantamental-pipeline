# Docker local cho Crypto & DeFi

Airflow, Cosmos và PostgreSQL 16 dùng chung với `airflow-platform`. Project sở hữu runtime Python/dbt, lake, file DuckDB, database, hai login và broker riêng. Thiết kế logic được mô tả trong [sơ đồ 01](diagrams/01-kien-truc-tong-the.svg).

| Thành phần | Địa chỉ hoặc cấu hình local |
|---|---|
| Airflow 3.3.2 / Cosmos 1.15.1 | [Airflow UI](http://127.0.0.1:8080), DAG thủ công `crypto_quant_platform_check` |
| Warehouse | Host `127.0.0.1:55434` trên máy này. Trong Docker dùng `warehouse-laplaptech:5432`, database `crypto_quant_dev` |
| DuckDB + dbt | Trong image, profile `crypto_quant`, target `dev` dùng `/data/duckdb/crypto_quant.duckdb`, một thread |
| Lake | `file:///data/lake` từ `.local/lake`; UI chỉ mount `gold_export` với quyền đọc |
| Streamlit | [Trang Serving](http://127.0.0.1:8502), hiển thị các bảng mà reader nhìn thấy |
| Redpanda | `crypto-quant-redpanda:9092` trên Docker network, profile `streaming` |
| Topic | `raw.kline_5m` có 3 partition, 3 ngày / 256 MiB; `dlq.kline_5m` có 1 partition, 14 ngày. Replication 1 cho broker local |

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

Nghiệm thu ngày 05/12 dùng lake **`.local/phase1a/2026-12-05/lake`**, prefix **`p1a50_`**; dữ liệu này không nằm trong `.local/lake` mặc định. Giữ `.lake-id` khi backup/copy lake, và dùng cùng prefix khi tiếp tục incremental. Prefix đã gắn một lake không được dùng cho lake rỗng khác. [Báo cáo](reports/phase-1a-acceptance-2026-12-05.md) · [CLI/hợp đồng](ingestion-runbook.md).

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

Để kiểm tra lake hiện tại, dùng `audit` với mount `$ingestionLake` chỉ đọc, sau đó [build bốn view Bronze](bronze-implementation-guide.md#build-trên-lake-đã-lưu).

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

`project_warehouse` MCP reader chỉ có Serving nên không dùng để vượt quyền đọc State. Kiểm State ở đây qua runtime owner guard trong phạm vi nghiệm thu đã yêu cầu. Để đọc lake nghiệm thu bằng DuckDB, dùng [hướng dẫn Bronze](bronze-implementation-guide.md). Ingestion hiện chạy thủ công qua CLI.

### Profile streaming và RAM

Khi bật toàn bộ Airflow, baseline theo policy là 7424/8192 MiB, đã tính pool task và headroom. Redpanda một mình dùng hết 768 MiB còn lại. Kiểm tra cả các service tùy chọn của project khác trước khi bật. Lệnh dưới đây chuyển từ UI của Crypto sang broker và giữ nguyên dữ liệu topic sau khi dừng.

```powershell
docker compose --profile ui stop ui
docker compose --profile streaming up -d --wait redpanda
./infra/topics.ps1
docker compose --profile streaming stop redpanda
```

Để dừng riêng UI, dùng `docker compose --profile ui stop ui`. Thực hiện dừng shared services theo quy trình drain trong platform. Các DAG nghiệp vụ hourly/daily, producer, detector và bảng Gold nằm ở giai đoạn triển khai pipeline tiếp theo.
