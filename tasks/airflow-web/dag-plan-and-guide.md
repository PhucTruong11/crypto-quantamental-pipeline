# Kế hoạch hoàn thiện DAG & Cẩm nang giải thích Airflow (chi tiết)

[Lộ trình tổng thể](../roadmap.md) · [Kế hoạch Airflow & Web](plan.md) · [Checklist](todo.md) · [Code mẫu 4 DAG](airflow-example.md)

Tài liệu này gom hai phần để bạn dùng trực tiếp khi hoàn thiện 4 DAG nghiệp vụ:
1. **Giải thích chi tiết cách Airflow và một file DAG vận hành** (gắn thẳng với hạ tầng `airflow-platform` và project Crypto & DeFi).
2. **Bản thiết kế & kế hoạch từng bước cho 4 DAG + `.airflowignore` + `_crypto_quant_common.py`** (kèm kiểm tra cần chạy trước khi unpause).

---

## Phần 1 · Hiểu rõ các thành phần trong Airflow và DAG

### 1.1 Kiến trúc 4 dịch vụ lõi của `airflow-platform`

Trên máy này, Airflow chạy độc lập trong repo `D:/Dev/Project/airflow-platform` (dùng chung với LapLapTech), còn code nghiệp vụ nằm hoàn toàn trong image `crypto-quant-runtime:local-v1` của project này.

```mermaid
flowchart TB
    subgraph AF["Shared Airflow Platform (airflow-platform)"]
        DP["DAG Processor<br/>Đọc file .py trong infra/dags/"]
        SC["Scheduler<br/>Canh lịch cron + kiểm slot Pool"]
        EX["LocalExecutor<br/>Gọi Docker Engine qua BudgetDockerOperator"]
        UI["API Server / Web UI<br/>127.0.0.1:8080"]
        META[("PostgreSQL<br/>airflow_meta")]
        RES["resources.json<br/>Trần RAM/CPU/Pool"]
    end

    subgraph RUN["Container Crypto chạy theo từng task (tự xóa sau khi xong)"]
        C1["crypto-quant-runtime:local-v1<br/>CLI ingest / audit / dbt / load"]
    end

    subgraph DATA["Dữ liệu riêng của Crypto"]
        LK[("Local Lake<br/>Raw + Bronze Parquet")]
        DK[("DuckDB<br/>Silver + Gold + Ops")]
        PG[("PostgreSQL crypto_quant_dev<br/>state + serving")]
    end

    DP -->|Ghi cấu trúc DAG| META
    SC <-->|Đọc/ghi trạng thái Run| META
    SC -->|Kiểm slot RAM| RES
    SC -->|Giao Task Instance| EX
    EX -->|Tạo container có cap RAM/CPU/PID| C1
    UI <--> META
    C1 --> LK
    C1 --> DK
    C1 --> PG
```

| Dịch vụ | Làm gì trong thực tế? | Lưu ý quan trọng |
|---|---|---|
| **DAG Processor** | Định kỳ quét thư mục `infra/dags/` (được mount read-only vào `/opt/airflow/dags/crypto_quant`) để dựng đồ thị task. | **Không viết gọi API hay query SQL ở cấp top-level file DAG**, vì DAG Processor chạy đi chạy lại mỗi 30 giây. File phụ không chứa DAG đặt tên `_*.py` và liệt kê trong `.airflowignore`. |
| **Scheduler** | "Người bấm giờ": kiểm tra đến hạn cron chưa, task cha đã `SUCCESS` chưa, `platform_memory` pool còn đủ slot RAM chưa rồi mới giao việc. | Scheduler giữ **tắt** khi bạn chạy CLI thủ công để tránh tranh khóa ghi. |
| **Executor** (`LocalExecutor`) | Tiến trình trực tiếp gọi `BudgetDockerOperator` → gửi yêu cầu tới `docker.sock` tạo container `crypto-quant-runtime:local-v1`, theo dõi exit code (`0` = xanh, khác `0` = đỏ), xong tự xóa container (`auto_remove="force"`). | Airflow **không** cài `duckdb`, `dbt` hay thư viện crypto trong image Airflow; mọi thứ chạy cô lập trong image của project. |
| **API Server (UI) & `airflow_meta`** | Giao diện web `127.0.0.1:8080` để xem đồ thị, log, Pause/Unpause, Trigger tay. `airflow_meta` chỉ lưu metadata Airflow. | Tuyệt đối không cho Dashboard hay code nghiệp vụ đọc `airflow_meta`. |

---

### 1.2 Bốn khái niệm cốt lõi (tránh nhầm khi debug)

| Khái niệm | Ví dụ trong project | Trả lời câu hỏi gì? |
|---|---|---|
| **DAG** (*Directed Acyclic Graph*) | `crypto_quant_batch_hourly` | **Bản thiết kế** quy trình: gồm những bước nào, bước nào chạy trước/sau, lịch chạy mấy giờ? |
| **DAG Run** | Lượt chạy `scheduled__2026-12-25T04:05:00+00:00` | **Một lần thực thi cụ thể** của cả DAG ứng với một mốc thời gian (hoặc một lần bấm Trigger tay). |
| **Task** | `ingest_hourly`, `audit_bronze`, `dbt_hourly` | **Một nút công việc** cố định trên bản thiết kế DAG. |
| **Task Instance (TI)** | `ingest_hourly` của lượt `04:05 UTC` (lần thử `try 1`, `try 2`) | **Lần chạy cụ thể của 1 task trong 1 DAG Run**, gắn với log, exit code và số lần retry riêng. |

---

### 1.3 Giải thích từng dòng cấu hình trong một file DAG Python

| Thành phần trong code | Ý nghĩa & tác dụng thực tế | Giá trị chuẩn trong project này |
|---|---|---|
| `dag_id` | Tên định danh duy nhất trên toàn platform (chung với LapLapTech). | Bắt buộc có prefix `crypto_quant_` (ví dụ `crypto_quant_batch_hourly`). |
| `schedule` + `CronDataIntervalTimetable` | Quyết định lịch chạy và **khoảng dữ liệu** (`data_interval_start` → `data_interval_end`). Airflow 3 mặc định dùng trigger timetable, nên cần khai báo rõ `CronDataIntervalTimetable(..., timezone="UTC")` để `data_interval_end` luôn cố định theo UTC. | `5 * * * *` (hourly), `15 0 * * *` (daily), `30 * * * *` (watchdog), `0 2 * * *` (maintenance). |
| `start_date` | Mốc bắt đầu hiệu lực của lịch (dùng `pendulum.datetime(..., tz="UTC")`). Tự nó không tạo run cũ nếu `catchup=False`. | `pendulum.datetime(2026, 1, 1, tz="UTC")`. |
| `is_paused_upon_creation=True` | Khi DAG mới xuất hiện lần đầu trên Airflow, nó tự ở trạng thái **Paused** (không chạy ngay khi chưa kiểm). | Luôn `True` với mọi DAG mới. |
| `catchup=False` | Không tự tạo hàng trăm lượt chạy bù cho các ngày trong quá khứ từ `start_date`. Việc lấy bù nến đã do `watermark` trong PostgreSQL + CLI `backfill` xử lý an toàn hơn. | Luôn `False` (đặc biệt với `daily` vì DefiLlama chỉ chụp được trạng thái hiện tại, catchup quá khứ sẽ sai nghĩa). |
| `max_active_runs=1` & `max_active_tasks=1` | Chặn 2 lượt của **cùng 1 DAG** chạy chồng lên nhau và chỉ chạy tuần tự 1 task/lúc trong DAG đó. | `1` và `1` (lưu ý: vẫn cần writer lock ở `batch_runner` vì 2 DAG **khác nhau** như `hourly` và `daily` có thể chạy gần nhau). |
| `BudgetDockerOperator` | Operator tùy biến của `airflow-platform` kế thừa `DockerOperator`. Tự đọc `resources.json` theo `(resource_project, resource_stage)` để ép cứng RAM, CPU (CFS quota), swap = 0, PID = 256 và gán `pool` / `pool_slots`. | Không truyền tay `mem_limit`, `cpus`, `pool`, `pool_slots` vào DAG — nếu truyền sẽ bị từ chối. |
| `pool="platform_memory"` & `pool_slots` | Cơ chế chia sẻ RAM dùng chung với LapLapTech: tổng pool `4 slot × 512 MiB = 2.048 MiB`. Task đăng ký `1024 MiB` sẽ tự lấy `2 slot`. Hết slot thì task mới đứng đợi (`queued`), không gây tràn RAM (OOM) cho máy 8 GiB. | Do `BudgetDockerOperator` tự gán từ `resources.json`. |
| `mounts` (`rw` / `ro` / `backup`) | Gắn thư mục từ máy host vào container (đường dẫn host lấy qua biến `CRYPTO_QUANT_HOST_ROOT`). Tách cứng quyền: batch có `owner.env` + `rw`; watchdog chỉ có `reader.env` + `ro`; maintenance chỉ ghi `/data/backups`. | Quản lý tập trung qua `mode="rw" \| "ro" \| "backup"` trong [_crypto_quant_common.py](../../infra/dags/_crypto_quant_common.py). |
| `network_mode` | Chọn mạng Docker cho container: `laplaptech-lab` (nối được PostgreSQL `warehouse-laplaptech:5432` và Internet API) hoặc `none` (cắt mạng hoàn toàn cho bước chỉ đọc file cục bộ như `audit_bronze`, `dbt build`, `maintenance`). | Dùng `none` bất cứ khi nào task không cần gọi API hay PostgreSQL. |
| `environment` (`TZ`, `DUCKDB_PATH`, `DBT_*`) | Truyền biến môi trường vào container. Platform dùng `Asia/Ho_Chi_Minh`, nên bắt buộc ép `TZ="UTC"` cho container Crypto; đặt `DBT_TARGET_PATH=/tmp/target`, `DBT_LOG_PATH=/tmp/logs` vì `/app/dbt` trong image thuộc quyền `root` còn container chạy user `quant` (uid `10001`). | Luôn khai báo đủ 4 biến trong helper chung. |
| `log_opts_max_size="10m"`, `log_opts_max_file="3"` | Giới hạn kích thước log container Docker (tối đa 30 MB/container) để tránh đầy ổ đĩa — đây là điều kiện bắt buộc của `ONBOARDING.md`. | Khai báo cố định trong `_crypto_quant_common.py`. |
| `op.template_ext = ()` | Mặc định `DockerOperator` coi các chuỗi kết thúc bằng `.env`, `.sh`, `.bash` trong `mounts`/`command` là file Jinja cần đọc → gây lỗi `TemplateNotFound: /run/crypto/settings.env`. Gán `()` để tắt đọc file template cho đường dẫn. | Luôn đặt sau khi khởi tạo `BudgetDockerOperator`. |
| `do_xcom_push=False` | Tắt đẩy stdout của container vào bảng XCom trong `airflow_meta`. Dữ liệu lớn đi qua Parquet / DuckDB / PostgreSQL; Airflow chỉ theo dõi trạng thái và log. | Luôn `False`. |
| `retries` & `retry_delay` | Tự thử lại khi gặp lỗi tạm thời (mạng/HTTP 429). **Chỉ bật retry (`retries=2`) cho task gọi API**, còn `audit_bronze` để `retries=0` vì lỗi dữ liệu chạy lại ngay cũng vẫn lỗi. | `retries=2, retry_delay=timedelta(minutes=2)` cho ingest; `0` cho audit/check. |
| Toán tử `>>` | Khai báo cạnh phụ thuộc giữa các task (`A >> B >> C`). Nếu `A` lỗi (`FAILED`), Airflow tự đánh dấu `B`, `C` là `UPSTREAM_FAILED` và dừng dây chuyền ngay, bảo vệ dữ liệu đích. | Nối tuyến tính từ nguồn → kiểm tra → transform → công bố. |
| Jinja `{{ data_interval_end... }}` | Cố định **cutoff UTC** của lượt chạy (làm tròn xuống đầu giờ cho hourly, đầu ngày cho daily). Khi retry sau 1 tiếng, giá trị này **không đổi**, giúp chạy lại hoàn toàn tất định (idempotent). | `HOURLY_CUTOFF`, `DAILY_CUTOFF` trong `_crypto_quant_common.py`. |

---

## Phần 2 · Bản đồ 5 file trong `infra/dags/` (trạng thái hiện tại & mục tiêu)

| File trong `infra/dags/` | Trạng thái | Stage `resources.json` | Quyền mount (`mode`) | Chuỗi task (`>>`) |
|---|---|---|---|---|
| [.airflowignore](../../infra/dags/.airflowignore) | Đã có | — | — | Bỏ qua `^_.*\.py$` để parser không quét helper. |
| [_crypto_quant_common.py](../../infra/dags/_crypto_quant_common.py) | Đã có | — | `rw` / `ro` / `backup` | Hàm `docker_task()`, `HOURLY_CUTOFF`, `DAILY_CUTOFF`, chuẩn `log_opts` + `TZ=UTC` + `template_ext=()`. |
| [crypto_quant_platform_check.py](../../infra/dags/crypto_quant_platform_check.py) | Đã kiểm chứng | `check` *(đã đăng ký)* | `owner.env` + lake/duckdb | `verify_runtime` (`schedule=None`, kiểm hạ tầng). |
| [crypto_quant_batch_hourly.py](../../infra/dags/crypto_quant_batch_hourly.py) | Đã có khung | `ingest`, `dbt`, `publish` *(chưa đăng ký)* | `rw` + `ro` cho audit | `ingest_hourly >> audit_bronze >> freshness_hourly >> dbt_hourly >> publish_hourly` |
| [crypto_quant_batch_daily.py](../../infra/dags/crypto_quant_batch_daily.py) | File trống (`0` byte) | `ingest`, `dbt`, `publish` *(chưa đăng ký)* | `rw` + `ro` cho audit | `import_pending_defi >> ingest_daily >> audit_bronze >> freshness_daily >> dbt_daily >> publish_daily` |
| [crypto_quant_watchdog.py](../../infra/dags/crypto_quant_watchdog.py) | File trống (`0` byte) | `ops` *(chưa đăng ký)* | **`ro` (`reader.env`)** | `check_pipeline_health` (đọc `main_ops.ops_quality_summary`, `ops_symbol_freshness`, `main_audit`, tuổi release Serving). |
| [crypto_quant_maintenance.py](../../infra/dags/crypto_quant_maintenance.py) | File trống (`0` byte) | `ops` *(chưa đăng ký)* | **`backup` (lake RO)** | `verify_storage_and_backup` (`timeout=4 phút` để nhường khóa trước lượt `02:05 UTC`). |

**Lưu ý 2 lớp freshness trong DAG:**
- **Lớp A (`freshness_hourly` / `freshness_daily`)**: chạy `dbt source freshness --select source:lake_bronze.binance_ohlcv_1h` (cho hourly) hoặc `dbt source freshness` (cho daily) ngay sau `audit_bronze` để chặn sớm nếu cả nguồn đứng.
- **Lớp B (`ops_symbol_freshness` + `ops_quality_summary` + `assert_no_stale_active_symbols`)**: tự động chạy trong `dbt_daily` (`--select +tag:daily tag:ops`), phủ đủ 4 dataset (`50 + 50 + 47 + 39 = 186` series cấu hình + `14` `NOT_CONFIGURED` = `200` dòng) và lưu mọi mã stale vào `main_audit.assert_no_stale_active_symbols`.

---

## Phần 3 · Kế hoạch hoàn thiện từng bước cho ngày mai

### Bước 1 · Chốt phần còn lại của Chặng 1 (CI & DuckDB local) — ~1–2 giờ
- [ ] Rebuild `.local/duckdb/crypto_quant_gold.duckdb` trên lake 24/12 để cập nhật đủ `main_ops.ops_symbol_freshness` (200 dòng, 4 nguồn) và `main_ops.ops_quality_summary` (1 dòng).
- [ ] Viết integration test offline `tests/integration/test_dbt_silver.py` và `tests/integration/test_dbt_gold_and_freshness.py` (có fixture giả lập **1 mã Silent Stale** để chứng minh `assert_no_stale_active_symbols` bắt đúng đích danh mã đó) + `scripts/check_idempotency.py`.
- [ ] Chạy full `ruff check .` và `pytest -q` xanh 100%, commit Chặng 1 trên nhánh riêng `dev-ops-freshness`.

### Bước 2 · Chọn 1 trong 2 hướng cho ngày mai tùy mục tiêu
- **Hướng A — Chuẩn sản xuất (khuyên dùng theo [roadmap.md](../roadmap.md)):** làm xong **Chặng 2 (`sql/serving/` + `src/load/cli.py` WAP)** trước rồi mới điền đủ 4 file DAG để nối một mạch tới PostgreSQL `serving` + Dashboard.
- **Hướng B — Chạy thử luồng Airflow sớm (chưa cần `src/load/cli.py`):** tạm bỏ task `publish_*` trong `batch_hourly` / `batch_daily` (chỉ chạy `ingest >> audit >> freshness >> dbt`), vẫn giữ `is_paused_upon_creation=True` để kiểm thử import + chạy tay 1 lượt trên bản sao lake trước.

### Bước 3 · Đăng ký tài nguyên & điền code 4 DAG (Chặng 3)
1. **Đăng ký stage trên `D:/Dev/Project/airflow-platform/resources.json`** *(khi platform đã drain)*:
   ```json
   "crypto_quant": {
     "dbt_threads": 1,
     "services": {},
     "tasks": {
       "check":   {"memory_mib": 1024, "cpus": 1},
       "ingest":  {"memory_mib": 1024, "cpus": 1},
       "dbt":     {"memory_mib": 1024, "cpus": 1},
       "publish": {"memory_mib": 1024, "cpus": 1},
       "ops":     {"memory_mib": 512,  "cpus": 0.5}
     }
   }
   ```
   Sau đó chạy `.\Configure-Resources.ps1 -CheckOnly` và `python .\check_resources.py` tại `airflow-platform` để xác nhận không vượt trần 8.192 MiB RAM.
2. **Điền 3 file DAG còn trống** (`crypto_quant_batch_daily.py`, `crypto_quant_watchdog.py`, `crypto_quant_maintenance.py`) theo mẫu ở [airflow-example.md](airflow-example.md) và cập nhật thêm task `dbt source freshness` cho `hourly` & `daily`.
3. **Kiểm chứng 3 vòng trước khi unpause:**
   - **Vòng 1 (Host offline):** `ruff check infra/dags`, `python -m compileall -q infra/dags`, test import giả lập xác nhận đủ 5 DAG, `paused=True`, `log_opts`, `TZ=UTC`, `template_ext=()`.
   - **Vòng 2 (Airflow DAG Processor):** kiểm tra `airflow dags list-import-errors` trả rỗng (`0` lỗi), `airflow dags list` thấy đủ 5 DAG `crypto_quant_*` đều đang `paused`.
   - **Vòng 3 (Chạy tay có kiểm soát trên bản sao lake):** `dags test` 1 lượt `hourly` rồi 1 lượt `daily`, kiểm tra cgroup (`1024 MiB / 1 CPU / 256 PID`), kiểm tra `main_ops` & `main_audit`, xác nhận không ảnh hưởng các DAG của LapLapTech.

**Điểm dừng an toàn:** Không unpause lịch cron tự động nếu còn bất kỳ lỗi import nào, thiếu stage trong `resources.json`, chưa test lỗi giữa chừng (retry + giữ bản Serving cũ), hoặc chưa kiểm tra RAM khi chạy song song với LapLapTech.
