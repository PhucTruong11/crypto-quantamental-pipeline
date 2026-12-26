# Airflow mẫu · từ cutoff đến danh sách model dbt

[Kế hoạch](plan.md) · [Checklist](todo.md) · [DAG kiểm tra hiện có](../../infra/dags/crypto_quant_platform_check.py)

**Mục tiêu học** — Theo dõi một lượt xử lý từ tham số trên Airflow tới lệnh trong container. Ví dụ chỉ nằm trong tài liệu, bên ngoài thư mục nạp DAG. Không cần bật scheduler để đọc hay kiểm tra cú pháp.

## 1. Đọc theo thứ tự nào?

| Bước | Task trong mẫu | Khi triển khai nghiệp vụ |
|---|---|---|
| 1 | `preview_window` kiểm tra mốc UTC, in tên job và nến cuối đã đóng | Cố định cutoff và phiên bản danh mục, thực thi ingestion có khóa |
| 2 | `audit_bronze` đọc bản sao Bronze, kiểm trùng khóa và sai partition | Kiểm thêm độ phủ từng mã theo ngày niêm yết, độ mới và trạng thái nguồn |
| 3 | `list_dbt_nodes` liệt kê node được chọn và tổ tiên | Build trên catalog riêng, so manifest và kết quả test |
| 4 | Dừng tại đây | Kiểm Gold, công bố release vào Serving, cập nhật trạng thái |

Ví dụ nhập `hourly` và `2026-12-24T04:00:00Z`. BTC có nến cuối mở lúc **03:00 UTC**, đóng lúc **04:00 UTC**. Nến mở lúc 04:00 còn nằm ngoài cửa sổ. Nếu retry lúc 05:10, giữ nguyên cutoff. Đổi sang `daily` và `2026-12-24T00:00:00Z` thì nến ngày cuối là **23/12 UTC**.

## 2. DAG kiểm tra thủ công

Mẫu cho Airflow 3 của platform. Cần image Crypto, module `budget_docker` và biến `CRYPTO_QUANT_HOST_ROOT` như [overlay](../../infra/platform.overlay.yaml). Đầu vào dự kiến là **bản sao cố định** tại `.local/airflow-demo/bronze/` chứa bốn thư mục dataset và các file `dt=.../part-0.parquet`. Không tự tạo hoặc ghi vào lake đang dùng.

```python
import os
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param
from budget_docker import BudgetDockerOperator
from docker.types import Mount

ROOT = os.environ["CRYPTO_QUANT_HOST_ROOT"]
JOB = "{{ params.job }}"
CUTOFF = "{{ params.cutoff_utc }}"

# Chạy trong container. Tham số đi qua argv, không ghép vào mã Python.
PREVIEW = """
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

job, raw, folder = sys.argv[1:]
step = {"hourly": timedelta(hours=1), "daily": timedelta(days=1)}[job]
try:
    end = datetime.strptime(raw, "%Y-%m-%dT%H:00:00Z").replace(tzinfo=UTC)
except ValueError as exc:
    raise SystemExit(f"Invalid UTC cutoff: {raw}") from exc
if end > datetime.now(UTC) or (job == "daily" and end.hour != 0):
    raise SystemExit("Invalid UTC cutoff")
print(job, "last_open", (end - step).isoformat(), "cutoff", end.isoformat())
for name in ("binance_ohlcv_1h", "binance_ohlcv_1d", "okx_ohlcv_1d", "defillama_daily"):
    if not any((Path(folder) / name).glob("dt=*/part-0.parquet")):
        raise SystemExit(f"Missing Bronze dataset: {name}")
"""

with DAG(
    dag_id="crypto_quant_preview",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "job": Param("hourly", type="string", enum=["hourly", "daily"]),
        "cutoff_utc": Param(
            "2026-12-24T04:00:00Z",
            type="string",
            pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00:00Z$",
        ),
    },
    tags=["crypto_quant", "preview"],
) as dag:
    def check(task_id, command, *, read_bronze=False):
        mounts = []
        if read_bronze:
            mounts.append(Mount("/data/lake/bronze", f"{ROOT}/.local/airflow-demo/bronze",
                                type="bind", read_only=True))
        op = BudgetDockerOperator(
            task_id=task_id,
            resource_project="crypto_quant",
            resource_stage="check",
            image="crypto-quant-runtime:local-v1",
            docker_url="unix://var/run/docker.sock",
            api_version="auto",
            network_mode="none",
            command=command,
            mounts=mounts,
            mount_tmp_dir=False,
            environment={"TZ": "UTC", "DUCKDB_PATH": ":memory:",
                         "DBT_TARGET_PATH": "/tmp/target", "DBT_LOG_PATH": "/tmp/logs"},
            execution_timeout=timedelta(minutes=5),
            retries=0,
            auto_remove="force",
            do_xcom_push=False,
            log_opts_max_size="10m",
            log_opts_max_file="3",
        )
        # Tránh Jinja đọc nhầm đường dẫn bind mount (.env/.sh) làm file template khi mở rộng sang DAG thật.
        op.template_ext = ()
        return op

    preview = check("preview_window", [
        "python", "-c", PREVIEW, JOB, CUTOFF, "/data/lake/bronze",
    ], read_bronze=True)

    audit = check("audit_bronze", [
        "python", "-m", "src.ingestion.cli", "audit", "--lake-uri", "file:///data/lake",
    ], read_bronze=True)

    nodes = check("list_dbt_nodes", [
        "dbt", "ls", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
        "--target", "dev", "--select", "+tag:" + JOB, "--output", "name",
        "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + CUTOFF + '"}',
    ])

    preview >> audit >> nodes
```

### Giải thích theo luồng BTC

1. **Khi đọc file**, Airflow dựng ba task và hai cạnh. [Param](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/params.html) giới hạn loại job và định dạng giờ. `schedule=None` dành cho chạy thủ công. `is_paused_upon_creation=True` áp dụng lúc tạo lần đầu.
2. **Khi bắt đầu task**, Jinja thay `{{ params.job }}` và `{{ params.cutoff_utc }}` trong [command của DockerOperator](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/_api/airflow/providers/docker/operators/docker/index.html). Hàm `check` tạo từng container, còn platform áp ngân sách theo registry. Container không nhận thông tin đăng nhập, không nối mạng và chỉ hai task đầu được đọc bản sao.
3. **Khi audit**, [CLI](../../src/ingestion/cli.py) gọi [audit_lake](../../src/ingestion/audit.py) trên **toàn bộ bản sao**, kể cả khi chọn hourly. Khóa nến là `symbol, venue, interval, bar_ts`. Khóa DeFi Bronze là `symbol, snapshot_dt`. Thiếu hẳn một thư mục sẽ bị chặn từ preview. Sai khóa hoặc sai ngày partition khiến bước audit trả lỗi. Khi task trước lỗi, bước sau không chạy.
4. **Khi liệt kê dbt**, dấu `+` trước tag chọn thêm upstream. [dbt ls](https://docs.getdbt.com/reference/commands/list) cho biết tập node được chọn. `as_of_utc` đi vào [macro thời gian](../../dbt/macros/reference_utc.sql). Chưa thực thi SQL nên kết quả chưa chứng minh đủ 50 mã hoặc đúng cutoff. Cả ba task đều không thay watermark.

## 3. Khung mẫu cho 4 file DAG vận hành (`infra/dags/crypto_quant_*.py`)

Các đoạn dưới đây là **khung thiết kế cho Chặng 3** trong [lộ trình](../roadmap.md#chặng-3--điều-phối-4-airflow-dags-trên-shared-platform). **Chưa chép vào `infra/dags/`** khi chưa xong Chặng 1–2 (`dbt/models/ops/`, `src/load/`) và chưa đăng ký các stage ngân sách (`ingest`, `dbt`, `publish`, `ops`) trong `resources.json` của `airflow-platform` (hiện platform mới đăng ký stage `check`).

### 3.0 Helper dùng chung (`_crypto_quant_common.py`)

Tách cấu hình lặp (`BudgetDockerOperator`, `log_opts`, `TZ=UTC`, `template_ext=()`) ra 1 module phụ có tiền tố `_` (hoặc thêm `.airflowignore`) để Airflow DAG parser không quét nhầm thành DAG, đồng thời khóa tách biệt quyền mount giữa 3 chế độ `rw`, `ro` và `backup`.

```python
import os
from datetime import timedelta

from budget_docker import BudgetDockerOperator
from docker.types import Mount

ROOT = os.environ["CRYPTO_QUANT_HOST_ROOT"]
LAKE_HOST = f"{ROOT}/.local/phase1a/2026-12-05/lake"
DUCKDB_HOST = f"{ROOT}/.local/duckdb"
IMAGE = "crypto-quant-runtime:local-v1"
LAKE_URI = "file:///data/lake"
STATE_PREFIX = "p1a50_"

HOURLY_CUTOFF = "{{ data_interval_end.in_timezone('UTC').start_of('hour').to_iso8601_string() }}"
DAILY_CUTOFF = "{{ data_interval_end.in_timezone('UTC').start_of('day').to_iso8601_string() }}"


def docker_task(
    task_id,
    stage,
    command,
    *,
    mode="rw",
    network="laplaptech-lab",
    timeout_minutes=10,
    retries=0,
):
    """Tạo BudgetDockerOperator theo chuẩn platform; mode = rw | ro | backup."""
    mounts = [Mount("/run/crypto/settings.env", f"{ROOT}/.env", type="bind", read_only=True)]
    if mode == "rw":
        mounts += [
            Mount("/run/crypto/owner.env", f"{ROOT}/.local/owner.env", type="bind", read_only=True),
            Mount("/data/lake", LAKE_HOST, type="bind"),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind"),
        ]
    elif mode == "ro":
        mounts += [
            Mount("/run/crypto/reader.env", f"{ROOT}/.local/reader.env", type="bind", read_only=True),
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind", read_only=True),
        ]
    elif mode == "backup":
        mounts += [
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind", read_only=True),
            Mount("/data/backups", f"{ROOT}/.local/backups", type="bind"),
        ]
    else:
        raise ValueError(f"Unsupported mount mode: {mode}")

    op = BudgetDockerOperator(
        task_id=task_id,
        resource_project="crypto_quant",
        resource_stage=stage,
        image=IMAGE,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=network,
        command=command,
        mounts=mounts,
        mount_tmp_dir=False,
        environment={
            "TZ": "UTC",
            "DUCKDB_PATH": "/data/duckdb/crypto_quant_gold.duckdb",
            "DBT_TARGET_PATH": "/tmp/target",
            "DBT_LOG_PATH": "/tmp/logs",
        },
        execution_timeout=timedelta(minutes=timeout_minutes),
        retries=retries,
        retry_delay=timedelta(minutes=2),
        auto_remove="force",
        do_xcom_push=False,
        log_opts_max_size="10m",
        log_opts_max_file="3",
    )
    op.template_ext = ()
    return op
```

### 3.1 Mẫu `crypto_quant_batch_hourly.py` (`5 * * * *` UTC)

Lấy nến Binance `1h` đến đầu giờ UTC → kiểm Bronze → dựng nhánh dbt giờ (`asset_baseline_7d`) → công bố giờ sang Serving.

```python
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from _crypto_quant_common import HOURLY_CUTOFF, LAKE_URI, STATE_PREFIX, docker_task

with DAG(
    dag_id="crypto_quant_batch_hourly",
    schedule=CronDataIntervalTimetable("5 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto_quant", "hourly"],
) as dag:
    ingest = docker_task(
        "ingest_hourly", "ingest",
        ["python", "-m", "src.ingestion.cli", "hourly",
         "--to", HOURLY_CUTOFF, "--lake-uri", LAKE_URI, "--state-table-prefix", STATE_PREFIX],
        mode="rw", retries=2,
    )
    audit = docker_task(
        "audit_bronze", "dbt",
        ["python", "-m", "src.ingestion.cli", "audit", "--lake-uri", LAKE_URI],
        mode="ro", network="none",
    )
    freshness = docker_task(
        "freshness_hourly", "dbt",
        ["dbt", "source", "freshness", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
         "--target", "dev", "--select", "source:lake_bronze.binance_ohlcv_1h",
         "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + HOURLY_CUTOFF + '"}'],
        mode="ro", network="none",
    )
    dbt_hourly = docker_task(
        "dbt_hourly", "dbt",
        ["dbt", "build", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
         "--target", "dev", "--select", "+tag:hourly",
         "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + HOURLY_CUTOFF + '"}'],
        mode="rw", network="none",
    )
    # [Dự kiến Chặng 2] Xuất fact_price_1h, feature_orderflow_1h, asset_baseline_7d theo release_id
    publish = docker_task(
        "publish_hourly", "publish",
        ["python", "-m", "src.load.cli", "publish", "--scope", "hourly", "--as-of", HOURLY_CUTOFF],
        mode="rw",
    )

    ingest >> audit >> freshness >> dbt_hourly >> publish
```

### 3.2 Mẫu `crypto_quant_batch_daily.py` (`15 0 * * *` UTC)

Nhập các snapshot DefiLlama đang chờ (nếu có) → lấy nến ngày Binance/OKX và snapshot DeFi hôm nay → kiểm Bronze → dựng dbt ngày + Ops → công bố ngày sang Serving.

```python
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from _crypto_quant_common import DAILY_CUTOFF, LAKE_URI, STATE_PREFIX, docker_task

with DAG(
    dag_id="crypto_quant_batch_daily",
    schedule=CronDataIntervalTimetable("15 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto_quant", "daily"],
) as dag:
    import_pending = docker_task(
        "import_pending_defi", "ingest",
        ["python", "-m", "src.ingestion.defillama_snapshot", "import-pending",
         "--lake-uri", LAKE_URI, "--state-table-prefix", STATE_PREFIX],
        mode="rw", network="laplaptech-lab",
    )
    ingest = docker_task(
        "ingest_daily", "ingest",
        ["python", "-m", "src.ingestion.cli", "daily",
         "--to", DAILY_CUTOFF, "--lake-uri", LAKE_URI, "--state-table-prefix", STATE_PREFIX],
        mode="rw", retries=2,
    )
    audit = docker_task(
        "audit_bronze", "dbt",
        ["python", "-m", "src.ingestion.cli", "audit", "--lake-uri", LAKE_URI],
        mode="ro", network="none",
    )
    freshness = docker_task(
        "freshness_daily", "dbt",
        ["dbt", "source", "freshness", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
         "--target", "dev",
         "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + DAILY_CUTOFF + '"}'],
        mode="ro", network="none",
    )
    dbt_daily = docker_task(
        "dbt_daily", "dbt",
        ["dbt", "build", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
         "--target", "dev", "--select", "+tag:daily", "tag:ops",
         "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + DAILY_CUTOFF + '"}'],
        mode="rw", network="none", timeout_minutes=15,
    )
    # [Dự kiến Chặng 2] Công bố screener_score, insight_sector, ops_* trong 1 transaction WAP
    publish = docker_task(
        "publish_daily", "publish",
        ["python", "-m", "src.load.cli", "publish", "--scope", "daily", "--as-of", DAILY_CUTOFF],
        mode="rw",
    )

    import_pending >> ingest >> audit >> freshness >> dbt_daily >> publish
```

### 3.3 Mẫu `crypto_quant_watchdog.py` (`30 * * * *` UTC · chỉ đọc)

Chạy độc lập với 2 DAG batch, **chỉ gắn `reader.env` và mount read-only**, không bao giờ tự sửa watermark hay ghi Bronze/Gold.

```python
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from _crypto_quant_common import docker_task

with DAG(
    dag_id="crypto_quant_watchdog",
    schedule=CronDataIntervalTimetable("30 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto_quant", "ops"],
) as dag:
    # [Dự kiến Chặng 1–2] Đọc ops_symbol_freshness, main_audit và tuổi release Serving
    docker_task(
        "check_pipeline_health", "ops",
        ["python", "-m", "src.ops.watchdog", "--max-lag-hours", "3"],
        mode="ro", timeout_minutes=5,
    )
```

### 3.4 Mẫu `crypto_quant_maintenance.py` (`0 2 * * *` UTC · backup & kiểm tra khôi phục)

Đọc lake và DuckDB ở chế độ **read-only**, chỉ ghi bản sao vào `/data/backups` riêng của Crypto; không đụng `airflow_meta` và nhường khóa trước lượt `02:05 UTC`.

```python
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from _crypto_quant_common import docker_task

with DAG(
    dag_id="crypto_quant_maintenance",
    schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto_quant", "maintenance"],
) as dag:
    # [Dự kiến Chặng 3] Đo dung lượng, sao lưu bản sao + kiểm SHA-256 restore (tối đa 4 phút trước lượt 02:05)
    docker_task(
        "verify_storage_and_backup", "ops",
        ["python", "-m", "src.ops.maintenance", "--backup-dir", "/data/backups", "--verify-restore"],
        mode="backup", network="none", timeout_minutes=4,
    )
```

- **Hourly** · `5 * * * *` UTC. 04:05 → cutoff 04:00 → [batch runner](../../src/ingestion/batch_runner.py) đọc watermark và lookback 3 giờ → [provider](../../src/providers/market.py) → Raw → Bronze → commit mốc → dbt giờ → kiểm baseline → release giờ.
- **Daily** · `15 0 * * *` UTC. 00:15 ngày D → nến đến hết D−1 với lookback 5 ngày. CLI daily còn lấy DefiLlama theo ngày nhận thực. `--to` chỉ giới hạn nến. Retry qua ngày cần tách snapshot và nến, dùng snapshot lưu sẵn nếu có. Không dùng lệnh daily này để khôi phục snapshot lịch sử.
- **Thời gian** · Phải dùng [CronDataIntervalTimetable](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) để `data_interval_end` luôn xác định. Với lượt chạy tay (Airflow 3 có thể để `data_interval_end=None`), dùng cutoff tường minh qua `Param` như Mục 2. Giờ nến và thời điểm nhận dữ liệu là hai trường khác nhau.
- **Quản lý lỗi** · Đã ghi Bronze mà dbt lỗi thì chạy lại nhánh transform từ đầu vào đã cố định. Đã ghi staging mà publish lỗi thì giữ bản Serving trước. Nếu đổi đầu vào, tạo lượt mới và kiểm lại các bước phụ thuộc. Watchdog đọc trạng thái, maintenance kiểm backup theo [lịch riêng](plan.md).

## 4. Ca kiểm tra trước khi đưa DAG vào platform

| Đầu vào hoặc lỗi giả lập | Kỳ vọng |
|---|---|
| Hourly 04:00 UTC, retry cùng tham số | Cả hai lần in last_open 03:00 UTC |
| Daily 00:00 UTC ngày 24/12 | Last_open 00:00 UTC ngày 23/12 |
| Daily 04:00, ngày 31/02, giờ tương lai | Chặn tại preview |
| Thiếu thư mục OKX hoặc DeFi | Chặn trước audit, ghi rõ dataset |
| Hai dòng trùng khóa hoặc sai partition | Audit lỗi, không chạy dbt ls |
| Đủ dữ liệu mẫu, chọn hourly rồi daily | Hai tập node đúng theo graph, có upstream. Kiểm riêng tên model Gold mong đợi |
| Kiểm trong image Airflow sau khi được phép | Không lỗi import, đúng ba task và hai cạnh, pool đúng registry, không phát sinh lịch tự động |

Khi học, bắt đầu bằng cách đổi **job và cutoff**. Chỉ chuyển sang chạy thật sau các điểm dừng trong [checklist](todo.md).

## 5. Kết quả kiểm tra local ngày 24/12/2026

- **Đạt trên mô phỏng** · Hai khối Python biên dịch được. Thay DAG và operator bằng đối tượng giả để kiểm ba task, hai cạnh, trạng thái paused và mount chỉ đọc. Render Jinja cho hai job. Retry cùng cutoff in lại cùng mốc nến. Bốn ca cutoff ngày lệch giờ, ngày không tồn tại, thời điểm tương lai và thiếu dataset đều bị chặn.
- **Đạt với CLI thật trên fixture** · Dùng [fixture Bronze](../../tests/integration/test_dbt_bronze.py) ngày 04–05/12/2026 trong thư mục tạm. Bản hợp lệ trả mã 0. Trùng nến, trùng snapshot và sai partition đều trả mã 2. Không tạo cache audit trong lake.
- **Đạt với dbt ls local** · Dùng đường dẫn host thay cho `/app/dbt`, DuckDB trong bộ nhớ và thư mục tạm cho log, target. `+tag:hourly` có `asset_baseline_7d`, `+tag:daily` có `screener_score`.
- **Chưa kiểm trên Airflow thật** · Venv local thiếu Airflow, Pendulum và Docker SDK. Chưa kiểm import bằng DAG processor, khởi chạy container, pool hay quyền mount trên platform. Chưa chạy ingestion, dbt build hoặc publish.
