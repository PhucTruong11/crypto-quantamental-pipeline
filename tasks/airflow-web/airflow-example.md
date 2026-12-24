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
end = datetime.strptime(raw, "%Y-%m-%dT%H:00:00Z").replace(tzinfo=UTC)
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
        "job": Param("hourly", enum=["hourly", "daily"]),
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
        return BudgetDockerOperator(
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
            environment={"DUCKDB_PATH": ":memory:", "DBT_TARGET_PATH": "/tmp/target",
                         "DBT_LOG_PATH": "/tmp/logs"},
            execution_timeout=timedelta(minutes=5),
            retries=0,
            auto_remove="force",
            do_xcom_push=False,
        )

    preview = check("preview_window", [
        "python", "-c", PREVIEW, JOB, CUTOFF, "/data/lake/bronze",
    ], read_bronze=True)

    audit = check("audit_bronze", [
        "python", "-m", "src.ingestion.cli", "audit", "--lake-uri", "/data/lake",
    ], read_bronze=True)

    nodes = check("list_dbt_nodes", [
        "dbt", "ls", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
        "--select", "+tag:" + JOB, "--output", "name",
        "--vars", '{"lake_root": "/data/lake", "as_of_utc": "' + CUTOFF + '"}',
    ])

    preview >> audit >> nodes
```

### Giải thích theo luồng BTC

1. **Khi đọc file**, Airflow dựng ba task và hai cạnh. [Param](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/params.html) giới hạn loại job và định dạng giờ. `schedule=None` dành cho chạy thủ công. `is_paused_upon_creation=True` áp dụng lúc tạo lần đầu.
2. **Khi bắt đầu task**, Jinja thay `{{ params.job }}` và `{{ params.cutoff_utc }}` trong [command của DockerOperator](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/_api/airflow/providers/docker/operators/docker/index.html). Hàm `check` tạo từng container, còn platform áp ngân sách theo registry. Container không nhận thông tin đăng nhập, không nối mạng và chỉ hai task đầu được đọc bản sao.
3. **Khi audit**, [CLI](../../src/ingestion/cli.py) gọi [audit_lake](../../src/ingestion/audit.py) trên **toàn bộ bản sao**, kể cả khi chọn hourly. Khóa nến là `symbol, venue, interval, bar_ts`. Khóa DeFi Bronze là `symbol, snapshot_dt`. Thiếu hẳn một thư mục sẽ bị chặn từ preview. Sai khóa hoặc sai ngày partition khiến bước audit trả lỗi. Khi task trước lỗi, bước sau không chạy.
4. **Khi liệt kê dbt**, dấu `+` trước tag chọn thêm upstream. [dbt ls](https://docs.getdbt.com/reference/commands/list) cho biết tập node được chọn. `as_of_utc` đi vào [macro thời gian](../../dbt/macros/reference_utc.sql). Chưa thực thi SQL nên kết quả chưa chứng minh đủ 50 mã hoặc đúng cutoff. Cả ba task đều không thay watermark.

## 3. Chuyển từ mẫu sang pipeline ghi thật

Các đoạn sau là **hợp đồng lệnh dự kiến** cho hai DAG tách biệt. Không nối chúng vào `check`. Chỉ dùng sau khi có stage nghiệp vụ, lake đúng ID, quyền ghi riêng, khóa liên DAG và kiểm thử trên bản sao. Đường dẫn trong container là `/data/lake`.

```python
def capture_command(job, cutoff_utc):
    if job not in {"hourly", "daily"}:
        raise ValueError("Unsupported capture job")
    return [
        "python", "-m", "src.ingestion.cli", job,
        "--to", cutoff_utc, "--lake-uri", "/data/lake",
        "--state-table-prefix", "p1a50_",
    ]


# Chỉ dành cho DAG có timetable theo khoảng và data_interval_end xác định.
hourly_cutoff = "{{ data_interval_end.in_timezone('UTC').start_of('hour').to_iso8601_string() }}"
daily_cutoff = "{{ data_interval_end.in_timezone('UTC').start_of('day').to_iso8601_string() }}"
hourly_argv = capture_command("hourly", hourly_cutoff)
daily_argv = capture_command("daily", daily_cutoff)
```

- **Hourly** · `5 * * * *` UTC. 04:05 → cutoff 04:00 → [batch runner](../../src/ingestion/batch_runner.py) đọc watermark và lookback 3 giờ → [provider](../../src/providers/market.py) → Raw → Bronze → commit mốc → dbt giờ → kiểm baseline → release giờ.
- **Daily** · `15 0 * * *` UTC. 00:15 ngày D → nến đến hết D−1 với lookback 5 ngày. CLI daily còn lấy DefiLlama theo ngày nhận thực. `--to` chỉ giới hạn nến. Retry qua ngày cần tách snapshot và nến, dùng snapshot lưu sẵn nếu có. Không dùng lệnh daily này để khôi phục snapshot lịch sử.
- **Thời gian** · Phải cấu hình và kiểm [timetable](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) trước khi dùng hai template trên. Với lượt thủ công dùng cutoff đã kiểm như mẫu. Giờ nến và thời điểm nhận dữ liệu là hai trường khác nhau.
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
