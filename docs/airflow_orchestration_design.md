# Airflow và Cosmos · Từ một task kiểm tra đến lịch chạy dữ liệu

[Mục lục](README.md) · [Docker và giới hạn tài nguyên](docker-local.md) · [Luồng Python](ingestion_design.md) · [dbt](dbt/README.md)

## DAG hiện có

Trong [infra/dags](../infra/dags/) hiện có [crypto_quant_platform_check.py](../infra/dags/crypto_quant_platform_check.py). Đây là DAG kiểm tra hạ tầng, gồm đúng một task `verify_runtime`. Nghiệp vụ ingest đang đi qua CLI. Các DAG ở phần sau là thiết kế. Không cần bật scheduler để học phần này.

| Đọc dòng cấu hình | Ý nghĩa khi vận hành |
|---|---|
| `schedule=None` | DAG không tự tạo lượt theo cron. `start_date` đặt mốc UTC, tự nó không tạo lịch. |
| `is_paused_upon_creation=True` | Giá trị khởi tạo cho DAG mới. Muốn biết trạng thái hiện tại phải xem platform. |
| `max_active_runs=1`, `max_active_tasks=1` | Giới hạn lượt và task đồng thời của DAG này. CLI hay DAG khác vẫn cần phối hợp khóa. |
| `BudgetDockerOperator`, `resource_project`, `resource_stage` | Operator dùng quy định tài nguyên của platform. Docker Engine chạy công việc trong image của Crypto. |
| `mounts`, `network_mode` | Cấu hình và owner env chỉ đọc. Lake và DuckDB gắn thư mục của project. Warehouse dùng tên trong mạng Docker. |
| `execution_timeout`, `do_xcom_push=False` | Giới hạn task 5 phút. Không chuyển kết quả qua XCom. Dữ liệu lớn ở lake, báo cáo và DB. |

**Đọc một lượt chạy.** DAG processor đọc Python để biết các task và quan hệ phụ thuộc. Khi có một lượt được phép thực thi, scheduler phân công task qua executor. Operator yêu cầu Docker tạo container. [Entrypoint](../infra/runtime/entrypoint.py) nạp settings rồi chạy [check.py](../infra/runtime/check.py). Kiểm tra kết nối, rollback dữ liệu thử, dbt fixture và đọc Parquet giúp phát hiện lỗi môi trường. Container kết thúc, Airflow lưu trạng thái thực thi trong metadata riêng. Điều này chưa cho biết BTC có đủ nến hay dữ liệu DeFi có đúng mapping.

**Bốn khái niệm** — DAG là định nghĩa công việc. DAG run là một lần thực hiện. Task là một bước trong định nghĩa. Task instance là bước đó ở một lượt cụ thể, có thể thử lại nhiều lần. Lỗi import xảy ra trước khi có task chạy. Tránh truy cập HTTP hoặc SQL ở cấp module vì parser đọc file nhiều lần.

## Khi nào dùng CLI, Airflow hoặc Cosmos?

| Công cụ | Phù hợp khi | Điều cần tự kiểm soát |
|---|---|---|
| CLI Python | Bù một mã, replay archive, tái hiện lỗi | Cửa sổ UTC, prefix, lake, log và quyền ghi |
| Cron | Một lệnh độc lập cần chạy định kỳ | Khóa chống trùng lượt, log, retry và phụ thuộc giữa job |
| Airflow | Ingest, transform, test, publish cần trình tự và theo dõi từng lần | Giới hạn tài nguyên, lịch bù và retry an toàn |
| dbt trong một task | Muốn chạy một nhóm model gọn trong cùng runtime | Dùng artifact dbt để biết node nào lỗi, tránh hai tiến trình ghi cùng file |
| Cosmos với Airflow | Muốn quan sát từng model hoặc test trên đồ thị task | Đồng bộ manifest với code, target và biến. Tính thêm chi phí tạo task và kiểm soát writer DuckDB |

Có hai đồ thị. `ref` mô tả **model cần dữ liệu từ model nào**. Các cạnh giữa task Airflow mô tả **công việc nào được chạy sau công việc nào**. Nếu dùng Cosmos để dựng task từ manifest dbt, vẫn cần nối rõ các bước lấy dữ liệu, đánh giá chất lượng và công bố. DAG kiểm tra hiện tại gọi container trực tiếp.

## Ba cấp trạng thái trong một lần thực thi

| Lớp | Ví dụ định danh | Câu hỏi trả lời được |
|---|---|---|
| Airflow | `dag_id`, lượt DAG, `task_id`, lần thử | Bước nào đang chờ, đang chạy hoặc đã gặp exception? |
| Ingestion | `run_id` và `(run_id, symbol, dataset)` | Với BTC, dataset nào đã được merge, có gap hay task lỗi? |
| dbt | Lần gọi dbt và `unique_id` trong artifact | Model nào được chọn, test nào cảnh báo hoặc chặn? |

Trong DAG kiểm tra hiện tại, task gọi `check.py` và dbt smoke. Nó không tạo một lượt ingestion. Khi viết DAG nghiệp vụ, nên lưu ánh xạ từ lần thử Airflow đến `run_id` ingestion, đường dẫn report và thư mục artifact dbt. Retry có thể tạo run mới. Nếu chỉ dùng tên DAG làm khóa, sẽ khó xác định lần nào tạo dữ liệu đang xem.

### Mổ xẻ task verify_runtime

Đọc [check.py](../infra/runtime/check.py) bên cạnh [model probe](../dbt/models/platform_probe.sql). Có thể dự đoán chính xác task kiểm gì trước khi mở log.

1. Kiểm có cấu hình broker và lake local. Có tên broker trong biến môi trường chưa chứng minh kết nối Kafka.
2. Đọc cgroup để ghi nhận giới hạn CPU, RAM, swap và PID. Cần đối chiếu với registry. In được các giá trị chỉ chứng minh đọc được cgroup.
3. Kiểm quyền tạo đối tượng ở schema được cấp. Tạo bảng thử, ghi một hàng và kiểm số dòng trong transaction bắt buộc rollback.
4. Tạo thư mục tạm trên hai mount, chạy `dbt build --target smoke`. SQL của `platform_probe` đếm hai giá trị mẫu, nên `n = 2`.
5. Mở file DuckDB chỉ đọc, xuất cột `n` sang Parquet rồi đọc lại và đối chiếu với 2. Bước này kiểm đường đi dữ liệu qua hai mount. Các model thị trường không được chọn ở target smoke.

### Khoảng lịch, cutoff và thời điểm chạy thật

Ví dụ thiết kế hourly, công việc dự định chạy lúc 09:05 UTC nhưng đến 09:22 mới có tài nguyên. Nếu lần thử thứ hai bắt đầu 10:07, lấy giờ hệ thống lần nữa có thể đưa nến 09h vào cùng công việc. Để có thể so hai lần thử, tính một cutoff cho lượt lịch, lưu lại rồi truyền nhất quán.

| Thời điểm minh họa | Giá trị | Ý nghĩa |
|---|---|---|
| Mốc lịch | 09:05 | Thời điểm dự kiến của job |
| Cutoff nghiệp vụ | 09:00 | Cận trên loại trừ, nến cuối mở 08:00 |
| Thực hiện | 09:22 | Bắt đầu muộn 17 phút so với lịch |
| Thử lại | 10:07 | Dùng lại cutoff 09:00 nếu đang xử lý cùng cửa sổ |

Nếu lịch theo phút 05, cần chuẩn hóa mốc lịch về biên nến UTC trước khi giao cho CLI. Tách độ trễ chờ tài nguyên khỏi độ trễ nguồn bằng cách lưu cả thời điểm dự định chạy, lúc thực sự chạy, receipt và mốc dữ liệu cuối.

### Quyết định chạy tiếp sau lỗi

```mermaid
flowchart TD
    A["Đọc trạng thái task và report"] --> B{"Có đủ đầu vào đã kiểm?"}
    B -->|Không| C["Xác định mã và khoảng thiếu"]
    C --> D{"Archive còn đủ?"}
    D -->|Có| E["Replay đúng context"]
    D -->|Không| F["Đề xuất bù đúng cửa sổ"]
    B -->|Có| G{"Silver và test đạt?"}
    G -->|Không| H["Kiểm artifact rồi chạy lại transform cần thiết"]
    G -->|Có| I{"Đủ điều kiện công bố?"}
    I -->|Có| J["Chuyển phiên bản dự kiến"]
    I -->|Không| K["Giữ bản cũ và ghi ngoại lệ"]
```

Đây là cây quyết định cho việc thiết kế DAG. Chỉ retry khi lỗi có khả năng tự hết. Lỗi schema, sai danh tính hoặc dữ liệu mâu thuẫn cần được điều tra trước. Tránh retry cả lượt chỉ để sửa một lỗi SQL khi Raw và Bronze vẫn hợp lệ.

## Bốn DAG dự kiến

Tên dưới đây là tên rút gọn, khi triển khai dùng tiền tố `crypto_quant_`. Lịch UTC là đề xuất, chưa kích hoạt.

| Luồng | Cron UTC dự kiến | Trình tự và giới hạn |
|---|---|---|
| `batch_hourly` | `5 * * * *` | Kiểm khóa → Binance 1h → audit → dbt nhóm giờ → kiểm độ phủ → cập nhật baseline khi Gold sẵn sàng |
| `batch_daily` | `15 0 * * *` | Nến ngày Binance và OKX → snapshot DeFi hiện tại → dbt ngày → đối soát → công bố nếu đạt |
| `watchdog` | `30 * * * *` | Đọc run và độ trễ từng mã, phát hiện job mất hoặc snapshot trễ. Không tự điều chỉnh watermark |
| `maintenance` | `0 2 * * *` | Kiểm dung lượng, backup và khả năng khôi phục dữ liệu Crypto. Giữ nguyên metadata Airflow dùng chung |

### Ví dụ mất ba giờ

Giả sử mốc BTC là 07h và đến 11:05 mới chạy lại. Với cutoff 11h và lookback 3h, Python lấy [04h, 11h). Nếu lịch sử liên tục đến 07h thì 08h, 09h và 10h là ba khóa cần thêm. API có thể cần phân trang. Kiểm ba khóa, số dòng thay đổi, độ trễ còn lại và mốc mới 10h trước khi công bố.

- **Catchup** quyết định có tạo các lượt lịch đã bỏ lỡ hay không. Với hourly, đề xuất `catchup=False` và để từng watermark quyết định phạm vi lấy bù.
- **Backfill** chủ động chọn khoảng cần xử lý. Nếu dùng catchup cho daily, tách riêng nến lịch sử khỏi bước lấy snapshot hiện tại. Gọi lại DefiLlama hôm nay không khôi phục TVL của ngày máy tắt.
- **Retry** thử lại task lỗi. Giữ cutoff của lần định chạy để tránh kéo thêm nến ngoài ý muốn. **Replay** đọc Raw đã lưu, có thể tái tạo quan sát cũ nếu archive đủ dữ liệu.
- **Clear** làm task đủ điều kiện chạy lại. Các file hoặc transaction đã hoàn tất vẫn còn. Kiểm ảnh hưởng trước khi dùng.

### Xử lý lỗi ở đâu?

| Hiện tượng | Kiểm đầu tiên | Điều kiện tiếp tục |
|---|---|---|
| DAG không xuất hiện | Mount, biến root, import operator, lỗi parser | Đọc được DAG đúng prefix, không có chu trình |
| Task chờ lâu | Pool, giới hạn chạy, ngân sách CPU/RAM, writer khác | Tài nguyên khả dụng, không nới giới hạn riêng để vượt registry |
| Task ingest kết thúc nhưng nguồn thiếu | Report theo mã, `assessment`, coverage, freshness | Xử lý ngoại lệ hoặc giữ phiên bản Serving trước |
| Silver lỗi sau khi Bronze đã ghi | File Parquet, receipt, target, artifact dbt | Nếu đầu vào hợp lệ, chỉ chạy lại phần transform cần thiết |

## Điều kiện trước khi mở lịch

Đọc [quy trình shared platform](docker-local.md). Kiểm Compose sau khi ghép overlay, import DAG thật, thời gian parse, giới hạn task, quyền login, run đang hoạt động và writer lock. Thử một lượt có kiểm soát trên dữ liệu cô lập, mô phỏng lỗi trước và sau ghi, kiểm retry và đối soát trước khi đề xuất bật lịch. Giữ scheduler chung tắt khi chạy CLI theo yêu cầu hiện tại.

Đặc biệt, hai DAG có `max_active_runs=1` vẫn có thể chạy cùng lúc với nhau. Cần serialize công đoạn ghi chung file DuckDB, kể cả khi một tiến trình đến từ CLI. [CI](deployment.md#github-và-ci) kiểm fixture riêng. Việc kiểm import, tài nguyên và tác động toàn platform vẫn cần được thực hiện trong môi trường triển khai.
