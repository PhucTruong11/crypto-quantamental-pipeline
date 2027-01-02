# Airflow và Cosmos · Từ một task kiểm tra đến lịch chạy dữ liệu

## Lịch AWS v0.0.1

[Lightsail](deployment.md#aws-live) có scheduler riêng. Các giờ dưới đây là thời điểm lên lịch, dữ liệu có thể xuất hiện muộn hơn sau khi audit và publish. Các ví dụ chạy tay local không thay đổi lịch AWS.

| DAG sau prefix `crypto_quant_` | UTC | Việt Nam | Vai trò |
|---|---|---|---|
| batch_hourly | Phút 05 | Phút 05 | Binance 1h, dòng lệnh và Ops |
| watchdog | Phút 30 | Phút 30 | Kiểm độ mới và trạng thái công bố |
| batch_daily | 00:15 | 07:15 | Giá ngày, đối soát OKX, snapshot DefiLlama |
| defillama_history | 01:45 | 08:45 | Lịch sử riêng, không thay snapshot |
| maintenance | 02:00 | 09:00 | Bảo trì tại máy, tách khỏi [upload S3](../infra/aws/backup_s3.sh) |
| platform_check | Thủ công | Thủ công | Kiểm hạ tầng, `schedule=None`, giữ paused |

## Môi trường local

[Mục lục](README.md) · [Docker và giới hạn tài nguyên](docker-local.md) · [Luồng Python](ingestion_design.md) · [dbt](dbt/README.md)

## DAG hiện có

Trong [infra/dags](../infra/dags/) có năm DAG theo lịch và một DAG kiểm tra hạ tầng thủ công. Hai batch gọi CLI ingestion, kiểm tra Bronze rồi dùng Cosmos để dựng nhóm task dbt. Bảng dưới mô tả riêng [crypto_quant_platform_check.py](../infra/dags/crypto_quant_platform_check.py) với task `verify_runtime`.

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

DAG kiểm tra chỉ gọi `check.py` và dbt smoke. Khi điều tra batch, ghi lại DAG run, task và số lần thử, `run_id` của ingestion, mốc UTC và `release_id` trong Serving. Các mã này thuộc các hệ thống khác nhau.

### Mổ xẻ task verify_runtime

Đọc [check.py](../infra/runtime/check.py) bên cạnh [model probe](../dbt/models/platform_probe.sql). Có thể dự đoán chính xác task kiểm gì trước khi mở log.

1. Kiểm có cấu hình broker và lake local. Có tên broker trong biến môi trường chưa chứng minh kết nối Kafka.
2. Đọc cgroup để ghi nhận giới hạn CPU, RAM, swap và PID. Cần đối chiếu với registry. In được các giá trị chỉ chứng minh đọc được cgroup.
3. Kiểm quyền tạo đối tượng ở schema được cấp. Tạo bảng thử, ghi một hàng và kiểm số dòng trong transaction bắt buộc rollback.
4. Tạo thư mục tạm trên hai mount, chạy `dbt build --target smoke`. SQL của `platform_probe` đếm hai giá trị mẫu, nên `n = 2`.
5. Mở file DuckDB chỉ đọc, xuất cột `n` sang Parquet rồi đọc lại và đối chiếu với 2. Bước này kiểm đường đi dữ liệu qua hai mount. Các model thị trường không được chọn ở target smoke.

### Khoảng lịch, cutoff và thời điểm chạy thật

Ví dụ Hourly, công việc dự định chạy lúc 09:05 UTC nhưng đến 09:22 mới có tài nguyên. Nếu lần thử thứ hai bắt đầu 10:07, lấy giờ hệ thống lần nữa có thể đưa nến 09h vào cùng công việc. Để có thể so hai lần thử, tính một cutoff cho lượt lịch, lưu lại rồi truyền nhất quán.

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
    I -->|Có| J["Publisher kiểm ứng viên và chuyển phiên bản"]
    I -->|Không| K["Giữ bản cũ và ghi ngoại lệ"]
```

Chỉ retry khi lỗi có khả năng tự hết. Lỗi schema, sai danh tính hoặc dữ liệu mâu thuẫn cần được điều tra trước. Tránh retry cả lượt chỉ để sửa một lỗi SQL khi Raw và Bronze vẫn hợp lệ.

## Năm DAG theo lịch

Tên thật có tiền tố `crypto_quant_`. Kiểm tra trạng thái pause và scheduler trên Airflow trước khi vận hành. Ba DAG dữ liệu công bố sang Serving sau khi các bước kiểm tra đạt.

| Luồng | Cron UTC | Trình tự và giới hạn |
|---|---|---|
| [batch_hourly](../infra/dags/crypto_quant_batch_hourly.py) | `5 * * * *` | `repair_known_gaps` → Binance 1h → audit → freshness 1h → Cosmos → `dbt_hourly_models` → `dbt_hourly_tests` → `refresh_ops_hourly` → `publish_hourly` → `deribit_options_hourly` |
| [batch_daily](../infra/dags/crypto_quant_batch_daily.py) | `15 0 * * *` | Nhập snapshot chờ → Binance, OKX và DeFi → audit → freshness → Cosmos → `dbt_daily_models` → `dbt_daily_tests` → `publish_daily` |
| [defillama_history](../infra/dags/crypto_quant_defillama_history.py) | `45 1 * * *` | `ingest_defillama_history` → `dbt_defillama_history` → `publish_defillama_history` |
| [watchdog](../infra/dags/crypto_quant_watchdog.py) | `30 * * * *` | Kiểm Ops trong DuckDB và bản Hourly, Daily, History đang công bố qua reader PostgreSQL |
| [maintenance](../infra/dags/crypto_quant_maintenance.py) | `0 2 * * *` | Kiểm dung lượng, sao lưu catalog và thông tin kiểm kê, xác minh bản sao → `prune_quarantine`. Không dọn metadata Airflow dùng chung |

**Đo Hourly** · [Bản thử v0.0.6](reports/hourly-publish.md) chỉ thay truy vấn audit bên trong `publish_hourly`. Task giữ một lần retry. Thời gian toàn DAG tính đến khi Deribit kết thúc. [Tiêu chí nghiệm thu](operations.md#hourly-publish) tách thời gian CLI, task và DAG.

**Thay đổi v0.0.5.2 trên nhánh local** · Mỗi lượt Hourly kiểm tối đa 50 gap đến hạn theo `next_retry_at`, kể cả nến ngày. Mốc 1/3/6/24 giờ là tuổi tối thiểu tính từ lúc phát hiện. Lịch có thể trễ tới lượt kế tiếp. Task có giới hạn 4 phút. `ingest_hourly` dùng `all_done` để tiếp tục sau khi repair kết thúc kể cả khi lỗi. Kiểm trạng thái từng task và số gap mở khi đánh giá kết quả DAG. Nến ngày đợi lượt Daily để được xác nhận trên Serving.

Maintenance chỉ chạy cleanup sau khi backup có `--verify-restore` thành công. Ngưỡng `thresholds.quarantine_retention_days` trong [pipeline.yaml](../config/pipeline.yaml) mặc định 90 ngày, giữ tệp đúng biên. Task này không có mạng hoặc thông tin đăng nhập, chỉ mount ghi `_quarantine`. Trước khi dùng image mới, xác nhận lake có `.lake-id`, `.writer.lock` và thư mục `_quarantine`. Không đổi cron, pool hay trạng thái pause.

### Cách đọc lịch và mốc dữ liệu

Cả hai batch dùng `CronDataIntervalTimetable` theo UTC, `catchup=False` và tối đa một lượt hoạt động mỗi DAG. `cutoff_utc` là biên phải loại trừ của cửa sổ. Khi không truyền, các [mẫu thời gian](../infra/dags/_crypto_quant_common.py) ưu tiên `data_interval_end`, sau đó mới đến `logical_date` hoặc `run_after`. Daily chốt về đầu ngày. Hourly chốt về đầu giờ.

Với Daily, `as_of_utc` là mốc tham chiếu cho dbt và publisher. Nếu chỉ truyền `cutoff_utc`, mốc này bằng cutoff. Khi chạy theo lịch và bắt đầu cùng ngày UTC, DAG lấy đầu giờ bắt đầu. Nếu bắt đầu khác ngày, DAG giữ đầu ngày của kỳ xử lý. Ví dụ lượt 00:15 bắt đầu lúc 04:12 có thể đánh giá Ops lúc 04:00 trong khi giá ngày vẫn dừng ở hôm qua.

**Vì sao Daily nhiều task hơn?** Hourly dựng `+tag:hourly` rồi làm mới Ops. Daily dựng `+tag:daily` và `+tag:ops`. dbt lấy cả các model đầu vào, gồm dữ liệu giờ cho điểm dòng tiền. Ba task History chạy trong DAG riêng. Hai DAG không chờ nhau bằng cảm biến. Kiểm [độ mới nguồn và từng mã](dbt_medallion_design.md#hai-lớp-kiểm-tra-độ-mới) khi một DAG chạy muộn.

### Kiểm chứng thủ công khi tắt lịch

Dùng [quy trình Docker](docker-local.md#chạy-hai-batch-khi-scheduler-tắt) khi cần kiểm cả hai scope. Hourly chạy trước. Đối chiếu số khóa mới, giờ mở cuối, bản Hourly và Ops. Sau đó chạy Daily với cùng `as_of_utc` và kiểm `source_hourly_release_id` của Daily. Trong khoảng chuyển tiếp, Daily cũ vẫn có thể tham chiếu bản Hourly trước đó. Tránh suy ra hai bản cùng mốc từ màu xanh trên UI.

Trong [lượt đo ngày 28/12](batch-runtime-20261228.md) lúc 10:00 UTC, 97 chuỗi đủ nến báo WARN vì tính từ giờ mở. Bản sửa tính tuổi nến ngày Binance và OKX từ **00:00 UTC hôm sau**. Sau khi publish ở mốc 12:00 UTC, reader xác nhận 186 FRESH và 14 NOT_CONFIGURED, không còn WARN hay STALE. Cả 4 nguồn đạt kiểm tra theo giờ nạp. Hai cảnh báo dbt về giá và snapshot vẫn được giữ riêng.

### Watchdog và phạm vi khôi phục

- [Watchdog](../src/ops/watchdog.py) đọc `ops_quality_summary`, các chuỗi stale và tuổi lần đánh giá. Với tham số mặc định, mốc đánh giá và bản Hourly được phép trễ tối đa 3 giờ, Daily 30 giờ, History 54 giờ khi đã có bản History. Tuổi bản công bố tính từ `as_of_utc`, nên vừa publish lại dữ liệu cũ vẫn có thể bị cảnh báo. Kiểm tra này không tự chạy bù.
- [Maintenance](../src/ops/maintenance.py) sao chép file DuckDB, định danh lake và marker snapshot nếu có, lập kiểm kê Bronze, kiểm checksum và thử mở bản sao. Mặc định giữ 7 bản gần nhất. Kiểm kê không chứa toàn bộ Parquet. Muốn phục hồi đầy đủ còn cần lake và PostgreSQL được sao lưu riêng.

### Lịch sử DefiLlama chạy riêng lúc 01:45 UTC

Với ngày chốt D theo UTC, [bước nạp lịch sử](../src/ingestion/defillama_history.py) lưu 119 ngày tại `history/defillama/D` trong lake. 29 ngày đầu dùng để tính tổng trượt. Serving hiển thị từ D−90 đến D−1. Dữ liệu hồi cứu tách riêng với snapshot thực thu. Chỉ số thiếu giữ nguyên NULL.

Khi chạy lại cùng D, task kiểm tra checksum và danh sách mã rồi dùng lại bản đã lưu. Khi chuyển sang ngày kế tiếp, task giữ các dòng trùng ngày nếu ánh xạ không đổi. Model lịch sử nằm ngoài manifest Cosmos tĩnh. Bước dbt riêng [kiểm tra](../dbt/tests/assert_defillama_history.sql) khóa mã/ngày và ngày cuối của bảng giá trước khi công bố History. Nếu giá ngày chưa đến D−1, xử lý Daily trước rồi thử lại History. Lỗi API lịch sử không chặn Daily. Thời gian chạy lệch nhau không bảo đảm Daily đã xong.

Task tải có giới hạn 20 phút và tối đa hai lần thử lại ở Airflow. [Quy tắc thử lại từng HTTP request](ingestion_design.md#lịch-sử-defillama-theo-ngày-utc) áp dụng bên trong mỗi lượt. Publisher dùng `--scope history --no-ops`, giữ các con trỏ khác.

### Đọc graph Cosmos và xử lý tranh chấp DuckDB

Riêng [P3 Compact](compact.md), CLI truyền `CRYPTO_QUANT_COMPACT=1` cho lượt thủ công. Cosmos dựng seed và snapshot, lệnh run lấy cả Bronze theo đúng selector gốc. Hai DAG có 9 task mỗi DAG, log dbt hiển thị từng model. Parser dùng chung vẫn mặc định P2. Đối chiếu theo phiên bản của từng lượt chạy.

[Hàm dùng chung](../infra/dags/_crypto_quant_common.py) đọc `infra/dags/.cosmos/manifest.json`. Khi đổi model hoặc tag, tạo lại manifest từ cùng phiên bản dbt và code với image, rồi đối chiếu task và các cạnh phụ thuộc. Mã SHA-256 trong môi trường task giúp nhận diện manifest đã dùng khi parse.

- [P2](batch-runtime-p2-20261229.md) giữ seed, snapshot và các view Bronze trên đồ thị Cosmos. Hourly có 3 task trong nhóm và 10 task toàn DAG. Daily có 6 task trong nhóm và 13 task toàn DAG.
- `dbt_hourly_models` chạy 6 model còn lại, `dbt_daily_models` chạy 17. Cả hai dùng selector gốc và loại `tag:bronze` riêng ở lệnh run. dbt sắp thứ tự theo ref, một luồng. Khi có lỗi, xem tên model trong log, xử lý nguyên nhân rồi chạy lại cả nhóm model cùng mốc. Các model đã ghi trước lỗi có thể còn trong DuckDB. Serving chỉ đổi khi qua test và publish.
- Khi thêm tầng, kiểm lại danh sách loại trừ trong Cosmos và dbt run. Đối chiếu hợp hai tập với `dbt ls --resource-type model` theo selector gốc, mỗi model phải xuất hiện đúng một lần.
- Hourly xác minh [tất cả checksum Bronze](ingestion_design.md#kiểm-tra-khi-review-một-lượt-chạy) sau ingest. Daily vẫn đọc và kiểm lại từng dòng. Cả hai dùng [mount seed chỉ đọc](docker-local.md#checksum-seed-khi-cosmos-nạp-dag) khi Cosmos nạp DAG.
- Mỗi task gọi một lệnh trong container theo ngân sách `platform_memory`. Test chạy một lượt sau nhóm, cùng selector và mốc UTC. Nếu test lỗi, kiểm tra cả các bảng đã ghi trước đó. Hourly chỉ làm mới hai bảng Ops sau khi test đạt và dùng lại cache phân tích của nhóm giờ.
- Các DAG dbt cùng gắn thư mục `/data/duckdb`. Mỗi lệnh ghi giữ khóa độc quyền `flock`, kể cả test có lưu lỗi và bước làm mới Ops. Watchdog và Maintenance giữ khóa đọc dùng chung. Freshness đọc Parquet với DuckDB trong RAM.
- Quá 120 giây chờ khóa, lệnh thất bại trước khi mở catalog. Kiểm tra task đang giữ khóa và file WAL nếu lần ghi trước bị ngắt. Không xóa WAL để ép chạy. Khi chạy lại, giữ nguyên cutoff và kiểm tra lại các task phụ thuộc.
- Khóa được nhả khi lệnh kết thúc. Các DAG có thể xen kẽ giữa hai model, nên toàn bộ lượt chưa có tính nguyên tử. CLI ngoài DAG phải phối hợp cùng khóa hoặc dùng bản sao riêng. Tránh chạy dbt trực tiếp trên Windows vào cùng file khi lịch đang hoạt động.

### Ví dụ mất ba giờ

Giả sử mốc BTC là 07h và đến 11:05 mới chạy lại. Với cutoff 11h và lookback 3h, Python lấy [04h, 11h). Nếu lịch sử liên tục đến 07h thì 08h, 09h và 10h là ba khóa cần thêm. API có thể cần phân trang. Kiểm ba khóa, số dòng thay đổi, độ trễ còn lại và mốc mới 10h trước khi công bố.

- **Catchup** quyết định có tạo các lượt lịch đã bỏ lỡ hay không. Hourly dùng `catchup=False` và để từng watermark quyết định phạm vi lấy bù.
- **Backfill** chọn rõ khoảng cần xử lý. Nến, snapshot và lịch sử DeFi có hợp đồng khác nhau. Dữ liệu hồi cứu lấy hôm nay không tái tạo được bản chụp hệ thống đã bỏ lỡ.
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
