# Python ingestion · Từ HTTP đến Raw, Bronze và watermark

[Xem replay có giới hạn và backfill BTC ba năm](reports/v004-btc-readiness.md). Archive nghiên cứu riêng không cập nhật watermark của lake vận hành.

[Đối soát thực tế ngày 28/12](batch-runtime-20261228.md) phân biệt khóa mới, dòng làm mới metadata và snapshot được dùng lại. [Thử nghiệm P5](../tasks/batch-kafka-plan.md) dùng cùng hợp đồng Raw trên kho riêng.

[Mục lục](README.md) · [Trình tự ghi](#trình-tự-một-lượt-ghi) · [Thử validator](#thử-xung-đột-a-a-b-ngay-trong-bộ-nhớ) · [Xem Raw BTC](#xem-raw-btc) · [CLI và replay](#cli-và-replay) · [Docker](docker-local.md#ingestion-phase-1a) · [Bài tiếp theo về dbt](dbt/README.md)

**Mục tiêu** — Giải thích được một dòng Bronze đến từ request nào, lý do chỉ có một dòng dù API trả nhiều lần và cách tiếp tục sau khi máy tắt. Khi đọc code, tách ba việc ra giấy. Lấy gì từ mạng? Giữ bằng chứng nào trên đĩa? Khi nào được ghi tiến độ?

## Quyền chọn Deribit theo giờ

Trong mã v0.0.2, task `deribit_options_hourly` chạy sau `publish_hourly`. Khi Deribit timeout hoặc thiếu một trong hai chuỗi BTC và ETH, task giữ nguyên bản trước và trả mã lỗi để Airflow retry. Slot không thuộc giờ hiện tại được bỏ qua, kiểm thêm tuổi slot bằng [cảnh báo AWS](operations.md). Đọc log và tuổi bản chụp để xác nhận kết quả. Lỗi hệ thống như dbt hoặc PostgreSQL có thể làm task thất bại và được retry một lần, nhưng không hoàn tác giá Binance đã công bố.

- [Collector](../src/ingestion/deribit.py) gọi [API công khai Deribit](https://docs.deribit.com/api-reference/market-data/public-get_book_summary_by_currency) mỗi đồng một lần, chỉ lấy option nghịch đảo. Không cần API key. Slot là đầu giờ UTC đang chạy. `as_of` lấy từ `creation_timestamp`, `captured` là lúc nhận đủ hai phản hồi. Không gắn dữ liệu hôm nay vào giờ lịch sử. Bỏ qua cutoff khác giờ hiện tại, kể cả khi backfill Binance.
- Mỗi slot cần cả Call và Put cho cả hai đồng, khóa duy nhất theo đồng, ngày đáo hạn, strike và phía. Hai chuỗi lệch nhau tối đa 60 giây. Từ chối dữ liệu cũ hơn 5 phút, lệch tương lai hơn 30 giây hoặc khác slot. Mỗi đồng tối đa 5.000 hợp đồng. Thiếu OI khác với OI bằng 0.
- Trong khóa ghi lake, lưu `deribit_options/YYYYMMDDHH/` gồm kết quả JSON nén, SHA-256, Bronze và Gold Parquet. Đổi tên thư mục sau khi đối chiếu đạt. Lần chạy lại cùng giờ kiểm lại checksum và dữ liệu thay vì gọi sàn lần nữa. Mỗi lần công bố thành công dọn các slot từ 90 ngày tuổi trở lên. Khoảng thiếu vẫn để trống.
- dbt tạo `stg_deribit_options` và `fact_deribit_options` trong DuckDB tạm khi truyền `deribit_file`. Chỉ quét một bản chụp. Đối chiếu mọi khóa và giá trị trước khi thay bản hiện hành trong một transaction. [Migration 005](../sql/serving/005_deribit.sql) chạy theo luồng migration của publisher. Reader chỉ đọc `serving.option_chain` và `serving.deribit_snapshot`. Lịch sử nằm ở lake. Không thay watermark hoặc bốn scope WAP.

## Đọc Python theo một nến BTC

Ví dụ giả lập, chạy `hourly` cho BTC lúc **09:05 UTC**. Nến cần xem mở 08:00, đóng lúc 08:59:59.999 theo Binance. `bar_ts` bằng 08:00, `_ingested_at` có thể là 09:05:02. Nến 09:00 đang mở. Cutoff làm tròn xuống 09:00 loại nến đó.

| Bước | Mở file và tìm | Đầu vào → đầu ra |
|---|---|---|
| 1 | [cli.py](../src/ingestion/cli.py) và [config.py](../src/common/config.py) | Tham số CLI, [pipeline.yaml](../config/pipeline.yaml) và [CSV danh mục](../dbt/seeds/dim_asset_universe.csv) → job, lake, prefix, danh sách tài sản. BTC là ký hiệu nội bộ, BTCUSDT là cặp phía Binance. |
| 2 | [batch_runner.run](../src/ingestion/batch_runner.py) | Kiểm job, tạo `run_id`, khóa writer, mở run. `make_context` chốt danh mục, chính sách, cutoff và cửa sổ riêng từng mã. Replay đọc context đã lưu. |
| 3 | [market.py](../src/providers/market.py) → `probe`, `fetch_candles`, `Capture` | Chọn endpoint và instrument, kiểm listing, phân trang và thử lại. Lưu response trước khi phân tích. Tách lỗi từng host để hạn chế ảnh hưởng sang nguồn khác. |
| 4 | [batch_runner.publish](../src/ingestion/batch_runner.py) và [validator.py](../src/ingestion/validator.py) | Cả lần lấy mới và replay đọc lại archive qua `RawReplayCapture`. Kiểm đúng request, thời gian, giá, đơn vị, độ chính xác. Hàng lỗi có lý do để truy vết. |
| 5 | [schemas.py](../src/ingestion/schemas.py) và [lake_writer.py](../src/common/lake_writer.py) | Dict hợp lệ → schema Arrow → merge với partition cũ → ghi Parquet. Một partition có nhiều mã. Chỉ thay file sau khi ghi xong file tạm. |
| 6 | [audit.py](../src/ingestion/audit.py) và [state_store.py](../src/ingestion/state_store.py) | Kiểm kết quả ghi, ghi nhận task và mốc hợp lệ, kết thúc run, tạo `reports/<run_id>.json`. `finally` giải phóng state lock khi có exception. |

`publish` ở bước 4 thuộc ingestion. Phạm vi của nó dừng ở lake và state. Công bố bảng Gold cho dashboard là một bước khác trong [thiết kế Serving](dbt_medallion_design.md).

### Cách tính khoảng cần lấy

Đọc `asset_windows` trong `context.json` để biết yêu cầu thực tế. `windows` là cửa sổ khởi đầu dùng chung. Hai khái niệm khác nhau khi các mã có watermark khác nhau.

| Trạng thái trước khi chạy | Khoảng giờ UTC cho cutoff 09h | Kỳ vọng |
|---|---|---|
| BTC chưa có mốc | 168 giờ trước cutoff đến trước 09h | Có thể ít hơn 168 nếu mới niêm yết. Kiểm metadata listing |
| BTC có mốc mở nến 07h | [04h, 09h) do trừ 3 giờ từ 07h | 04–07h chồng lấn, 08h là khóa mới nếu lịch sử liên tục |
| Chạy lại với mốc 08h | [05h, 09h) | So 4 khóa cũ. Nếu giá trị giữ nguyên thì 0 khóa mới, receipt vẫn có thể được cập nhật |
| Backfill từ 22h hôm trước đến 02h | 22h, 23h, 00h, 01h | Bốn nến, hai partition. Không lùi mốc 08h |

Với nến ngày, dùng biên 00:00 UTC, khởi tạo 365 ngày và nhìn lại 5 ngày. Code chọn đầu cửa sổ tự động sớm hơn giữa `watermark - lookback` và `end - step`. Backfill có `--from` riêng. Sửa đổi cũ hơn lookback cần đối soát và bù chủ đích. `max(bar_ts)` đúng chưa loại trừ lỗ hổng ở giữa.

### Vì sao ba nguồn cần ba cách đọc?

| Nguồn | Đơn vị cần bảo vệ | Lỗi dễ mắc |
|---|---|---|
| Binance Spot | BTCUSDT, nến 1h và 1d, volume cơ sở BTC, quote USDT | Nhầm miligiây với giây hoặc lấy nến chưa đóng. Taker buy ratio phải chia hai đại lượng cùng đơn vị. |
| OKX Spot | BTC-USDT, `1Dutc` và `confirm=1` | So khác biên ngày hoặc ghi đè Binance. Giữ sàn trong khóa, đối chiếu từng ngày trùng nhau. Trường không được trả về giữ NULL. |
| DefiLlama | TVL tại lúc quan sát, phí và doanh thu trong 24h, 7d, 30d | Bốn phản hồi bulk cho protocols, chains, fees, revenue. Map bằng cấu hình, kiểm parent và nhánh con để tránh cộng lặp. Tổng thiếu thành phần giữ NULL và trạng thái. |

Ví dụ một giao thức có phí 100 USD và phần thu về 20 USD. Hai số đo hai ý nghĩa, không cộng thành 120 USD. Nếu chỉ biết một nhánh đóng góp 20 USD trong hai nhánh cần tính, lưu subtotal để điều tra. Không công bố 20 USD như tổng đầy đủ. Không suy ra snapshot ngày hôm qua bằng cách gọi API hiện tại với cutoff cũ.

### Đọc YAML cấu hình và kiểm lỗi mạng

Trong [pipeline.yaml](../config/pipeline.yaml), mỗi nhóm là một mapping. Ví dụ `windows.hourly_init_hours` trong cách viết tắt tương ứng `values["windows"]["hourly_init_hours"]` trong `make_context`. Phân biệt ba nhóm khi sửa cấu hình.

| Nhóm | Giá trị trong file | Cần kiểm gì sau khi đổi? |
|---|---|---|
| `universe` | CSV, 50 mã, danh sách smoke | Thay thành viên hoặc mapping có tạo đúng phiên bản? Thử mã rời và quay lại. |
| `providers` | Tối đa 6 worker, timeout 20 giây, `max_retries: 4`, ngân sách weight | Worker giới hạn số việc đồng thời. Ngân sách API giới hạn lượng request theo trọng số. Tăng worker chưa chắc rút ngắn lượt chạy. |
| `windows` và `thresholds` | 168 giờ / 365 ngày ban đầu, lookback 3 giờ / 5 ngày, ngưỡng lệch giá 1% | Đếm lại khoảng cần lấy, so những cặp thực sự khớp. Vượt ngưỡng là tín hiệu cần kiểm tra. |

`schedule` chỉ mô tả lịch dự kiến. File YAML không tự tạo DAG. `state.table_prefix` mặc định rỗng, nên khi tiếp tục bộ 50 mã đã nghiệm thu phải truyền đúng prefix như ví dụ CLI.

Khi gặp lỗi, tra manifest theo label và lần thử. Tôn trọng `Retry-After`, đối chiếu giới hạn theo host trong [provider](../src/providers/market.py) và [bộ điều tiết](../src/common/rate_limit.py). Đừng coi lần HTTP 200 cuối cùng là bằng chứng đủ mọi trang. Kiểm khóa đầu, khóa cuối, số mốc phân biệt và khoảng chưa niêm yết.

## Trình tự một lượt ghi

Mở [run và publish](../src/ingestion/batch_runner.py). Đọc `run()` như phần quản lý vòng đời và `publish()` như phần chuyển bằng chứng đã lưu thành dữ liệu có khóa. Sơ đồ rút gọn dưới đây giả định một lượt không gặp lỗi. Nhánh lấy mới gọi provider. Nhánh replay dùng archive có sẵn.

```mermaid
sequenceDiagram
    participant C as CLI
    participant R as batch_runner
    participant S as StateStore
    participant P as market.py
    participant L as Lake
    participant V as Validator
    C->>R: job, config, phạm vi
    R->>L: Khóa writer cục bộ
    R->>S: acquire, kiểm lake_id, begin run
    alt Lấy mới
        R->>S: Đọc watermark và ghi nhận danh mục
        R->>L: Lưu context.json
        R->>P: probe theo từng cửa sổ
        loop Từng response HTTP kể cả lần retry
            P->>L: Ghi body, envelope và manifest
        end
        P-->>R: Kết quả khảo sát nguồn
        R->>L: Lưu source-report.json
    else Replay
        R->>L: Đọc context và báo cáo nguồn gốc
    end
    R->>L: Kiểm toàn bộ manifest trước khi merge
    loop Từng mã và dataset
        R->>V: Payload và thông tin lần nhận
        V-->>R: Hàng hợp lệ, hàng loại, profile
        R->>L: Ghi quarantine nếu có
    end
    loop Từng dataset và ngày
        R->>L: Merge rồi thay partition khi cần
    end
    R->>L: Audit và đọc mốc mới nhất
    loop Từng task
        R->>S: Ghi task và mốc đủ điều kiện
    end
    R->>S: finish run
    R->>L: Lưu báo cáo kết quả
    R->>S: Giải phóng advisory lock
    R-->>C: Trả report sau khi thoát khóa file
```

### Bốn biến quan trọng trong publish

| Biến | Khóa hoặc cấu trúc | Lý do cần nó |
|---|---|---|
| `archive.records` | Label như `binance/BTCUSDT/1h/0` → lần thử cuối | Chọn đúng phản hồi của trang. Manifest vẫn giữ lịch sử các lần thử có response. |
| `groups` | `(dataset, ngày)` → rows, schema, keys | BTC và ETH cùng ngày có thể chung một file. Gom trước để không viết lại file cho từng mã. |
| `pending` | Các cặp `(task, latest)` | Giữ ứng viên watermark trong RAM khi chưa biết kết quả ghi và audit. |
| `committed` | `(symbol, dataset)` → bộ đếm | Tách kết quả từng mã sau khi đã ghi chung file. Tên biến nói về merge Parquet, transaction state diễn ra sau. |

Ví dụ BTC có nến 23h và 00h, ETH có nến 00h của cùng dataset. Kết quả là **ba dòng, hai nhóm ngày, hai task**. Nếu ghi ngày sau thất bại, ngày trước có thể đã được thay. `failed_datasets` khiến các task của dataset đó được đánh dấu lỗi kể cả khi một số dòng đã ghi. Một dataset khác đã audit đạt vẫn có thể tiến mốc riêng.

### Từ response đến một hàng có kiểu

| Chặng | Biểu diễn | Phép kiểm trên ví dụ |
|---|---|---|
| [Capture.get](../src/providers/market.py) | Bytes đã giải mã HTTP | Lưu bytes, thời điểm nhận, URL và hash trước khi parse. Timeout trước khi có response không tạo được body để lưu. |
| [RawReplayCapture](../src/ingestion/batch_runner.py) | Bản ghi manifest và body | Kiểm nguồn, instrument, thứ tự retry, đúng run và phiên bản danh mục khi có. Hash đúng vẫn có thể trỏ nhầm endpoint. |
| [validate_candles](../src/ingestion/validator.py) | Một cặp `(raw, record)` | `raw[0]` là epoch ms. Kiểm nến thuộc khoảng yêu cầu và đã đóng trước receipt. |
| [CandleBar](../src/ingestion/schemas.py) | Đối tượng Pydantic | `"600"` và `"1000"` thành Decimal. Taker quote vượt quote tổng là lỗi. |
| [CANDLE_ARROW_SCHEMA](../src/ingestion/schemas.py) | Cột Arrow | Tiền dùng `decimal128(38,18)`. Timestamp lưu độ chính xác microsecond và múi giờ UTC. Thời điểm nguồn vẫn được giải từ ms. |
| [LocalLakeWriter.merge](../src/common/lake_writer.py) | Parquet ZSTD | So theo khóa, sắp thứ tự, tạo bảng Arrow và ghi file nếu có thay đổi. |

**Cách đọc retry.** Với `max_retries=4`, một lời gọi có thể thử tối đa năm lần kể cả lần đầu. `TransportError` và HTTP 429/500/502/503/504 đi qua các nhánh khác nhau. Khi chưa có hướng dẫn riêng, khoảng đợi tăng theo `2 ** attempt`. `Retry-After` vượt 60 giây khiến host bị chặn cho lượt đó. Một label có hai response 429 rồi 200 chỉ cung cấp một trang thành công. Đếm số dòng manifest để suy ra số nến sẽ sai.

### Thử xung đột A, A, B ngay trong bộ nhớ

Bài tập gọi validator thật với giá giả lập, không tạo HTTP client, file lake hoặc kết nối PostgreSQL. Mở PowerShell tại root với venv đã cài dependency. Metadata mô phỏng chỉ đủ cho validator, không dùng để kiểm hash hay replay.

```powershell
@'
from datetime import UTC, datetime
from src.ingestion.validator import validate_candles

start = int(datetime(2026, 12, 5, 8, tzinfo=UTC).timestamp()) * 1000
end = start + 3_600_000
meta = dict(received_at="2026-12-05T09:05:02+00:00", run_id="demo",
            body_sha256="0" * 64, business_raw_file="fixture.jsonl.gz")
a = [start, "100", "105", "98", "102", "10", end - 1,
     "1000", 42, "6", "600", "0"]
b = a.copy()
b[4] = "103"

for batch in ([a], [a, a], [a, a, b]):
    rows, rejected, profile = validate_candles(
        {"symbol": "BTC"}, "binance", "1h",
        [(raw, meta) for raw in batch], start, end
    )
    print(len(rows), len(rejected), profile["publication_status"])
'@ | .local/ci-venv/Scripts/python.exe -B -
```

| Đầu vào cùng mốc 08h | Hàng hợp lệ | Hàng loại | Trạng thái | Giải thích |
|---|---:|---:|---|---|
| A | 1 | 0 | `ok` | Đủ một giờ và đúng miền giá trị |
| A, A | 1 | 0 | `ok` | Hai bản trùng nội dung thu về một khóa |
| A, A, B | 0 | 3 | `error` | Cùng lô có giá đóng 102 và 103. Validator loại toàn nhóm để tránh chọn theo thứ tự phản hồi |

Nếu B đến ở **lượt sau**, đứng riêng và có receipt mới hơn, writer có thể nhận bản sửa đó. Nếu B có cùng receipt với A đã lưu mà giá trị khác, writer báo xung đột. Đây là lý do phải đọc cả validator lẫn writer khi giải thích chống trùng.

## Đọc trạng thái mà không nhầm với chất lượng

| Giá trị | Xảy ra khi nào? | Tác động |
|---|---|---|
| `ok` | Nến hợp lệ, đủ tập khóa kỳ vọng hoặc tạo được dòng snapshot | Khi audit đạt và có mốc, task có thể nâng watermark. Snapshot vẫn có thể thiếu một metric. |
| `empty` | Không có hàng hợp lệ và không còn giờ/ngày kỳ vọng bị thiếu, chẳng hạn cửa sổ trước listing OKX | Tính vào nhóm hoàn tất nhưng không có mốc mới |
| `not_configured` | Seed không có cặp cho nguồn | Loại khỏi mẫu số kiểm độ phủ cấu hình |
| `stale` | Nguồn có nến đóng nhưng trễ quá ngưỡng hoặc instrument có trạng thái ngừng phù hợp | Không nâng mốc. Validator trả danh sách rỗng khi phát hiện nguồn stale. State có thể đánh dấu mốc cũ là stale. |
| `error` | Gap, hàng bị loại, lỗi nguồn, merge, audit hoặc state | Không đề xuất nâng mốc cho task lỗi. Hàng hợp lệ của task có gap vẫn có thể đã vào Bronze. |

**Ví dụ 196/197.** Nếu 196 task đạt và một task bị gap, tỷ lệ ≈ 99,49% vượt ngưỡng 90% trong cấu hình. `completeness_gate_passed` vẫn có thể là true trong khi cả run là `partial` do có task lỗi. Lỗi không được xử lý bên trong task có thể đi ra nhánh exception của `run()` và ghi `failed`. Cần đọc `errors`, `tasks` và `assessment` cùng nhau.

**Ba phép đo thời gian.** Validator so độ trễ của nguồn với cuối cửa sổ đã yêu cầu. `freshness()` so mốc trong lake với giờ thực lúc audit. dbt kiểm thời điểm nến đóng so với receipt và mốc tham chiếu. Ví dụ lúc 11:05 UTC, nến 1h kỳ vọng mở 10h. Lake dừng ở 08h thì `lag_intervals=2`. Replay lịch sử có thể đúng tuyệt đối nhưng vẫn trễ hai giờ. Mã mất hoàn toàn khỏi lake có thể không xuất hiện trong map freshness, nên đối chiếu thêm danh sách mã kỳ vọng.

**Phân biệt ba checksum.** Hash body trả lời phản hồi có còn nguyên vẹn. Hash file cho biết byte Parquet có đổi. Hash nghiệp vụ loại trường bắt đầu bằng `_` rồi sắp theo khóa toàn cục để so kết quả. `raw_fields_json` vẫn nằm trong phép so nghiệp vụ. Cùng giá đóng chưa chắc đã cùng hash nếu trường khác đổi. Xem [cách audit dùng cache](../src/ingestion/audit.py).

<a id="gap-repair"></a>
## Phục hồi nến trong v0.0.5.2

Nến đóng dùng khóa `(symbol, venue, interval, bar_ts)` với giờ mở UTC. Một lần sửa nhắm đến `[bar_ts, bar_ts + interval)`. `observed_watermark` cho biết mốc đã thấy. `complete_watermark` dừng trước khoảng thiếu đầu tiên và có thể là NULL. Migration 004 chỉ khởi tạo từ `last_bar_ts` cho dòng cũ chưa có mốc quan sát.

1. [Repair](../src/ingestion/gap_repair.py) kiểm tra đúng một nến Bronze có giá đóng dương. Nếu chưa có, [replay](../src/ingestion/replay.py) tìm archive đã xác minh cho đúng khóa. Chỉ chuyển sang API khi Raw không bao phủ. Lỗi đọc hoặc kiểm tra archive được ghi nhận để thử lại.
2. Sau khi bù vào Bronze, `known_gaps.status` chuyển thành `RESOLVED` và `detail.recovery` là `BRONZE_RECOVERED`. Lượt nạp đủ danh mục theo giờ, ngày hoặc toàn bộ mới thay đổi mẫu số coverage. Backfill và replay riêng vẫn để lại báo cáo theo run.
3. [Publisher](../src/load/wap.py) đối chiếu khóa với view đang phục vụ và kiểm giá đóng dương. Nến OKX ngày dùng `okx_close`. Khi khớp, `detail` lưu `SERVING_VERIFIED`, `verified_release_id`, `verified_at` và `verified_close`. Nến ngoài cửa sổ Serving có thể chỉ được xác nhận đến Bronze.

Bằng chứng theo release là lịch sử. Sau rollback cần đối chiếu lại khóa trên bản hiện hành. Khi chuẩn bị dữ liệu nghiên cứu, kiểm cả số khóa, giá trị và thời điểm công bố của đúng phiên bản.

## Khi nào được nâng watermark?

[Khóa file](../src/common/lock.py) bảo vệ lake. Advisory lock PostgreSQL bảo vệ phiên ghi ingestion dùng chung database. `.lake-id` gắn lake với state để phát hiện mount nhầm. Sau khi merge và audit, [StateStore](../src/ingestion/state_store.py) ghi task và mốc tương ứng trong transaction. `GREATEST(mốc_cũ, mốc_đề_xuất)` giữ mốc không lùi khi bù quá khứ. Mã hoặc dataset có lỗi không được tự nâng qua phần thiếu.

**Đọc lại** và **ghi lại** là hai quyết định riêng. Retry HTTP tạo thêm bằng chứng Raw. Khi merge Bronze, cùng khóa và cùng dữ liệu nghiệp vụ với receipt mới chỉ làm mới dấu vết. Một bản sửa mới hơn được thay thế. Hai giá mâu thuẫn cùng khóa trong một lô phải được kiểm tra trước khi chọn bản ghi.

| Điểm gián đoạn | Còn lại gì? | Cách xác minh và phục hồi |
|---|---|---|
| API lỗi hoặc thiếu trang | Raw của lần thử nếu nhận response, báo cáo nguồn | Kiểm status, khoảng thời gian và số trang. Chỉ replay khi có đủ bằng chứng, nếu thiếu phải lấy lại đúng khoảng. |
| File tạm chưa thay partition | Partition cũ và mốc cũ | Sửa lỗi ghi, chạy lại cùng cửa sổ. Kiểm khóa và số hàng. |
| Đã thay Parquet, chưa commit state | Dữ liệu có thể đi trước mốc | Retry đọc chồng lấn, đối chiếu theo khóa. Tránh tự đặt mốc bằng timestamp hiện tại. |
| Replay cũ sau khi sàn đính chính | Bronze đang có receipt mới hơn | Bản cũ phải bị bỏ qua. So giá trị và receipt, kiểm watermark không lùi. |

**Vì sao giữ ba loại lưu trữ?** JSONL nén giữ nguyên phản hồi để đổi parser và điều tra. Parquet có kiểu và cột để DuckDB đọc có chọn lọc. PostgreSQL cung cấp transaction, khóa và lịch sử xử lý giữa các tiến trình. Ghi thành công một file chỉ bảo đảm ranh giới file đó. Khi cần đối soát toàn lake, chờ writer hoàn tất.

## Hợp đồng dữ liệu

| Mục | Quyết định |
|---|---|
| Grain nến | Một `(symbol, venue, interval, bar_ts)` trong từng dataset |
| Grain DefiLlama | Một `(symbol, snapshot_dt)`; 7 metric cùng metadata completeness |
| Thời gian | UTC, cửa sổ `[from, to)`, `bar_ts` là giờ/ngày mở nến |
| Nến đóng | Binance close time đúng `bar_ts + step - 1ms`, đã qua thời điểm nhận; OKX `confirm=1`, hết interval |
| Precision | `Decimal` → Arrow/DuckDB `DECIMAL(38,18)`, tối đa 20 chữ số phần nguyên và 18 phần lẻ; vượt giới hạn thì reject, không làm tròn |
| Trường nguồn | `raw_fields_json`: 12 trường Binance, 9 trường OKX; không suy ra trade count/taker của OKX |
| Raw checksum | SHA-256 của **HTTP-decoded body bytes trước parse**, lưu base64 trong envelope JSONL.gz; không hash lại JSON sau serialize |
| Provenance | `_ingested_at` là receipt gốc; `_run_id`, `_body_sha256`, `_raw_file`. DefiLlama dùng JSON map hash/path của 4 response trong hai trường cuối |
| Snapshot DefiLlama | Ngày nhận UTC; giữ `metrics_json` (value/status/subtotal/missing sources), `source_metadata_json` (identity, mcap/flag nếu nguồn có). Không phải historical point-in-time |
| NULL | `partial`, `unavailable`, `source_unavailable`, `not_configured` giữ total NULL; zero thật giữ zero |
| Partition | Nến theo ngày UTC của `bar_ts`; snapshot theo `snapshot_dt` |
| Lookback | Từng mã **và từng dataset** độc lập: 3 giờ hoặc 5 ngày trước watermark; lần đầu 168 giờ / 365 ngày |

Scale 9/10 cũ không chứa đủ giá/volume OKX thực tế. `DECIMAL(38,18)` thay thế hợp đồng đó cho local; chưa tuyên bố tương đương mọi kiểu số trên BigQuery/cloud.

## Version danh mục

Loader chốt snapshot đủ 50 mã trước khi lọc `--symbols`. Thay đổi mapping hoặc thành viên tạo version mới. Snapshot bất biến ở `lake/universe/versions/<version>.json`. PostgreSQL ghi selection khi quan sát cấu hình và cung cấp khoảng hiệu lực qua `state.<prefix>universe_membership`. Lượt A → B → A có hai version và ba lần chọn. Selection ghi trước khi fetch, kết quả hoàn thành nằm trong run/task log.

Mã mới bắt đầu bằng initial window. Mã rời giữ toàn bộ dữ liệu và watermark. Mã quay lại với cùng identity dùng watermark đã lưu. Replay lấy mapping từ context của lượt gốc và giữ selection hiện hành. Mã tái sử dụng ticker cần xác minh identity trước khi nối chuỗi. [Code](../src/ingestion/universe.py) · [Migration](../sql/state/002_universe_history.sql) · [Kiểm thử đổi danh mục](../tests/integration/test_phase1a_pipeline.py)

## Xem Raw BTC

Các ví dụ đọc file từ root repo bằng môi trường Python local. Dùng bộ chứng cứ lịch sử bên dưới nếu còn trên máy. Trên bộ khác, thay đường dẫn, run và ngày bằng giá trị thực từ manifest. Không cần kết nối mạng hay warehouse.

Lake trên host: **`.local/phase1a/2026-12-05/lake`**. Đây là thư mục lake thực tế khởi tạo từ bộ 50 mã ngày `05/12` và đã bù dữ liệu tới `2026-12-12` (`683` Raw `JSONL.gz`, `761` file Parquet / `53.177` dòng Bronze); `.local/lake` là mount mặc định khác.

| Vùng | Mục đích |
|---|---|
| `raw/source=binance/dataset=ohlcv_1h/dt=2026-12-05/` | Envelope của HTTP response Binance 1h |
| `raw/source=binance/dataset=ohlcv_1d/dt=2026-12-05/` | Envelope Binance 1d |
| `raw/source=okx/dataset=ohlcv_1d/dt=2026-12-05/` | Envelope OKX 1d |
| `raw/source=defillama/dataset={protocols,chains,fees,revenue}/dt=2026-12-05/` | 4 response bulk, chứa cả những hàng ngoài 50 mã được map |
| `.runs/20261205T025645-45d3cea6ac/manifest.jsonl` | Mỗi dòng ghi URL/status/hash và đường dẫn response |
| `.runs/<run_id>/context.json` | Cửa sổ, danh mục/mapping và policy thực sự dùng |
| `.runs/<run_id>/raw/<uuid>.json.gz` | Bản lưu HTTP-decoded body cho công cụ probe cũ |
| `bronze/<dataset>/dt=YYYY-MM-DD/part-0.parquet` | Dòng đã validate, merge theo khóa; đây là đầu vào dbt Bronze |
| `universe/versions/uv1_<hash>.json` | Snapshot danh mục bất biến của các lượt dùng ingestion mới |

`dt` của Raw là **ngày nhận response**, không phải ngày mở nến. Một Raw response có thể chứa 168 giờ hoặc nhiều ngày. Bronze nến dùng ngày UTC của `bar_ts`, nên dữ liệu của một Raw có thể đi vào nhiều partition.

### “Raw của Raw” là gì?

Envelope `.jsonl.gz` có đúng hai vùng chính: `meta` và `body_b64`. `body_b64` mã hóa bytes response **sau HTTP decoding, trước parse JSON**; gzip bên ngoài là nén lưu trữ. SHA-256 tính trên bytes này, không phải JSON serialize lại.

Vì vậy không đọc envelope thành một bảng OHLCV rồi dùng `meta`/`body_b64` làm cột giá. Cần giải envelope → đọc mảng/object nguồn → map field. `LocalLakeWriter.read_raw()` đã giải gzip/base64 và kiểm checksum giúp bạn.

Tên file hiện có dạng `<uuid>.json.jsonl.gz`; tìm bằng manifest thay vì đoán tên. Bản `.runs/.../raw/*.json.gz` là body JSON trực tiếp sau giải gzip, không có envelope. Hai bản cùng HTTP body phục vụ đường replay/probe tương thích, không phải hai tập nến để cộng lại.

### Xem một Raw BTC và các field nguồn

Chạy trong PowerShell từ root repo:

```powershell
@'
import json
from decimal import Decimal
from pathlib import Path
from src.common.lake_writer import LocalLakeWriter

lake = Path('.local/phase1a/2026-12-05/lake')
run = lake / '.runs/20261205T025645-45d3cea6ac'
records = [json.loads(line) for line in (run / 'manifest.jsonl').read_text().splitlines()]
record = next(r for r in records if r['label'] == 'binance/BTCUSDT/1h/0' and r['status'] == 200)
meta, body = LocalLakeWriter.read_raw(lake / record['business_raw_file'])
rows = json.loads(body, parse_float=Decimal)
names = ['open_time_ms', 'open', 'high', 'low', 'close', 'base_volume',
         'close_time_ms', 'quote_volume', 'trade_count', 'taker_buy_base',
         'taker_buy_quote', 'unused']
print('Raw:', record['business_raw_file'])
print('Received:', meta['received_at'], 'Run:', meta['run_id'])
print('Universe:', meta.get('universe_version', 'legacy: xem context.json'))
print('Rows:', len(rows))
print(json.dumps(dict(zip(names, rows[-1], strict=True)), indent=2, default=str))
'@ | .local/ci-venv/Scripts/python.exe -
```

Map field không suy diễn theo vị trí giống nhau giữa hai sàn:

| Index | Binance 12 field | OKX 9 field |
|---:|---|---|
| 0 | Open time, epoch ms | Open time, epoch ms |
| 1–4 | Open/high/low/close | Open/high/low/close |
| 5 | Base volume | Base volume của spot |
| 6 | Close time ms | `volCcy`, giữ thành `volume_ccy` |
| 7 | Quote volume | `volCcyQuote`, giữ thành `quote_asset_volume` |
| 8 | Trade count | `confirm`; chỉ nhận `1` |
| 9–10 | Taker buy base/quote | Không có; Bronze giữ NULL |
| 11 | Trường dự phòng | Không có |

Với DefiLlama đổi label thành `defillama/chains`, `defillama/protocols`, `defillama/fees` hoặc `defillama/revenue`. Sau decode, list là tập hàng; object fees/revenue có list ở `payload['protocols']`. In `sorted(row.keys())` và tối đa 1–2 hàng đã chọn để xem shape, không cần dump toàn bộ bulk.

### Xem tên và kiểu cột mà dbt sẽ đọc

Ví dụ chỉ đọc một partition nhỏ bằng DuckDB in-memory:

```powershell
@'
import duckdb
path = '.local/phase1a/2026-12-05/lake/bronze/binance_ohlcv_1h/dt=2026-12-05/part-0.parquet'
with duckdb.connect(':memory:') as connection:
    connection.execute('SET threads=1')
    print(connection.execute('DESCRIBE SELECT * FROM read_parquet(?)', [path]).fetchall())
    print(connection.execute('SELECT symbol,bar_ts,close,_run_id,_raw_file FROM read_parquet(?) WHERE symbol=? ORDER BY bar_ts LIMIT 2', [path, 'BTC']).fetchall())
'@ | .local/ci-venv/Scripts/python.exe -
```

Đọc schema Parquet bằng PyArrow cũng được: `pyarrow.parquet.ParquetFile(path).schema_arrow`. Dùng `ParquetFile` khi kiểm một file để không trộn cột Hive partition với cột nằm bên trong file.

Giá/volume là `DECIMAL(38,18)`, timestamp là UTC; `dt` có thể được reader thêm từ đường dẫn Hive. File schema canonical nằm trong `src/ingestion/schemas.py`.

### Truy ngược một dòng Bronze về Raw

1. Lấy `_raw_file`, `_body_sha256`, `_run_id` từ dòng Bronze.
2. Với nến, mở `lake / _raw_file` bằng `LocalLakeWriter.read_raw()` và so hash.
3. Chọn nến nguồn có open time tương ứng `bar_ts`; xem `raw_fields_json` để đối chiếu đủ 12/9 field.
4. Đọc `.runs/<_run_id>/context.json` để biết cửa sổ/mapping. Lượt mới có `universe_version`, `universe_snapshot` và `universe_selection`; lượt cũ vẫn đọc được nhưng không được tự gán version hiện tại cho nó.
5. Với DefiLlama, `_raw_file` và `_body_sha256` là **JSON map 4 nguồn**. Giải `json.loads`, kiểm từng response; `metrics_json` cho biết phép tổng hợp và trạng thái từng metric.

Nhiều nến cùng response dùng chung body hash vì hash được tính trên cả phản hồi.

**Bài kiểm tra chéo.** Từ root project, chạy đoạn sau trong PowerShell với cùng bộ lake. Truy vấn giới hạn ở hai nến BTC.

```powershell
@'
import json
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import duckdb
from src.common.lake_writer import LocalLakeWriter

lake = Path(".local/phase1a/2026-12-05/lake")
path = lake / "bronze/binance_ohlcv_1h/dt=2026-12-05/part-0.parquet"
with duckdb.connect(":memory:") as con:
    btc = con.execute("""
        select symbol, bar_ts, close, _run_id, _raw_file, _body_sha256
        from read_parquet(?) where symbol = 'BTC'
        order by bar_ts limit 2
    """, [str(path)]).fetchall()

assert len(btc) == 2, "Expected two BTC candles"
for symbol, bar_ts, price, run_id, file, expected_hash in btc:
    meta, body = LocalLakeWriter.read_raw(lake / file)
    assert sha256(body).hexdigest() == expected_hash
    assert meta["run_id"] == run_id
    rows = json.loads(body, parse_float=Decimal)
    open_ms = int(bar_ts.timestamp()) * 1000
    matches = [row for row in rows if int(row[0]) == open_ms]
    assert len(matches) == 1
    assert Decimal(matches[0][4]) == price
print("Matched BTC candles:", len(btc))
'@ | .local/ci-venv/Scripts/python.exe -B -
```

Truy bằng đường dẫn của chính hàng đang kiểm vì một lần cập nhật có thể đã thay receipt của nến cũ. Bài tập này kiểm giá đóng và nguồn gốc hai nến, chưa kiểm toàn bộ OHLCV.

## Khả năng lấy lịch sử DefiLlama

Kiểm tra mẫu ngày 26/12/2026 qua [API công khai](https://api-docs.defillama.com/), chỉ đếm trong bộ nhớ. Cửa sổ UTC tính cả hai đầu là 05/03–04/12/2025 và 26/03–25/12/2026. Mỗi ngày có giá trị khác NULL được tính một lần, kể cả giá trị 0.

| Dữ liệu | Đường dẫn trên `api.llama.fi` | Kết quả mẫu |
|---|---|---|
| TVL chain | `/v2/historicalChainTvl/Ethereum` | ETH đủ 275/275 ngày mỗi cửa sổ. DOT có lịch sử với Polkadot nhưng cần xác minh mapping bulk. |
| TVL protocol | `/protocol/{slug}` | `aave` và `uniswap` đủ 275/275 ngày mỗi cửa sổ. |
| Phí và doanh thu | `/summary/fees/{slug}?dataType=dailyFees` hoặc `dailyRevenue` | `ethereum`, `aave`, `uniswap` đủ 275/275 ngày cho cả hai chỉ số mỗi cửa sổ. `metis` có phí, doanh thu trả HTTP 400. |

Mẫu khảo sát trên dùng 24 chain, 15 protocol và 11 mã chưa ánh xạ. Chuỗi hồi cứu có thể khác số liệu bulk, đặc biệt khi giao thức có nhiều nhánh con. Kiểm tra phạm vi của parent và child trước khi cộng.

## Lịch sử DefiLlama theo ngày UTC

Có hai cách thu thập độc lập. [Luồng snapshot](../src/ingestion/defillama_snapshot.py) giữ những gì hệ thống đã thấy. [Luồng lịch sử](../src/ingestion/defillama_history.py) hỏi lại nhà cung cấp về các ngày đã qua. Lệnh `backfill` nến không xử lý lịch sử DeFi.

| Thuộc tính | Bản chụp thực thu | Lịch sử hồi cứu |
|---|---|---|
| Đầu vào | Bốn phản hồi bulk hoặc bản chụp host được nhập sau | TVL chain hoặc protocol, phí và doanh thu theo ngày |
| Khóa | `symbol, snapshot_dt` theo ngày nhận UTC | `symbol, metric_date` theo ngày chỉ số UTC |
| Đường ghi | Raw → Bronze `defillama_daily` → Silver → `fact_protocol_fundamental` | `history/defillama/<D>/history.parquet` → `fact_defillama_history` |
| Mốc cập nhật | Theo luồng ingestion, có state và watermark | Thư mục theo ngày chốt D, không tăng watermark snapshot |
| Dùng cho | Điểm cơ bản khi đủ mới và đúng thời điểm | Phân tích lịch sử, độ phủ, tổng 7 và 30 ngày |

**Daily và snapshot.** Sau khi nhập bản chụp chờ, `daily` chỉ bỏ qua API bulk nếu tệp Bronze hôm nay có đúng một khóa cho mỗi mã cần lấy và các watermark đã đạt đầu ngày UTC. Báo cáo ghi `fundamentals_skipped_same_utc_day`. Khi cần chủ động thu lại, CLI hỗ trợ `--force-fundamentals`. Cờ này không khôi phục ngày đã mất.

**History và ngày chốt D.** [DAG History](../infra/dags/crypto_quant_defillama_history.py) có thể chạy lại từ phản hồi đã xác minh trong `.staging/D`. Từng lượt tải giới hạn 60 yêu cầu/phút, timeout đọc 30 giây và tối đa 4 lần thử lại cho lỗi vận chuyển hoặc HTTP 429, 500, 502, 503, 504. Khi nguồn yêu cầu đợi trên 60 giây, lượt tải dừng. Để kiểm tra mạng, phân biệt số tệp tải mới và dùng lại trong `defillama_history_complete`. Nếu đã có thư mục D hoàn chỉnh, việc xác minh lại có thể không gọi HTTP.

1. Chỉ lấy ngày đã đóng trong `[D−119, D)`. Mã dùng `chain_name` hoặc `tvl_slug` cho TVL, `fees_slug` cho phí và doanh thu. Kiểm trùng ngày và biên UTC. Giữ riêng thời điểm nhận `_ingested_at`.
2. Ghi phản hồi nén, metadata và checksum vào vùng tạm. Một metric có thể là `ok`, `unmapped`, `unavailable`, `empty` hoặc `missing`. Giá trị 0 hợp lệ khác với NULL. Nếu ngày cuối không có quan sát nào cho một trong ba loại chỉ số, task dừng trước khi đưa thư mục mới vào sử dụng.
3. Nếu có bản D−1, giữ hàng trùng ngày và thời điểm nhận khi ánh xạ không đổi, kể cả giá trị thiếu. Dữ liệu bổ sung muộn có thể cần đối soát riêng. Khi thư mục D đã tồn tại, kiểm manifest và seed rồi dùng lại. Sai checksum làm task dừng. Không ghi đè bản lỗi.
4. [Model lịch sử](../dbt/models/gold/fact_defillama_history.sql) dùng 29 ngày đầu làm đầu vào cho tổng trượt. Thiếu một ngày có số liệu trong cửa sổ thì tổng tương ứng giữ NULL. [Test dbt](../dbt/tests/assert_defillama_history.sql) kiểm đủ một dòng mỗi mã đang hoạt động mỗi ngày trong `[D−90, D)` và ngày giá cuối bằng D−1.

Ví dụ D là 27/12/2026. 50 mã tạo 5.950 dòng đầu vào và 4.500 dòng đầu ra từ 28/09 đến hết 26/12. Đếm khóa riêng với số hàng có đủ chỉ số. [Kiểm thử](../tests/unit/test_defillama_history.py) mô phỏng lỗi HTTP, chạy lại, chuyển ngày và tệp hỏng.


## Chụp DefiLlama khi Docker tắt

[Script Windows](../scripts/defillama_task.ps1) chỉ tạo bản xem trước trong bộ nhớ. Chạy `$task = ./scripts/defillama_task.ps1` từ gốc repo để kiểm tra `$task.Actions` và `$task.Triggers`. Chưa đăng ký lịch. Mẫu đề xuất chạy 00:15 UTC (07:15 Việt Nam), thử lại 3 lần cách nhau 15 phút khi lỗi và bỏ lượt chạy chồng. Máy tắt cả ngày UTC thì mất ngày đó.

**Bước 1 · Lưu Raw.** Lệnh dưới đây gọi API thật khi được thực thi. Dùng Python của dự án có đủ thư viện trong `requirements.txt`. Không cần PostgreSQL hay Airflow.

```powershell
.local/ci-venv/Scripts/python.exe -B -m src.ingestion.defillama_snapshot capture --lake-uri .local/phase1a/2026-12-05/lake
```

Chỉ lấy protocols, chains, fees và revenue. Sau khi cả bốn phản hồi hợp lệ, cùng ngày UTC và khớp checksum, script tạo `defillama_snapshots/YYYY-MM-DD.json` trong lake. Chạy lại cùng ngày lấy lại đường dẫn archive. Nếu phản hồi rỗng, lỗi hoặc vắt qua nửa đêm, Raw vẫn còn nhưng lượt đó không vào hàng chờ. Chạy lại để chụp ngày hiện tại.

**Bước 2 · Nạp Bronze.** Khi được phép ghi, build lại image chứa module mới, kiểm tra warehouse và khóa theo [runbook Docker](docker-local.md). Dùng đúng mount lake ở bước 1. Trong runtime, chạy lệnh riêng dưới đây trước lượt `daily` hoặc `all`. Hai lệnh đó không tự quét hàng chờ.

```bash
python -m src.ingestion.defillama_snapshot import-pending --lake-uri file:///data/lake --state-table-prefix p1a50_
```

Import theo ngày tăng dần, dùng mapping đã lưu và replay không gọi HTTP. Tệp có `imported_by` là lượt đã hoàn tất. Khi lỗi, xem report theo run ID, khắc phục rồi chạy lại. Khóa `(symbol, snapshot_dt)` và thời gian nhận bảo vệ bản mới hơn cùng ngày. Sau import cần chạy dbt để cập nhật Silver và Gold. Hàng chờ chỉ có dữ liệu từ ngày bắt đầu chụp.

## CLI và replay

Chỉ `audit` là thao tác đọc lake. Các lệnh mẫu còn lại ghi dữ liệu. Mốc ngày và prefix trong từng ví dụ thuộc các bối cảnh khác nhau. Khi chạy tiếp một lake, giữ cùng prefix cho mọi lệnh ghi. Không dùng cutoff cũ cho lượt cập nhật mới.

Lệnh dưới đây chạy **trong runtime container**, mount lake ghi được tại `/data/lake` và nhận owner environment đúng project. Xem caps/mount ở [runbook](docker-local.md#ingestion-phase-1a). Không chạy đồng thời writer khác.

```sh
# Ví dụ lịch sử trên 50 mã. Lần đầu lấy 168h/365d, lần sau dùng watermark.
python -m src.ingestion.cli all --to 2026-12-05T02:00:00Z --state-table-prefix p1a50_
python -m src.ingestion.cli hourly --symbols BTC,ETH --state-table-prefix p1a50_
python -m src.ingestion.cli daily --state-table-prefix p1a50_

# Backfill nến, không phải backfill TVL.
python -m src.ingestion.cli backfill --state-table-prefix p1a50_ --symbols BTC --dataset binance_1h \
  --from 2026-12-04T22:00:00Z --to 2026-12-05T02:00:00Z

# Replay giữ context và receipt gốc; không tạo HTTP client.
python -m src.ingestion.cli replay-from-raw \
  --replay-run /data/source/.runs/20261205T025645-45d3cea6ac \
  --source-lake /data/source --state-table-prefix p1areplay_

# Chỉ đọc Parquet, không cần login PostgreSQL.
python -m src.ingestion.cli audit --lake-uri file:///data/lake
```

Replay sang lake khác: mount nguồn chỉ đọc và dùng **prefix mới**. Không xóa `.lake-id` để vượt guard. Replay về lake đã có dữ liệu mới chỉ nhận receipt mới hơn; receipt bằng nhau nhưng business value khác thì báo lỗi. Receipt mới cùng giá trị vẫn refresh provenance, chặn bản sửa cũ chen giữa hai receipt ghi đè.

Business hash loại trường `_...`. Receipt/run có thể đổi nên checksum Parquet bytes không nhất thiết giống. Nếu API sửa dữ liệu trong lookback, business hash phải đổi và report ghi `changed`; không ép hash bằng nhau bằng cách bỏ bản sửa thật.

### Kiểm tra khi review một lượt chạy

| Bước | Tình huống cần phân biệt | Cách đọc kết quả |
|---|---|---|
| CLI | Lẫn capture với replay | `--replay-run` bắt buộc khi replay. `--source-lake` chỉ dùng khi replay. `--from` và `--dataset` dành cho backfill, hai đầu cửa sổ phải khớp biên UTC. |
| Raw | Đúng checksum nhưng sai mã hoặc sàn | Kiểm metadata của từng lần thử, run, URL, instrument, interval và loại metric trước khi merge. Retry hợp lệ giữ lịch sử lỗi và lấy phản hồi cuối cùng. Body có thể tái sử dụng trong lượt, giới hạn 32 MiB. |
| Nến | Hai giá khác nhau cùng khóa | Loại cả nhóm khỏi lô, giữ từng bản trong quarantine và giữ nguyên giá Bronze cũ nếu đã có. Mã đó không tiến watermark. Khóa khác hợp lệ vẫn được ghi. |
| State | `rows` và `rows_written` | `rows` đếm dòng được nhận. `rows_written` bằng `inserted + changed + metadata_refreshed` theo mã trên các partition đã ghi thành công. `skipped` là bản cũ hoặc giống hệt. `unmerged` là dòng chưa xử lý xong do lỗi. |
| Độ mới | Chất lượng lô và độ trễ hiện tại | `stale_hours` theo config tại lúc capture, archive cũ dùng 3 giờ. `freshness[dataset][symbol].lag_intervals` so lần ghi nhận mới nhất trong Bronze với nến vừa đóng theo UTC hoặc ngày nhận snapshot. Replay lịch sử có thể thành công và vẫn trễ. |

**Kiểm toán độc lập.** Daily và lệnh `audit` mặc định đọc lại toàn bộ Bronze, trả mã khác 0 khi thiếu lake, dataset hiện diện nhưng trống, sai partition hoặc trùng khóa. Chỉ kiểm các dataset có trong lake, không mặc định phải đủ cả bốn khi mới chạy hourly. Đối chiếu thêm danh mục và khoảng ngày kỳ vọng để phát hiện mất hẳn một dataset hoặc thiếu ngày.

**Kiểm tra sau ingest Hourly.** Bước lấy mới chỉ hỏi metadata của sàn có trong phạm vi nạp. Hourly kiểm tra Binance và bỏ lệnh hỏi danh sách cặp OKX. Replay vẫn xác minh mọi phản hồi trong manifest cũ. Sau khi writer kiểm dữ liệu, task `audit_bronze` chạy `audit --verify-cache` trên mount chỉ đọc. Task kiểm checksum của cache, so tập dataset, phân vùng và SHA-256 của mọi file Parquet với kết quả writer. Đọc tối đa bốn file cùng lúc. Thiếu cache, sai checksum hoặc tập file thay đổi đều chặn bước tiếp theo. Kiểm toán độc lập và xử lý nguyên nhân trước khi chạy lại ingest cùng cutoff để writer tạo lại cache.

**Tái sử dụng audit.** Writer kiểm SHA-256 từng file. Nếu chỉ đổi metadata thì giữ kết quả cũ. Thay đổi dữ liệu nghiệp vụ hoặc thêm ngày sẽ tính lại toàn dataset theo thứ tự khóa toàn cục. SQLite tạm sắp xếp hàng trên đĩa khi cần. `audit_stats` đếm phân vùng đã đọc nội dung và phân vùng tái sử dụng.

**Mất phân vùng.** Khi còn cache hợp lệ, writer kiểm tra các ngày sắp ghi trước khi merge. Nếu file nến đã kiểm biến mất, dừng để tránh dựng lại cả ngày bằng cửa sổ lookback ngắn. Riêng snapshot DeFi có thể khôi phục trọn ngày nếu lô chứa đủ các mã từng có trong bản kiểm kê của dataset. Khi danh mục thay đổi, quy tắc này có thể chặn cả lô cần kiểm tra thủ công. Sau merge, audit chặn cả ngày hoặc dataset bị mất ngoài cửa sổ. Giữ cache cũ khi audit không hợp lệ. Khôi phục từ bản sao đã đối soát, kiểm tra độc lập rồi thử lại cùng cutoff. Không xóa cache để bỏ qua lỗi. Nếu không có cache hợp lệ, phải dùng nguồn đối chứng khác để phát hiện thiếu lịch sử.

**Phục hồi.** `.bronze-audit-v1.json` là cache dẫn xuất tại gốc lake. Chỉ writer tính lại khi thiếu cache hoặc sai checksum. Khi nghi ngờ, chạy `audit` độc lập trước. Nếu cần tạo lại cache, dừng writer của đúng project và đổi tên file cache để giữ bản đối chứng trước lượt kế tiếp. Không thay đổi `.lake-id`, Raw hay watermark. Khi quay lại phiên bản cũ, lưu ý `rows_written` cũ đếm đầu vào, kết quả lịch sử không được sửa hồi tố.

## Test và bằng chứng

```powershell
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Fixture HTTPX hữu hạn kiểm cross-midnight, Decimal/null, rerun, replay chặn HTTP, giá mới hơn, watermark Binance/OKX riêng và fault injection. Unit StateStore dùng mock; **kiểm PostgreSQL thực là lượt live local riêng**. CI không gọi API live.

`scripts/verify_phase1a.py` dùng DuckDB đọc độc lập tất cả giá/volume với trường nguồn, xác minh Raw và đọc state qua identity guard. Script kiểm cụ thể bộ artifact/prefix `p1a50_`, `p1areplay_`, hai lake fault của ngày nghiệm thu; không phải công cụ truy vấn database tùy ý.

Ngày 05/12: **50 test đạt**, 197 task cấu hình thành công, 0 duplicate/partition sai; initial/rerun/replay/old replay cùng business hash. Hai lỗi trước Bronze và trước commit không nâng watermark; retry phục hồi đúng. Xem [báo cáo](reports/phase-1a-acceptance-2026-12-05.md) cho từng mã và giới hạn nguồn.

### Benchmark replay offline ngày 13/12/2026

Đối chứng `30cef51` và bản sửa trên `dev-foundation-trial`. Dùng Python 3.13, PyArrow 25.0.1 trên Windows, cùng bản sao 761 file Bronze, 197 watermark từ bản lưu, không HTTP và không ghi PostgreSQL. Chạy từng phiên bản riêng. Mỗi job có một lượt khởi tạo và năm lượt lặp trên cùng lake. Chỉ đo thời gian `run()`, bao gồm kiểm Raw, merge, audit và ghi báo cáo. Việc sao chép và đối soát độc lập nằm ngoài khoảng đo. Không xóa cache hệ điều hành.

| Job và phép đo | Trước | Sau | Thay đổi |
|---|---:|---:|---:|
| Hourly, lượt đầu | 3,384 s | 3,815 s | Chậm hơn 12,8% |
| Daily, lượt đầu | 4,196 s | 4,273 s | Chậm hơn 1,8% |
| Hourly, trung vị 5 lần lặp | 3,143 s | 0,548 s | Giảm 82,6% |
| Daily, trung vị 5 lần lặp | 4,196 s | 1,088 s | Giảm 74,1% |
| Audit hourly, trung vị khi lặp | 2,617 s | 0,063 s | Giảm 97,6% |
| Audit daily, trung vị khi lặp | 2,818 s | 0,062 s | Giảm 97,8% |
| Lần xác minh Raw hourly / daily | 102 / 213 | 52 / 112 | Mỗi phản hồi được kiểm một lần trong hai lô này |
| File Parquet bị ghi lại khi replay giống hệt | 0 | 0 | Giữ tính lặp an toàn |
| Đỉnh bộ nhớ Python khi chạy audit toàn bộ | 70,77 MiB | 30,85 MiB | Giảm 56,4% |

Đo bộ nhớ riêng một lần mỗi phiên bản bằng `tracemalloc` trong `audit_lake`, tắt tái sử dụng. Số này chỉ phản ánh cấp phát do Python theo dõi. Bộ nhớ native của Arrow, SQLite và tổng RSS của process nằm ngoài phép đo.

Lô `20261212T104401-9fea9c5e58` xử lý 5.200 nến giờ, tương ứng 104 giờ cho 50 mã. Lô `20261212T104427-c5fe8d774c` xử lý 438 dòng ngày gồm cả snapshot. Từng lượt giữ nguyên hash nghiệp vụ, hash và mốc sửa của 761 file cùng 197 watermark. Cache chiếm khoảng 133 KiB. Không ngoại suy mức giảm trên cho một tick lấy dữ liệu mới, backfill hoặc máy khác.

Kiểm chứng riêng bằng cách dựng lại Bronze từ đầu theo thứ tự 7 archive. Đối chiếu hash với báo cáo gốc sau mỗi lượt. Tại đích có 53.177 dòng. Bốn view và 39 test dbt đạt. Đối soát 407.339 giá trị số từ Raw và 650 nhóm mã/ngày có đủ 24 nến giờ đều khớp. Độ trễ và giới hạn dữ liệu DefiLlama vẫn cần đánh giá trước khi tạo feature.

Ruff và 89 test đạt. Các ca nên đọc khi review nằm trong [test validator](../tests/unit/test_ingestion_validator.py) và [test pipeline](../tests/integration/test_phase1a_pipeline.py). Ưu tiên tráo metadata, retry 429, giá xung đột đảo thứ tự, cache hỏng, partition sai, receipt mới cùng giá và replay khi giá đã được sửa.

### Kiểm chứng live trên Docker ngày 13/12/2026

Đối chứng commit 30cef51 với bản sửa. Runtime 1 CPU / 1 GiB RAM, PostgreSQL 17 riêng 384 MiB, bind mount Windows. Năm mã BTC, ETH, SOL, AAVE, UNI. Lượt all kết thúc 08:00 UTC ngày 13/12, incremental đến 11:00 UTC, backfill thêm ba ngày nến giờ. Mỗi cửa sổ gọi API riêng cho hai bản. Thứ tự chạy được đảo giữa các lượt. Đo run() gồm HTTP, xử lý, Parquet, audit và PostgreSQL.

| Job | Trước | Sau | Thay đổi |
|---|---:|---:|---:|
| Initial all | 30,529 s | 33,697 s | Chậm hơn 10,4% |
| Incremental 3 giờ | 9,942 s | 7,980 s | Giảm 19,7% |
| Backfill 05/12 08:00 – 06/12 08:00 UTC | 10,453 s | 7,659 s | Giảm 26,7% |
| Backfill 04/12 08:00 – 05/12 08:00 UTC | 9,824 s | 8,635 s | Giảm 12,1% |
| Backfill 03/12 08:00 – 04/12 08:00 UTC | 9,654 s | 7,128 s | Giảm 26,2% |
| Backfill trung vị | 9,824 s | 7,659 s | Giảm 22,0% |
| Replay backfill cuối | 5,965 s | 4,090 s | Giảm 31,4% |

Mỗi bản có 6 run completed, 45 task OK, 20 watermark active. Raw có 54 HTTP 200. Bronze cuối có 4.870 dòng, 37.095 giá trị số khớp nguồn, không gap, duplicate hoặc sai partition. Hai bản không khác dữ liệu nghiệp vụ. Incremental thêm 15 dòng và refresh metadata 20 dòng. Mỗi backfill thêm 120 dòng.

Watermark Binance 1h tiến 07:00 → 10:00 UTC ngày 13/12 rồi giữ nguyên sau backfill và replay. So MAX event time trong Parquet với từng khóa state đạt 20/20. Replay không ghi Bronze. PostgreSQL bản cũ báo rows_written=120, bản sửa báo đúng 0.

Giới hạn phép đo gồm một lượt mỗi cửa sổ mỗi bản, ảnh hưởng độ trễ mạng và phạm vi 5 mã. Initial chậm hơn do chi phí khởi tạo và kiểm tra bổ sung. Chưa chạy DAG end-to-end. Scheduler chung thực tế đang bật lúc kiểm tra và được giữ nguyên. Toàn bộ test dùng lake cùng PostgreSQL riêng, container đã dọn sau khi xuất kết quả. Dữ liệu chính không được cập nhật.

Bằng chứng cục bộ tại DE_Foundation/tmp/stock-review/live13 gồm benchmark.md, verification.log, run.py, check.py và out/{before,after}/state-evidence.txt. Các file này ngoài gói Git, không đưa Raw, credentials hay log chi tiết lên GitHub.

## P5 · Bàn giao sau Raw

CLI yêu cầu `--claim-check`, `--lake-uri` riêng và `--state-table-prefix` bắt đầu bằng `p5_`. Chỉ nhận Hourly, Daily hoặc replay trọn archive. Dùng [image thử nghiệm](../infra/runtime/Dockerfile.kafka), hai topic `raw.ready.v1` và `raw.dlq.v1` trên partition 0. ACK phải trả offset không âm, kể cả offset 0. Không có ACK hợp lệ thì dừng.

Nếu bị ngắt, xem archive đang chờ trong outbox của kho thử. Phát lại đúng archive, cùng lake và prefix. Nếu đã lưu kết quả cùng watermark, consumer chỉ hoàn tất bước xác nhận offset. Khi chưa có kết quả, consumer kiểm lại Raw và hợp nhất theo khóa. Lỗi dữ liệu trong bước xử lý vẫn làm lượt chạy thất bại sau khi gửi DLQ.

[Phương án C](../tasks/batch-kafka-plan.md) dùng một manifest cho mỗi archive. Airflow tiếp tục quản lý việc gọi API. Replay đối chứng dùng kho riêng, giữ nguyên validator, khóa ghi và ranh giới Bronze. Offset chỉ phục vụ bàn giao.
