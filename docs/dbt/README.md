# dbt và DuckDB · Tự viết một model từ Parquet đến Silver

[Mục lục](../README.md) · [Chọn grain, dim, fact và kiểm chất lượng](../dbt_medallion_design.md) · [Model Gold hiện tại](../../dbt/models/gold/) · [Thiết kế Gold ban đầu](gold-plan.md)

**Bài thực hành** — Với mỗi nến BTCUSDT đã đóng, phần giá trị giao dịch do bên mua chủ động chiếm bao nhiêu? Mở song song [Bronze](../../dbt/models/bronze/brz_ohlcv_1h.sql), [Silver](../../dbt/models/silver/stg_ohlcv_1h.sql) và [YAML Silver](../../dbt/models/silver/schema.yml). Các số dưới đây là ví dụ để tính tay. Các đoạn rút gọn chỉ minh họa từng bước.

[Đọc cấu hình](#1-đọc-project-theo-thứ-tự-nào) · [Jinja](#3-từ-jinja-đến-sql) · [Incremental](#4-viết-silver-và-chạy-lần-hai) · [YAML](#6-viết-yaml-và-kiểm-lỗi) · [Bài lab không cần lake](#8-bài-lab-độc-lập--viết-model-sửa-nến-rồi-gửi-lại-bản-cũ)

## 1. Đọc project theo thứ tự nào?

| Mở file | Câu hỏi cần trả lời | Tác động trong repo |
|---|---|---|
| [dbt_project.yml](../../dbt/dbt_project.yml) | Project tìm model ở đâu? Mặc định lưu kiểu gì? | `name` và `profile` cùng tên `crypto_quant`. Trong `models.crypto_quant`, tên folder quyết định cấu hình kế thừa. `+` đánh dấu config. |
| [profiles.yml](../../dbt/profiles.yml) | Kết nối vào đâu? | `dev` mở file qua `DUCKDB_PATH`, một thread. `smoke` dùng `SMOKE_DUCKDB_PATH`, mặc định trong RAM. Điều kiện `+enabled` tắt các lớp nghiệp vụ khi smoke. |
| [macros/](../../dbt/macros/) | Biểu thức nào được dùng lại? | dbt dùng Jinja tạo SQL cụ thể cho đường dẫn, phép chia, ngày UTC và test. |
| [models/](../../dbt/models/) | Kết quả của một dòng là gì? | Mỗi model SQL mô tả một truy vấn. dbt dựng quan hệ phụ thuộc, adapter gửi SQL cho DuckDB thực thi. |
| [schema.yml](../../dbt/models/silver/schema.yml) | Kết quả phải thỏa điều kiện nào? | Ghép mô tả và test vào đúng tên model, cột. Khai báo cột ở đây không tự thêm cột vào `select`. |
| [seeds/](../../dbt/seeds/) và [snapshots/](../../dbt/snapshots/) | Danh mục đến từ đâu, đổi theo thời gian ra sao? | Seed nạp CSV vào bảng. Snapshot lưu phiên bản quan sát được. `dim_asset` trình bày khoảng hiệu lực. |
| [tests/](../../dbt/tests/) | Nếu sai, cần trả ra những dòng nào? | Generic test nhận tham số từ YAML. Singular test viết truy vấn kiểm tra cụ thể, có thể đọc nhiều model. |

Ba nghĩa dễ nhầm của **schema** — `+schema: silver` chỉ vùng đặt relation trong database, `schema.yml` mô tả tài nguyên, còn schema Parquet là tên và kiểu cột trong file. Khi tìm bảng, xem tên đầy đủ trong SQL đã compile. Ví dụ với `lesson.duckdb`, Silver ở `lesson.main_silver`. dbt có thể ghép schema đích với hậu tố cấu hình.

`--target dev` chọn kết nối. `--select stg_ohlcv_1h` chọn node. `--vars` cấp biến cho Jinja. `tag:hourly` là nhãn để chọn nhóm. Airflow mới quyết định thời điểm chạy nếu có DAG gọi nhóm này.

### Từ cấu hình đến câu lệnh thực thi

```mermaid
flowchart LR
  Y["dbt_project.yml<br/>mặc định theo thư mục"] --> P["Dựng đồ thị phụ thuộc"]
  M["Model SQL<br/>config và ref"] --> P
  T["schema.yml<br/>mô tả và test"] --> P
  P --> C["Biên dịch node được chọn"]
  A["profiles.yml<br/>target và adapter"] --> C
  J["Macro và biến"] --> C
  C --> Q["SQL của model"]
  Q --> D["Adapter thực thi<br/>view, table hoặc incremental"]
  D --> V["Test trên kết quả"]
```

Đọc cùng lúc [cấu hình thư mục](../../dbt/dbt_project.yml), [cấu hình model](../../dbt/models/silver/stg_ohlcv_1h.sql) và [thuộc tính model](../../dbt/models/silver/schema.yml). Với `stg_ohlcv_1h`, có thể dự đoán ba kết quả trước khi chạy.

1. **Có mặt trong đồ thị không?** Target `dev` thỏa điều kiện bật Silver. Target `smoke` tắt nhóm này và chọn [platform_probe](../../dbt/models/platform_probe.sql). Vì vậy smoke thành công chưa kiểm cú pháp thực thi của SQL Silver.
2. **Ghi vào đâu, kiểu gì?** Folder Silver mặc định là view. `config(materialized='incremental')` cụ thể của staging ghi đè mặc định đó. `dim_asset` vẫn là view, còn time spine khai báo table. Khi chẩn đoán, xem cấu hình cuối của node trong manifest.
3. **Test nào đọc bảng này?** Tên model trong YAML gắn test generic. SQL trong `tests/assert_*.sql` dùng `ref` để khai báo thêm phụ thuộc. Việc chọn một model có thể chưa chọn tất cả bài kiểm liên tầng.

Ba loại biến đi qua ba đường khác nhau. `$env:DUCKDB_PATH` đi từ PowerShell vào `env_var` của profile. `--vars` cấp giá trị cho `var` trong macro. `{% set dataset = 'binance_ohlcv_1h' %}` là biến Jinja của model. Thay một trong ba chỗ không cập nhật hai chỗ còn lại.

### Nhìn vào artifact để xác nhận

| Muốn biết | Mở trong `DBT_TARGET_PATH` | Tìm gì? |
|---|---|---|
| dbt hiểu cấu hình thế nào? | `manifest.json` | Node `model.crypto_quant.stg_ohlcv_1h`, các trường `config.materialized`, `config.unique_key`, `depends_on.nodes` và `relation_name` |
| Macro đã sinh SQL nào? | `compiled/crypto_quant/models/silver/stg_ohlcv_1h.sql` | Tên relation, biểu thức `case`, có hay thiếu nhánh join đích |
| Adapter đã chạy gì? | `run/` khi có và log trong `DBT_LOG_PATH` | Tách câu SELECT của model khỏi lệnh tạo view, dùng bảng tạm hoặc thay khóa. Một file compiled không liệt kê toàn bộ lệnh của transaction. |
| Những node nào thực sự chạy? | `run_results.json` | `unique_id`, `status`, `execution_time`, `failures`. Ghép `unique_id` về manifest để tìm file gốc. |

Khi một test thất bại, mở SQL đã compile của **test** và đọc các hàng nó trả về. Nếu lỗi xuất hiện trước lúc chạy SQL, kiểm target, tên trong `ref` và biến đầu vào. Nếu lỗi chỉ xuất hiện lần hai, kiểm schema của bảng đích và nhánh `is_incremental()`.

## 2. Bronze đọc Parquet như thế nào?

Python đã ghi file theo ngày. [read_lake_parquet.sql](../../dbt/macros/read_lake_parquet.sql) kiểm tên dataset trong danh sách cho phép, lấy `var('lake_root')`, chuẩn hóa đường dẫn và sinh lời gọi DuckDB. Truyền gốc lake **phía tiến trình dbt nhìn thấy**, chưa có hậu tố `bronze`. `LAKE_URI` của Python và `lake_root` của dbt được cấp riêng.

```sql
-- Trong model, rút gọn còn các cột cần cho bài tập
select symbol, venue, interval, bar_ts, cast(dt as date) as dt,
       taker_buy_quote_vol, quote_asset_volume
from {{ read_lake_parquet('binance_ohlcv_1h') }}
```

Với `lake_root=/data/lake`, phần sau `from` trở thành

```sql
read_parquet(
  '/data/lake/bronze/binance_ohlcv_1h/dt=*/part-0.parquet',
  hive_partitioning=true, union_by_name=false
)
```

DuckDB đọc `dt` từ tên thư mục. Không tự gộp schema theo tên giữa các ngày. Khi thêm cột, kiểm cả partition cũ và mới. View lưu đường dẫn đã biên dịch. Đổi biến ở terminal rồi chỉ chạy test trên view cũ có thể vẫn đọc lake cũ. Hãy dựng lại view trong đúng target.

| Cách tham chiếu | Dùng khi nào? | Ví dụ |
|---|---|---|
| `ref` | Node do dbt quản lý, cần theo dõi phụ thuộc | `{{ ref('brz_ohlcv_1h') }}` sinh tên đầy đủ của view và nối Bronze → Silver. |
| `source` | Bảng ngoài project đã khai báo trong `sources:` | `{{ source('exchange', 'candles') }}` chỉ là ví dụ giả định. Repo đọc file qua macro ở trên. |
| `this` | Chính relation đang được xây | Đọc phiên bản Silver trước để so thời điểm nhận. Tránh tự gọi `ref` vào chính model. |

## 3. Từ Jinja đến SQL

Đọc theo hai lượt. Lượt đầu hình dung **chuỗi SQL** dbt sẽ tạo. Lượt sau mới tính **giá trị trên từng dòng** trong DuckDB. Xem [Jinja và macro của dbt](https://docs.getdbt.com/docs/build/jinja-macros).

| Cú pháp | Khi dbt dựng truy vấn | Khi DuckDB xử lý hàng |
|---|---|---|
| `{% set bronze_model = 'brz_ohlcv_1h' %}` | Gán biến tên node | Không sinh cột |
| `{{ ref(bronze_model) }}` | Chèn tên relation | Đọc relation |
| `{% if is_incremental() %} … {% endif %}` | Giữ hoặc bỏ một khối SQL | Chỉ thấy nhánh đã chọn |
| `{# ghi chú #}` | Bỏ ghi chú Jinja | Không thấy ghi chú |
| `case when … then … end` | Giữ nguyên SQL | Chọn kết quả theo từng hàng |

**Viết macro từ một biểu thức đã tính đúng.** Trước tiên viết phép chia cho hai cột thực, thử mẫu số 0 và NULL, sau đó thay tên cột bằng hai tham số. Đây là cách [safe_ratio](../../dbt/macros/safe_ratio.sql) hoạt động.

```jinja
{% macro safe_ratio(numerator, denominator) -%}
  case when ({{ numerator }}) is null
         or ({{ denominator }}) is null
         or ({{ denominator }}) <= 0 then null
       else ({{ numerator }}) / ({{ denominator }}) end
{%- endmacro %}
```

Trong `{{ safe_ratio('s.taker_buy_quote_vol', 's.quote_asset_volume') }}`, dấu nháy truyền **văn bản biểu thức** vào macro. Kết quả có `s.taker_buy_quote_vol` là tên cột SQL. Nếu đặt thêm nháy quanh kết quả, DuckDB sẽ nhận chuỗi. Dấu `-` sát dấu ngoặc Jinja chỉ cắt khoảng trắng.

Thử phần SQL sau khi thay tham số, độc lập với lake và dbt.

```sql
with src(id, buy, total) as (
  values (1, 600, 1000), (2, 0, 1000), (3, 10, 0), (4, null, 1000)
)
select id,
       case when buy is null or total is null or total <= 0 then null
            else buy / total end as taker_buy_ratio,
       buy is not null as has_orderflow
from src order by id
```

Kỳ vọng lần lượt `(0.6, true)`, `(0, true)`, `(NULL, true)`, `(NULL, false)`. Hàng 3 có số bên mua nhưng tỷ lệ vô nghĩa. Hàng 4 thiếu số bên mua. Cờ `has_orderflow` chỉ kiểm có giá trị ở tử số. **0%** chỉ hợp lý ở hàng 2.

**Vòng lặp Jinja** trong [stg_protocol_fundamental](../../dbt/models/silver/stg_protocol_fundamental.sql) duyệt danh sách bảy tên metric lúc biên dịch. Với một tên, mẫu `s.{{ metric }}` sinh cột số, còn `{{ metric | replace('_usd','') }}_status` sinh tên cột trạng thái. Phép đọc JSON được thực thi theo từng dòng. Thêm metric phải kiểm đường dẫn JSON, tên alias, kiểu dữ liệu, danh sách trạng thái và test. Mở file compile để tìm dấu phẩy thừa hoặc hai alias trùng tên.

## 4. Viết Silver và chạy lần hai

1. Viết grain trên giấy. Một dòng cho `(symbol, venue, interval, bar_ts)`. Đừng group theo ngày nếu đầu ra vẫn cần nến giờ.
2. Đặt nguồn trong CTE `src`. Tách CTE giúp chạy riêng đầu vào, kiểm số dòng trước khi thêm phép tính. Giữ khóa, giá, volume, dấu vết Raw và thời điểm nhận trong danh sách cột đích.
3. Thêm `{{ utc_date('s.bar_ts') }}` để lấy ngày UTC. Tính tỷ lệ bằng hai lượng cùng đơn vị quote, ví dụ 600 USDT / 1.000 USDT. Không lấy BTC chia cho USDT.
4. Viết cho lần dựng đầu tiên trước. Sau khi khớp Bronze mới thêm cấu hình và nhánh chạy lại của [model thật](../../dbt/models/silver/stg_ohlcv_1h.sql).

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'venue', 'interval', 'bar_ts'],
    on_schema_change='fail',
    tags=['silver', 'hourly']
) }}
```

```sql
-- Đặt sau FROM src s
{% if is_incremental() %}
left join {{ this }} t
  on s.symbol = t.symbol and s.venue = t.venue
 and s.interval = t.interval and s.bar_ts = t.bar_ts
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
```

Khi bảng chưa tồn tại hoặc dựng lại toàn bộ, nhánh trên bị bỏ. Khi bảng đã tồn tại và chạy incremental, `left join` giữ cả khóa chưa có ở đích. Với khóa cũ, chỉ chọn bản nhận muộn hơn. `delete+insert` thay các khóa đã chọn. `unique_key` hướng dẫn cách thay, cần test riêng để phát hiện hai dòng nguồn cùng khóa. Xem [điều kiện incremental](https://docs.getdbt.com/docs/build/incremental-models).

| Lượt minh họa cho BTC, cùng sàn và khung | Silver sau lượt đó |
|---|---|
| Nến 08h, nhận 09:02, mua 600/1.000 | Thêm một dòng, tỷ lệ 0,60 |
| Replay cùng receipt 09:02 | Không chọn lại dòng |
| Cùng nến, nhận 10:05, mua sửa thành 620 | Thay dòng, tỷ lệ 0,62. Tổng số dòng giữ nguyên |
| Backfill nến 07h chưa có | Thêm nến cũ dù `max(bar_ts)` đã là 08h |
| Bronze mất hẳn nến 08h | Không có hàng nguồn để kích hoạt xóa. Đối soát hai chiều phải phát hiện |

Đổi công thức macro mà receipt cũ giữ nguyên có thể để lại giá trị cũ. Lúc đó cần lên kế hoạch tính lại lịch sử trên file cô lập, so với bộ hiện hành trước khi thay. `on_schema_change='fail'` giúp báo thay đổi cấu trúc. Nó không phát hiện thay đổi ý nghĩa công thức. Điều kiện theo receipt giảm số dòng ghi, vẫn có thể phải quét cả Bronze.

## 5. View, table hay incremental?

| Kiểu lưu | Khi đọc | Khi nguồn đổi | Nơi dùng |
|---|---|---|---|
| `view` | Chạy truy vấn đã lưu | Đọc lại sẽ thấy dữ liệu nguồn mới nếu schema và đường dẫn còn hợp lệ | `brz_*`, `dim_asset` |
| `table` | Đọc kết quả đã vật lý hóa | Giữ kết quả lần build cho đến khi dựng lại | `dim_time_spine_1h` |
| `incremental` | Đọc bảng đã lưu | Lần build tiếp theo cập nhật theo logic đã viết | Bốn `stg_*` |
| `ephemeral` | dbt chèn CTE vào model tiêu thụ | Tính theo truy vấn của model tiêu thụ | Lựa chọn so sánh khi biến đổi ngắn, chưa dùng cho các lớp trên |

Ví dụ vừa có file 09h. Query view Bronze có thể thấy ngay, trong khi Silver vẫn dừng ở 08h và time spine cũng vậy. Nếu chỉ build Silver, spine có thể vẫn thiếu 09h. Cần chọn cả node liên quan. **Dim/fact** mô tả ý nghĩa nghiệp vụ, **view/table** mô tả cách lưu. Xem [các kiểu materialization](https://docs.getdbt.com/docs/build/materializations).

## 6. Viết YAML và kiểm lỗi

Đây là bản rút gọn của [schema.yml](../../dbt/models/silver/schema.yml). Dùng dấu cách để thụt dòng. `-` mở một phần tử danh sách. `version: 2` là định dạng tệp thuộc tính. `&` đặt tên cho một khối, `*` dùng lại cả khối.

```yaml
version: 2
models:
  - name: stg_ohlcv_1h
    data_tests: &candle_key_tests
      - unique_grain:
          arguments:
            columns: [symbol, venue, interval, bar_ts]
    columns:
      - name: symbol
        data_tests: [not_null]
      - name: taker_buy_ratio
        data_tests: [ratio_bounds]
  - name: stg_ohlcv_1d
    data_tests: *candle_key_tests
```

- `data_tests` ngang cấp `columns` kiểm cả model. [unique_grain](../../dbt/tests/generic/) nhóm theo bốn cột và tìm nhóm có nhiều dòng. Kiểm `unique` riêng trên symbol sẽ báo sai vì BTC có nhiều nến hợp lệ.
- `data_tests` bên trong một cột chỉ kiểm cột đó. `ratio_bounds` cho phép thiếu dữ liệu, chặn tỷ lệ ngoài [0, 1]. `non_negative` cho phép NULL. Thêm `not_null` khi dữ liệu bắt buộc.
- Với điều kiện liên quan nhiều model, viết một file SQL trong `tests/` trả về **dòng vi phạm**. Ví dụ dưới đây chỉ để học cách viết. Test thật còn kiểm cả nghiệp vụ và nguồn gốc.

```sql
select symbol, venue, interval, bar_ts, count(*) as copies
from {{ ref('stg_ohlcv_1h') }}
group by symbol, venue, interval, bar_ts
having count(*) > 1
```

Kết quả rỗng là đạt với cấu hình lỗi thông thường. Bảng rỗng cũng có thể qua test này, nên kiểm cả độ phủ và mốc mới nhất. `indirect_selection: cautious` tránh kéo theo test nhiều parent khi mới chọn một phần. Xem [data tests](https://docs.getdbt.com/docs/build/data-tests) và [phạm vi năm test Silver](../dbt_medallion_design.md).

## 7. Thực hành trên file tạm

Chạy PowerShell từ root trong **phiên riêng** có venv đã cài dependency. Dừng nếu thiếu lake đã lưu, hoặc đang có writer. Các lệnh tạo database và artifact riêng trong thư mục con mới của `.local`. Không cần scheduler, truy cập API hay PostgreSQL. Dùng cùng phiên và cùng file khi chạy lần hai.

```powershell
$dbt = ".\.local\ci-venv\Scripts\dbt.exe"
$lake = (Resolve-Path -LiteralPath ".local/phase1a/2026-12-05/lake" -ErrorAction Stop).Path.Replace('\','/')
$tmp = New-Item -ItemType Directory -Path (Join-Path (Resolve-Path .local).Path ([guid]::NewGuid().ToString()))
$env:DUCKDB_PATH = Join-Path $tmp.FullName "lesson.duckdb"
$env:DBT_TARGET_PATH = Join-Path $tmp.FullName "target"
$env:DBT_LOG_PATH = Join-Path $tmp.FullName "logs"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = "false"
$env:TZ = "UTC"
$vars = "lake_root: '$lake'"
$opts = @('--project-dir','dbt','--profiles-dir','dbt','--target','dev','--vars',$vars)
& $dbt ls @opts --select "+stg_ohlcv_1h"
& $dbt compile @opts --select stg_ohlcv_1h
& $dbt build @opts --select "tag:seeds tag:snapshots tag:bronze tag:silver"
if ($LASTEXITCODE -ne 0) { throw 'Kiểm tra lỗi build trước khi chạy lại' }
& $dbt compile @opts --select stg_ohlcv_1h
Get-ChildItem "$env:DBT_TARGET_PATH/compiled" -Recurse -Filter stg_ohlcv_1h.sql | Get-Content
```

`ls` cho biết node được chọn, dấu `+` phía trước lấy thêm tổ tiên. `compile` giúp xem SQL đã render và có thể cần kết nối database. `run` dựng model, `test` kiểm relation đã có, `build` thực thi các tài nguyên đã chọn theo phụ thuộc kèm test. Đọc `target/manifest.json` để tìm quan hệ phụ thuộc và `run_results.json` của **lệnh vừa chạy** để xem trạng thái. Lưu bản kết quả sau mỗi build trước khi lệnh khác ghi đè.

**Đọc log đúng cách.** Ở lượt được ghi nhận trên [lake 12/12 theo README dự án](../../README.md), tổng 174 mục gồm 4 view Bronze, 4 bảng staging, 2 dimension, 1 seed, 1 snapshot và 162 data test. Khi dùng fixture từ `project_and_lake` trong file test Bronze, helper tạo thêm `assert_review_macros.sql` trong bản sao nên tổng tăng một. So loại tài nguyên và danh sách node trước khi so tổng PASS.

**Tự kiểm** — Sau build đầu, xem SQL compile lần hai có `left join`. Chạy lại cùng lệnh build với cùng nguồn. Đối chiếu khóa trùng, số dòng, giá trị nghiệp vụ và receipt hai chiều. Một lượt compile thành công chưa chứng minh dữ liệu đúng. Đối chiếu với [fixture Bronze](../../tests/integration/test_dbt_bronze.py) khi muốn kiểm đầu vào độc lập.

## 8. Bài lab độc lập · Viết model, sửa nến rồi gửi lại bản cũ

**Mục đích** — Tự chứng minh ba điều. Chạy trùng giữ một khóa. Sàn sửa giá trị với receipt mới hơn thì kết quả đổi. Gửi lại receipt cũ không được ghi đè kết quả mới. Đây là bản thu nhỏ logic trong `stg_ohlcv_1h` với dữ liệu tự tạo. Bài lab không cần lake, Docker, API, PostgreSQL hay kết quả mục 7.

### Bước 1 · Tạo project thực hành

Trong một phiên PowerShell riêng ở root repo, với `.local/ci-venv` đã cài dependency, chạy lần lượt các khối sau. Giữ cùng cửa sổ để dùng lại `$lab`. Các file SQL, YAML, log và database đều nằm dưới thư mục `.local/lab-…` mới tạo. Chỉ copy cấu hình, macro và generic test cần thiết.

```powershell
$ErrorActionPreference = "Stop"
$dbt = ".\.local\ci-venv\Scripts\dbt.exe"
$python = ".\.local\ci-venv\Scripts\python.exe"
$lab = (New-Item -ItemType Directory -Path (Join-Path (Resolve-Path .local).Path ("lab-" + [guid]::NewGuid().ToString()))).FullName
Copy-Item -LiteralPath dbt/dbt_project.yml,dbt/profiles.yml -Destination $lab
Copy-Item -LiteralPath dbt/macros -Destination $lab -Recurse
New-Item -ItemType Directory -Path "$lab/tests" | Out-Null
Copy-Item -LiteralPath dbt/tests/generic -Destination "$lab/tests" -Recurse
New-Item -ItemType Directory -Path "$lab/models/silver" | Out-Null
$env:DUCKDB_PATH = "$lab/lesson.duckdb"
$env:DBT_TARGET_PATH = "$lab/target"
$env:DBT_LOG_PATH = "$lab/logs"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = "false"
$lab
```

### Bước 2 · Viết truy vấn trước, thêm điều kiện sau

Đọc từ `with src`. Lượt A trả một nến 08h có lượng mua 600, nhận lúc 09:05 UTC. Lượt B vẫn là nến 08h nhưng có lượng mua 620, nhận lúc 10:05 UTC. Jinja chọn một phiên bản theo biến `revision` trước khi DuckDB chạy. Ví dụ dùng `s.*` khi tự kiểm soát toàn bộ cột đầu vào. Model thực liệt kê từng cột để quản lý schema.

```powershell
@'
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'venue', 'interval', 'bar_ts'],
    on_schema_change='fail'
) }}

with src as (
    select 'BTC' as symbol, 'binance' as venue, '1h' as interval,
           timestamptz '2026-12-05 08:00:00+00' as bar_ts,
           1000 as quote_asset_volume,
           {% if var('revision', 'a') == 'b' %}
           620 as taker_buy_quote_vol,
           timestamptz '2026-12-05 10:05:00+00' as _ingested_at
           {% else %}
           600 as taker_buy_quote_vol,
           timestamptz '2026-12-05 09:05:00+00' as _ingested_at
           {% endif %}
)
select s.*,
       {{ safe_ratio('s.taker_buy_quote_vol', 's.quote_asset_volume') }} as taker_buy_ratio
from src s
{% if is_incremental() %}
left join {{ this }} t
    on s.symbol = t.symbol and s.venue = t.venue
   and s.interval = t.interval and s.bar_ts = t.bar_ts
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
'@ | Set-Content -LiteralPath "$lab/models/silver/lesson_btc.sql" -Encoding utf8
```

Khối `if` đầu chọn dữ liệu thử. Khối `if` cuối chọn cách cập nhật khi đã có đích. Nếu đặt bộ lọc thời gian kiểu `bar_ts > max(bar_ts)` thay cho join theo khóa, cả A và B có cùng `bar_ts`, nên B sẽ bị bỏ sót.

### Bước 3 · Biến kỳ vọng thành test

```powershell
@'
version: 2
models:
  - name: lesson_btc
    data_tests:
      - unique_grain:
          arguments:
            columns: [symbol, venue, interval, bar_ts]
    columns:
      - name: taker_buy_ratio
        data_tests: [not_null, ratio_bounds]
'@ | Set-Content -LiteralPath "$lab/models/silver/lesson_btc.yml" -Encoding utf8
```

Theo dấu `unique_grain` từ YAML vào [generic test](../../dbt/tests/generic/test_unique_grain.sql). dbt cấp relation cho tham số `model`. Ta truyền `columns` qua `arguments`. Vòng lặp sinh bốn tên cột trong cả SELECT và GROUP BY. `loop.last` giúp đặt dấu phẩy đúng chỗ. `having count(*) > 1` chỉ trả nhóm trùng.

Hai test còn lại kiểm ở cấp cột. Bài lab có đầy đủ số liệu nên bắt buộc `not_null`. Trong model thật, OKX thiếu dữ liệu taker nên không áp quy tắc này một cách máy móc. [ratio_bounds](../../dbt/tests/generic/test_ratio_bounds.sql) tự bỏ qua NULL.

### Bước 4 · Dự đoán trước khi chạy

Mỗi lượt dựng model và chạy ba test. Truy vấn cuối mở database chỉ đọc sau khi dbt kết thúc. Cùng `DUCKDB_PATH` trong cả bốn lượt là điều kiện để kiểm incremental.

```powershell
foreach ($revision in 'a','a','b','a') {
    & $dbt build --project-dir $lab --profiles-dir $lab --target dev --select lesson_btc --vars "revision: '$revision'"
    if ($LASTEXITCODE -ne 0) { throw "Build failed for $revision" }
    & $python -B -c "import duckdb,os; db=duckdb.connect(os.environ['DUCKDB_PATH'],read_only=True); print('$revision',db.execute('select count(*), max(taker_buy_ratio), max(_ingested_at) from main_silver.lesson_btc').fetchone())"
    if ($LASTEXITCODE -ne 0) { throw "Query failed" }
}
```

| Lần | Biến | Số dòng | Tỷ lệ | Receipt UTC của hàng còn lại |
|---|---|---:|---:|---|
| 1 | a | 1 | 0,60 | 09:05 |
| 2 | a | 1 | 0,60 | 09:05 |
| 3 | b | 1 | 0,62 | 10:05 |
| 4 | a | 1 | 0,62 | 10:05 |

Nếu máy hiển thị theo UTC+7, hai giờ tương ứng là 16:05 và 17:05. Kiểm cả phần offset trước khi kết luận lệch bảy giờ. Sau lần bốn, mở `$lab/target/compiled/crypto_quant/models/silver/lesson_btc.sql`. CTE đang chứa 600 nhưng bảng đích giữ 620. Phần `where` loại bản cũ trước khi adapter thay khóa.

**Tự review** — Nếu cả bốn lần đều trả `PASS=4` nhưng dòng cuối quay về 0,60, ba test hiện tại có phát hiện không? Không. Một dòng với giá trị 0,60 vẫn duy nhất, khác NULL và nằm trong khoảng hợp lệ. Phải kiểm thêm số hàng, tỷ lệ và receipt theo từng lượt như bảng trên. Test quy tắc một thời điểm và test hành vi qua nhiều lần chạy trả lời hai câu hỏi khác nhau.
