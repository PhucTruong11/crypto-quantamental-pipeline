# Mẫu tự viết dbt Silver sau Bronze

> Ngày lập: 2026-12-06. SQL/YAML dưới đây là mẫu để tự triển khai, chưa tạo model trong `dbt/` chính. Đọc [quy ước dbt và macro](dbt-development-guide.md), [Bronze](bronze-implementation-guide.md), [Raw/columns](raw-data-guide.md) trước.

## 1. Silver chịu trách nhiệm gì?

Giữ grain và số đo nguồn, chuẩn hóa trường thời gian, đưa metric status thành cột và bổ sung tỷ lệ có định nghĩa. Bronze đã validate/merge; Silver kiểm chứng lại hợp đồng, không tự “làm sạch” bằng xóa duplicate, đổi giá hoặc thay NULL bằng 0.

| Model cần viết | Nguồn `ref()` | Unique key |
|---|---|---|
| `stg_ohlcv_1h` | `brz_ohlcv_1h` | `[symbol, venue, interval, bar_ts]` |
| `stg_ohlcv_1d` | `brz_ohlcv_1d` | Như trên |
| `stg_okx_ohlcv_1d` | `brz_okx_ohlcv_1d` | Như trên |
| `stg_protocol_fundamental` | `brz_defillama_daily` | `[symbol, snapshot_dt]` |

Trong thư mục hiện có `dbt/models/silver/`, đặt bốn `.sql` cùng `schema.yml`; thêm các singular test bên dưới vào `dbt/tests/`. Materialization/schema folder dùng mẫu trong hướng dẫn dbt; `ref()` tự resolve đúng schema.

## 2. Chọn incremental đúng với dữ liệu có backfill

Mẫu dùng `delete+insert` và unique key ghép. Chỉ chọn **khóa chưa có** hoặc **receipt mới hơn bản đã lưu**. Không dùng global `max(bar_ts)`/`max(dt)` để cắt nguồn: khi thêm một mã mới, backfill có thể cũ hơn toàn bộ dữ liệu đang có.

Ngay cả global `max(_ingested_at)` cũng có thể bỏ sót một khóa lịch sử mới từ Raw replay có receipt cũ. Vì vậy mẫu đối chiếu từng khóa. Đây là cách đúng ở quy mô local hiện tại, đổi lại vẫn scan Bronze; khi scan chậm hãy thêm manifest partition thay đổi và test lại, không đổi sang một filter thời gian làm mất lịch sử.

Không tự xóa hàng target khi mã rời danh mục. Nếu nguồn có yêu cầu xóa thật, cần hợp đồng tombstone/deletion riêng; pipeline hiện tại không phát ra tombstone.

## 3. Mẫu `dbt/models/silver/stg_ohlcv_1h.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'venue', 'interval', 'bar_ts'],
    on_schema_change='fail'
) }}
{% set bronze_model = 'brz_ohlcv_1h' %}

with src as (
    select * from {{ ref(bronze_model) }}
)
select
    s.symbol,
    s.venue,
    s.interval,
    s.bar_ts,
    s.close_time,
    s.open,
    s.high,
    s.low,
    s.close,
    s.volume,
    s.quote_asset_volume,
    s.taker_buy_base_vol,
    s.taker_buy_quote_vol,
    s.volume_ccy,
    s.number_of_trades,
    s.raw_fields_json,
    s._ingested_at,
    s._run_id,
    s._body_sha256,
    s._raw_file,
    s.dt,
    {{ utc_date('s.bar_ts') }} as bar_date,
    {{ safe_ratio('s.taker_buy_quote_vol', 's.quote_asset_volume') }} as taker_buy_ratio,
    s.taker_buy_quote_vol is not null as has_orderflow
from src s
{% if is_incremental() %}
-- shortcut: scan Bronze ở quy mô local; dùng changed-partition manifest khi đo thấy chậm.
left join {{ this }} t
    on s.symbol=t.symbol and s.venue=t.venue
   and s.interval=t.interval and s.bar_ts=t.bar_ts
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
```

Sao chép cùng logic sang `stg_ohlcv_1d.sql` / `stg_okx_ohlcv_1d.sql`, đổi `bronze_model` lần lượt thành `brz_ohlcv_1d` / `brz_okx_ohlcv_1d`. Không đổi độ chính xác các cột giá/volume.

`bar_date` là ngày UTC của nến; `dt` vẫn giữ partition nguồn để đối soát. `taker_buy_ratio` là tỷ lệ suy ra, NULL khi thiếu nguồn hoặc quote volume không dương. `has_orderflow=false` của OKX là hợp lệ, không thay bằng flow=0.

Thay đổi SQL tính toán mà receipt nguồn không đổi sẽ không tự tính lại các hàng cũ qua filter này. Khi thay logic/schema, lập kế hoạch rebuild/backfill có kiểm chứng; không chạy `--full-refresh` tự động như cách chữa lỗi.

## 4. Mẫu `dbt/models/silver/stg_protocol_fundamental.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'snapshot_dt'],
    on_schema_change='fail'
) }}
{% set metrics = ['tvl_usd', 'fees_24h_usd', 'fees_7d_usd', 'fees_30d_usd',
                 'revenue_24h_usd', 'revenue_7d_usd', 'revenue_30d_usd'] %}

with src as (
    select * from {{ ref('brz_defillama_daily') }}
)
select
    s.symbol,
    s.snapshot_dt,
    s.sector,
    {% for metric in metrics %}
    s.{{ metric }},
    (s.metrics_json::json ->> '$.{{ metric }}.status') as {{ metric | replace('_usd', '') }}_status,
    {% endfor %}
    s.tvl_source_kind,
    s.metrics_json,
    s.source_metadata_json,
    s._ingested_at,
    s._run_id,
    s._body_sha256,
    s._raw_file,
    s.dt
from src s
{% if is_incremental() %}
left join {{ this }} t on s.symbol=t.symbol and s.snapshot_dt=t.snapshot_dt
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
```

Metric total chỉ dùng khi status cho phép. `partial` giữ total NULL, subtotal và thành phần thiếu nằm trong `metrics_json`. Không gộp parent-child lần nữa và không nội suy snapshot thành TVL history 365 ngày. Không dùng snapshot ngày sau cho đặc trưng được giả định đã biết ngày trước.

## 5. Mẫu `dbt/models/silver/schema.yml`

YAML anchor dùng lại những kiểm tra có cùng nghĩa giữa ba model nến. Domain venue/interval theo model được kiểm riêng ở mục 6. Generic test `unique_grain` lấy từ [hướng dẫn dbt](dbt-development-guide.md#test-khóa-ghép-cho-silver).

```yaml
version: 2
models:
  - name: stg_ohlcv_1h
    description: Nến Binance 1h, grain symbol/venue/interval/bar_ts.
    data_tests: &candle_key_tests
      - unique_grain:
          arguments:
            columns: [symbol, venue, interval, bar_ts]
    columns: &candle_columns
      - {name: symbol, data_tests: [not_null]}
      - {name: venue, data_tests: [not_null]}
      - {name: interval, data_tests: [not_null]}
      - {name: bar_ts, data_tests: [not_null]}
      - {name: bar_date, data_tests: [not_null]}
      - {name: dt, data_tests: [not_null]}
      - {name: close, data_tests: [not_null]}
      - {name: open, data_tests: [not_null]}
      - {name: high, data_tests: [not_null]}
      - {name: low, data_tests: [not_null]}
      - {name: volume, data_tests: [not_null]}
      - {name: quote_asset_volume, data_tests: [not_null]}
      - {name: _ingested_at, data_tests: [not_null]}
      - {name: _run_id, data_tests: [not_null]}
      - {name: _raw_file, data_tests: [not_null]}
      - {name: _body_sha256, data_tests: [not_null]}
  - name: stg_ohlcv_1d
    data_tests: *candle_key_tests
    columns: *candle_columns
  - name: stg_okx_ohlcv_1d
    data_tests: *candle_key_tests
    columns: *candle_columns
  - name: stg_protocol_fundamental
    description: Snapshot theo ngày nhận UTC; status không được đánh đồng với value=0.
    data_tests:
      - unique_grain:
          arguments:
            columns: [symbol, snapshot_dt]
    columns:
      - {name: symbol, data_tests: [not_null]}
      - {name: snapshot_dt, data_tests: [not_null]}
      - {name: _ingested_at, data_tests: [not_null]}
      - {name: _run_id, data_tests: [not_null]}
      - {name: _raw_file, data_tests: [not_null]}
      - {name: _body_sha256, data_tests: [not_null]}
      - {name: metrics_json, data_tests: [not_null]}
```

Giá trị status đầy đủ vẫn cần test domain; không chỉ kiểm cột có tồn tại. Thêm mô tả đơn vị/NULL policy cho các cột còn lại trước review model hoàn chỉnh.

## 6. `dbt/tests/assert_silver_candle_domain.sql`

```sql
{% for model, venue, interval in [('stg_ohlcv_1h','binance','1h'),
                                ('stg_ohlcv_1d','binance','1d'),
                                ('stg_okx_ohlcv_1d','okx','1d')] %}
select '{{ model }}' as dataset, symbol, bar_ts
from {{ ref(model) }}
where venue <> '{{ venue }}' or interval <> '{{ interval }}'
   or bar_date <> dt or bar_date <> {{ utc_date('bar_ts') }}
   or close_time <= bar_ts or close_time > _ingested_at
   or open <= 0 or high < greatest(open, close) or low > least(open, close)
   or low <= 0 or volume < 0 or quote_asset_volume < 0
   or taker_buy_ratio < 0 or taker_buy_ratio > 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
```

## 7. `dbt/tests/assert_silver_metric_status.sql`

```sql
{% set metrics = ['tvl_usd', 'fees_24h_usd', 'fees_7d_usd', 'fees_30d_usd',
                 'revenue_24h_usd', 'revenue_7d_usd', 'revenue_30d_usd'] %}
{% for metric in metrics %}
{% set status = metric | replace('_usd', '') ~ '_status' %}
select symbol, snapshot_dt, '{{ metric }}' as metric
from {{ ref('stg_protocol_fundamental') }}
where {{ status }} is null
   or {{ status }} not in ('ok','partial','unavailable','source_unavailable','not_configured','source_error')
   or ({{ status }}='ok' and {{ metric }} is null)
   or ({{ status }}<>'ok' and {{ metric }} is not null)
   or {{ metric }} < 0
{% if not loop.last %}union all{% endif %}
{% endfor %}
```

Trạng thái mới từ provider cần review contract/test; không thêm tùy tiện vào allowlist để hết lỗi.

## 8. `dbt/tests/assert_silver_preserves_bronze.sql`

```sql
{% for bronze, silver in [('brz_ohlcv_1h','stg_ohlcv_1h'),
                         ('brz_ohlcv_1d','stg_ohlcv_1d'),
                         ('brz_okx_ohlcv_1d','stg_okx_ohlcv_1d')] %}
select '{{ silver }}' as dataset, coalesce(b.symbol,s.symbol) as symbol,
       cast(coalesce(b.bar_ts,s.bar_ts) as varchar) as record_time
from {{ ref(bronze) }} b
full outer join {{ ref(silver) }} s
  on b.symbol=s.symbol and b.venue=s.venue and b.interval=s.interval and b.bar_ts=s.bar_ts
where b.symbol is null or s.symbol is null
   or b._ingested_at is distinct from s._ingested_at
   or b._raw_file is distinct from s._raw_file
   {% for field in ['open','high','low','close','volume','quote_asset_volume',
                    'taker_buy_base_vol','taker_buy_quote_vol','volume_ccy','number_of_trades'] %}
   or b.{{ field }} is distinct from s.{{ field }}
   {% endfor %}
union all
{% endfor %}
select 'stg_protocol_fundamental' as dataset, coalesce(b.symbol,s.symbol) as symbol,
       cast(coalesce(b.snapshot_dt,s.snapshot_dt) as varchar) as record_time
from {{ ref('brz_defillama_daily') }} b
full outer join {{ ref('stg_protocol_fundamental') }} s
  on b.symbol=s.symbol and b.snapshot_dt=s.snapshot_dt
where b.symbol is null or s.symbol is null
   or b._ingested_at is distinct from s._ingested_at
   or b._raw_file is distinct from s._raw_file
   {% for field in ['tvl_usd','fees_24h_usd','fees_7d_usd','fees_30d_usd',
                    'revenue_24h_usd','revenue_7d_usd','revenue_30d_usd'] %}
   or b.{{ field }} is distinct from s.{{ field }}
   {% endfor %}
```

Đây là đối soát toàn bộ selection nhỏ hiện tại. Khi có deletion contract thật hoặc hàng bị reject có chủ đích, sửa kỳ vọng theo contract và giữ evidence; không bỏ test chỉ vì fail.

## 9. Universe history dùng ở đâu?

Ingestion mới lưu snapshot hash, selection events và view PostgreSQL `state.<prefix>universe_membership` với khoảng `[effective_from, effective_to)`. Hiệu lực là lúc quan sát/publish config, không phải cutoff của lịch sử nến.

Silver mẫu giữ toàn bộ dữ liệu. Không join với current seed để xóa mã đã inactive. Khi xây mart cần universe tại một thời điểm, dùng lịch sử membership đã xuất/đăng ký thành nguồn có quyền đọc phù hợp; model nguồn cho lịch sử này là đầu việc riêng, chưa có trong bốn mẫu trên. Không gán version mới nhất cho mọi hàng cũ dựa vào ticker.

Lượt cũ chỉ có context, chưa có selection event: không tự suy ra membership đã có hiệu lực từ đầu 365 ngày backfill. Ticker reuse/migration và registry `asset_id` cần thiết kế migration riêng trước khi gộp chuỗi.

## 10. Cách chạy và checklist

Các macro và cấu hình thư mục đã có. Khi viết Silver, bổ sung generic test khóa ghép cùng SQL/YAML mẫu và dùng DuckDB practice riêng như Bronze. Đầu tiên build Bronze, sau đó build selection Silver cùng test phụ thuộc:

```powershell
.local/ci-venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target dev `
  --select +path:models/silver --vars $bronzeVars --target-path "$practiceRoot/target"
```

Giữ nguyên `$bronzeVars`, `DUCKDB_PATH` và log path của practice shell. Không chạy cùng writer khác. Các biến/lệnh đầy đủ nằm trong [hướng dẫn Bronze](bronze-implementation-guide.md#build-trên-lake-đã-lưu).

- [ ] Full build rồi incremental không đổi số dòng/business values khi nguồn đứng yên.
- [ ] Cập nhật một nến cùng key, receipt mới hơn → đúng một bản, giá được cập nhật.
- [ ] Thêm mã mới có lịch sử cũ hơn max thời gian đang có → vẫn nạp đủ các khóa mới.
- [ ] Mã rời current universe → lịch sử vẫn còn; Raw replay/correction được đối soát đúng.
- [ ] NULL/zero/status DefiLlama giữ đúng; không cộng lại parent-child.
- [ ] Test fail khi thiếu cột bắt buộc, precision bị giảm, key trùng hoặc OHLC sai.
- [ ] Giá/volume vẫn Decimal `(38,18)`; tỷ lệ có tolerance riêng.
- [ ] Giữ scheduler chung tắt; chưa publish Serving khi chỉ mới Silver.

**Kiểm SQL mẫu ngày 06/12/2026:** trích các mẫu Bronze/Silver, macro/config/generic test vào project tạm `.local/dbt-guide-validation/2026-12-06-m2h7_0pr/`. Trên bộ dữ liệu thật 05/12, hai lượt đều đạt **8 model + 76 test**; mỗi cặp Bronze/Silver có số dòng 8.400 / 18.250 / 16.948 / 50, business hash giữa hai lượt giữ nguyên, giá/volume vẫn Decimal `(38,18)`.

Fixture riêng chứng minh: khóa XYZ có event time và receipt cũ hơn global max vẫn được nạp; correction BTC receipt mới hơn cập nhật đúng một bản; lịch sử BTC vẫn còn dù current-membership fixture chỉ chứa XYZ; OHLC sai bị test SQL từ chối ở lượt build âm. Log, manifest, run_results và `summary.json` giữ ngoài Git tại thư mục tạm trên.

Đây là bằng chứng mẫu SQL trên dependencies đã pin, **không phải đã deploy model vào `dbt/` chính**. Chưa kiểm hard power-loss, concurrent writer hoặc đầy đủ schema/deletion migrations. Không gọi API live, không ghi PostgreSQL hay sửa lake dữ liệu thật khi kiểm các mẫu dbt này.
