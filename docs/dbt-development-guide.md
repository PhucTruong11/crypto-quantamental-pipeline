# Quy ước viết dbt cho Crypto & DeFi

Project dùng DuckDB, UTC và kiểu tiền `DECIMAL(38,18)`. Phiên bản dependency nằm trong [requirements.txt](../requirements.txt). Chạy lệnh từ root repo theo [hướng dẫn build Bronze](bronze-implementation-guide.md).

## Model, macro và YAML

| Vị trí | Dùng khi viết Silver |
|---|---|
| [dbt_project.yml](../dbt/dbt_project.yml) và [profiles.yml](../dbt/profiles.yml) | Target `dev` đọc lake, `smoke` chỉ chạy `platform_probe`. Folder Silver có tag `silver`, schema mặc định là `main_silver` trên dev. Model incremental khai báo materialization và unique key trong SQL. |
| [models/bronze](../dbt/models/bronze/) và [schema.yml](../dbt/models/bronze/schema.yml) | Dùng `ref('brz_ohlcv_1h')` để dbt ghi lineage. Mỗi model mô tả grain, đơn vị, timezone, giá trị NULL hợp lệ và provenance. Đặt test cột cạnh model. |
| [read_lake_parquet](../dbt/macros/read_lake_parquet.sql) | Đọc bốn dataset Parquet được phép từ `lake_root`. Macro này thuộc Bronze. Dùng `source()` khi có relation ngoài dbt đã được đăng ký. |
| [utc_date](../dbt/macros/utc_date.sql) và [safe_ratio](../dbt/macros/safe_ratio.sql) | Lấy ngày UTC của timestamptz và chia có kiểm tra NULL/mẫu số dương. Tỷ lệ dẫn xuất có thể là DOUBLE. Kiểm tolerance của tỷ lệ riêng với so sánh Decimal của giá/volume. |
| [tests](../dbt/tests/) | Singular test trả về các dòng vi phạm, ví dụ khóa trùng hoặc ngày sai. [Fixture](../tests/integration/test_dbt_bronze.py) kiểm build lặp, thiếu cột, NULL, precision và provenance. |

## Test khóa ghép cho Silver

Mẫu dưới đây dành cho file `dbt/tests/generic/test_unique_grain.sql` khi triển khai Silver. Ba view nến có nhiều mã trong cùng timestamp. Test uniqueness trên toàn khóa và test `not_null` từng thành phần.

```sql
{% test unique_grain(model, columns) %}
select
    {% for column in columns %}
    {{ adapter.quote(column) }}{% if not loop.last %},{% endif %}
    {% endfor %},
    count(*) as rows_per_key
from {{ model }}
group by
    {% for column in columns %}
    {{ adapter.quote(column) }}{% if not loop.last %},{% endif %}
    {% endfor %}
having count(*) > 1
{% endtest %}
```

Ví dụ YAML gắn test và giải thích cột:

```yaml
version: 2
models:
  - name: stg_ohlcv_1h
    description: Một nến Binance spot USDT đã đóng theo giờ UTC.
    data_tests:
      - unique_grain:
          arguments:
            columns: [symbol, venue, interval, bar_ts]
    columns:
      - name: symbol
        description: Ticker nguồn; lịch sử identity/universe cần join đúng hiệu lực.
        data_tests: [not_null]
      - name: venue
        data_tests:
          - not_null
          - accepted_values:
              arguments:
                values: [binance]
      - name: bar_ts
        description: Thời điểm mở nến UTC, không phải thời điểm ingest.
        data_tests: [not_null]
      - name: close
        description: Giá đóng theo USDT, DECIMAL(38,18).
        data_tests: [not_null]
```

Trước nghiệm thu bổ sung not-null cho toàn khóa, partition và provenance; kiểm domain cho `interval` và từng venue. Không đặt not-null chung cho 7 metric DefiLlama hoặc taker/trade count OKX. Không `distinct`/lọc lỗi để khiến test pass.

## 8. Quy trình viết và review

1. Ghi grain, key, đơn vị, thời gian và NULL policy của model trước SQL.
2. Đọc một BTC row và schema thật; viết Bronze pass-through rồi đối soát số dòng/control totals.
3. Viết một Silver nhỏ, test happy path và fixture lỗi, sau đó mới nhân rộng.
4. Với incremental: chứng minh first load → rerun → correction → backfill mã mới → mã rời/quay lại. Không xóa lịch sử khi active universe đổi.
5. Build đúng selection và đọc `run_results.json`; parse xanh chưa chứng minh dữ liệu đúng.
6. Không đổi `on_schema_change` sang tự đồng bộ để né contract fail; ghi migration/backfill khi SQL/schema cần đổi dữ liệu cũ.
7. Gold/Serving publish chỉ sau quality gate; scheduler vẫn tắt trong giai đoạn CLI.

`schema.yml` mô tả/test model; `sources.yml` mô tả nguồn đã đăng ký; `profiles.yml` chọn kết nối; `dbt_project.yml` là config project. Bốn file này có vai trò khác nhau.

[Mẫu SQL/YAML và test đối soát Silver](silver-implementation-guide.md) · [Thiết kế Gold và publication](dbt_medallion_design.md)
