# Bronze trên DuckDB

Ingestion ghi Parquet vào `lake/bronze/<dataset>/dt=YYYY-MM-DD/part-0.parquet`. dbt mở các partition bằng [read_lake_parquet](../dbt/macros/read_lake_parquet.sql). Bốn view giữ giá trị và provenance của từng dòng, kể cả khi mã đã rời danh mục. Silver đọc các view bằng `ref()`.

| Model trong dbt | Dataset Parquet | Dòng / mã trong lượt 05/12 |
|---|---|---:|
| [brz_ohlcv_1h](../dbt/models/bronze/brz_ohlcv_1h.sql) | `binance_ohlcv_1h` | 8.400 / 50 |
| [brz_ohlcv_1d](../dbt/models/bronze/brz_ohlcv_1d.sql) | `binance_ohlcv_1d` | 18.250 / 50 |
| [brz_okx_ohlcv_1d](../dbt/models/bronze/brz_okx_ohlcv_1d.sql) | `okx_ohlcv_1d` | 16.948 / 47 |
| [brz_defillama_daily](../dbt/models/bronze/brz_defillama_daily.sql) | `defillama_daily` | 50 / 50 |

Khóa nến là `(symbol, venue, interval, bar_ts)`, ngày partition lấy theo UTC. Khóa snapshot là `(symbol, snapshot_dt)`, theo ngày nhận. Giá và volume giữ `DECIMAL(38,18)`. OKX giữ NULL ở các trường orderflow nguồn không cung cấp. Snapshot giữ cả giá trị, lý do thiếu và mapping tới bốn response. [Đọc Raw và kiểm checksum](raw-data-guide.md)

## Build trên lake đã lưu

Mở một PowerShell mới ở root repo có môi trường CI của project. Lệnh dùng lake nghiệm thu 05/12 trên máy đã ingest và ghi DuckDB, log, manifest vào `.local/bronze-practice/`. Chỉ chạy một writer trên file DuckDB. Trên checkout mới chưa có lake, chạy [test Bronze offline](../tests/integration/test_dbt_bronze.py) bằng pytest.

```powershell
$lake = (Resolve-Path '.local/phase1a/2026-12-05/lake' -ErrorAction Stop).Path.Replace('\', '/')
$practiceRoot = (New-Item -ItemType Directory -Force '.local/bronze-practice').FullName
$env:DUCKDB_PATH = "$practiceRoot/bronze.duckdb"
$env:DBT_LOG_PATH = "$practiceRoot/logs"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = 'false'
$bronzeVars = "lake_root: '" + $lake.Replace("'", "''") + "'"
.local/ci-venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target dev --select tag:bronze --vars $bronzeVars --target-path "$practiceRoot/target"
```

Với profile hiện có, các view nằm trong schema `main_bronze`. Đọc `target/run_results.json` trong thư mục practice để xem kết quả. Trên bộ ngày 05/12, hai lần build bằng commit `2518c7d` đều đạt 4 model và 39 test. Đối soát hai chiều trên toàn bộ cột không có dòng lệch, checksum của 739 file Parquet giữ nguyên. Con số này thuộc về cửa sổ đã đo. [Nghiệm thu ingestion](reports/phase-1a-acceptance-2026-12-05.md)

## Chuyển sang Silver

[Schema](../dbt/models/bronze/schema.yml) kiểm NULL ở khóa và provenance. [Các test SQL](../dbt/tests/) bắt khóa trùng và partition sai ngày. Silver cần giữ các khóa và NULL hợp lệ, chấp nhận backfill của mã mới và chỉ cập nhật giá trị khi receipt phù hợp. [Mẫu Silver và checklist](silver-implementation-guide.md)
