# Raw ở đâu, xem field thế nào và nối sang dbt ra sao?

> Cập nhật 2026-12-06. Các lệnh dưới đây chỉ đọc file. Không gọi API, không cần Airflow/PostgreSQL. Chạy từ `D:/Dev/Project/Stock_Prediction`.

## 1. Đường dẫn của dữ liệu thật đã nghiệm thu

Lake trên host: **`D:/Dev/Project/Stock_Prediction/.local/phase1a/2026-12-05/lake`**. Đây là lake riêng của bộ 50 mã ngày 05/12; `.local/lake` là mount mặc định khác.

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

## 2. “Raw của Raw” là gì?

Envelope `.jsonl.gz` có đúng hai vùng chính: `meta` và `body_b64`. `body_b64` mã hóa bytes response **sau HTTP decoding, trước parse JSON**; gzip bên ngoài là nén lưu trữ. SHA-256 tính trên bytes này, không phải JSON serialize lại.

Vì vậy không đọc envelope thành một bảng OHLCV rồi dùng `meta`/`body_b64` làm cột giá. Cần giải envelope → đọc mảng/object nguồn → map field. `LocalLakeWriter.read_raw()` đã giải gzip/base64 và kiểm checksum giúp bạn.

Tên file hiện có dạng `<uuid>.json.jsonl.gz`; tìm bằng manifest thay vì đoán tên. Bản `.runs/.../raw/*.json.gz` là body JSON trực tiếp sau giải gzip, không có envelope. Hai bản cùng HTTP body phục vụ đường replay/probe tương thích, không phải hai tập nến để cộng lại.

## 3. Xem một Raw BTC và các field nguồn

Chạy trong PowerShell từ root repo:

```powershell
@'
import json
from decimal import Decimal
from pathlib import Path
from src.common.lake_writer import LocalLakeWriter

lake = Path('D:/Dev/Project/Stock_Prediction/.local/phase1a/2026-12-05/lake')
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

## 4. Xem đúng columns/types mà dbt sẽ đọc

Ví dụ chỉ đọc một partition nhỏ bằng DuckDB in-memory:

```powershell
@'
import duckdb
path = 'D:/Dev/Project/Stock_Prediction/.local/phase1a/2026-12-05/lake/bronze/binance_ohlcv_1h/dt=2026-12-05/part-0.parquet'
with duckdb.connect(':memory:') as connection:
    connection.execute('SET threads=1')
    print(connection.execute('DESCRIBE SELECT * FROM read_parquet(?)', [path]).fetchall())
    print(connection.execute('SELECT symbol,bar_ts,close,_run_id,_raw_file FROM read_parquet(?) WHERE symbol=? ORDER BY bar_ts LIMIT 2', [path, 'BTC']).fetchall())
'@ | .local/ci-venv/Scripts/python.exe -
```

Đọc schema Parquet bằng PyArrow cũng được: `pyarrow.parquet.ParquetFile(path).schema_arrow`. Dùng `ParquetFile` khi kiểm một file để không trộn cột Hive partition với cột nằm bên trong file.

Giá/volume là `DECIMAL(38,18)`, timestamp là UTC; `dt` có thể được reader thêm từ đường dẫn Hive. File schema canonical nằm trong `src/ingestion/schemas.py`.

## 5. Truy ngược một dòng Bronze về Raw

1. Lấy `_raw_file`, `_body_sha256`, `_run_id` từ dòng Bronze.
2. Với nến, mở `lake / _raw_file` bằng `LocalLakeWriter.read_raw()` và so hash.
3. Chọn nến nguồn có open time tương ứng `bar_ts`; xem `raw_fields_json` để đối chiếu đủ 12/9 field.
4. Đọc `.runs/<_run_id>/context.json` để biết cửa sổ/mapping. Lượt mới có `universe_version`, `universe_snapshot` và `universe_selection`; lượt cũ vẫn đọc được nhưng không được tự gán version hiện tại cho nó.
5. Với DefiLlama, `_raw_file` và `_body_sha256` là **JSON map 4 nguồn**. Giải `json.loads`, kiểm từng response; `metrics_json` cho biết phép tổng hợp và trạng thái từng metric.

Nhiều nến cùng response dùng cùng body hash là bình thường: hash thuộc response, không phải hash riêng mỗi dòng.

## 6. Connect khi tự viết dbt

dbt Bronze đọc `bronze/*.parquet` qua macro, không decode lại Raw trong model SQL. Raw dùng cho audit/replay/đổi parser. Xem [chuẩn dbt](dbt-development-guide.md), [bốn view Bronze](bronze-implementation-guide.md) rồi [mẫu Silver](silver-implementation-guide.md).

Không sửa payload Raw để “làm sạch” dữ liệu; sửa validator và replay có kiểm soát. Không gộp archive copy và business Raw thành hai nguồn dữ liệu riêng.
