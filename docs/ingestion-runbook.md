# Runbook ingestion — CLI, watermark và danh mục

> [Nghiệm thu 50 mã](reports/phase-1a-acceptance-2026-12-05.md) · [Hợp đồng ingestion](ingestion_design.md) · [Docker local](docker-local.md)

CLI đã ghi dữ liệu thật cho 50 mã vào Raw/Bronze và PostgreSQL State, kiểm rerun, replay và phục hồi lỗi. Đây là nghiệm thu ingestion local; chất lượng nguồn vẫn `review_required`. Silver/Gold, Serving nghiệp vụ và DAG tự động thuộc các phase tiếp theo.

## 1. Các slice đã hoàn thành

| Slice | Implementation thực tế | Kiểm chứng |
|---|---|---|
| 1 — Plumbing | Config/seed 50 mã, dependency pins, Docker build context | Config/universe, build image |
| 2 — Common | `src/common/{config,logging,rate_limit,lock,lake_writer}.py` | Raw bytes/checksum, lock, atomic replace, merge cũ/mới |
| 3 — Schema/validator | `src/ingestion/{schemas,validator}.py` | Decimal, UTC, nến mở, stale, OHLC, mapping/null |
| 4 — State | `sql/state/001_ingestion_state.sql`, `002_universe_history.sql`, `src/ingestion/state_store.py` | Identity guard, transaction, watermark và universe history thực PostgreSQL |
| 5 — Nguồn | `src/providers/market.py` tái sử dụng logic probe đã kiểm chứng | Phân trang, retry, listing coverage, 4 bulk response |
| 6 — Điều phối | `src/ingestion/{batch_runner,cli,audit}.py` | Group theo partition, rerun, offline replay |
| 7 — Nghiệm thu | `tests/integration/test_phase1a_pipeline.py`, `scripts/verify_phase1a.py` | Smoke 5 → full 50 → rerun → replay → fault/recovery |

`market.py` là implementation nguồn dùng chung; `scripts/probe_market_apis.py` giữ CLI/import cũ cho các công cụ review. Không tạo thêm ba class chỉ để bọc cùng HTTP client.

## 2. Hợp đồng đã chốt trước khi ghi Bronze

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

## 3. Đường đi của một lượt chạy

1. Đọc config, seed và policy nguồn; kiểm danh mục, URI local và identifier prefix. Credentials lấy từ environment runtime, không in DSN.
2. Lấy kernel file lock tại lake và session advisory lock PostgreSQL của project. Identity guard xác nhận đúng database/owner non-superuser. `.lake-id` gắn UUID của lake với state prefix, tránh dùng nhầm watermark dù Docker mount cùng đường dẫn.
3. Tính cửa sổ từng dataset; kiểm metadata Binance/OKX. Thread pool tối đa 6, token budget theo host, phân trang và retry có giới hạn, tôn trọng `Retry-After`. 418/451 hoặc weight vượt budget dừng host trong lượt đó.
4. Mỗi response, kể cả lỗi/retry, được ghi Raw bất biến và manifest trước parse. `.runs/<run_id>/` giữ context, archive và source report.
5. Validator loại nến mở/stale, kiểm schema, UTC, OHLC và Decimal. Dòng sai giữ Raw và `_quarantine/<dataset>/<run_id>-<symbol>.jsonl.gz`; task lỗi/gap không tiến watermark. Mã thiếu OKX theo seed ghi `not_configured`.
6. Gom mọi mã theo `(dataset, dt)` rồi merge một lần/partition vào `bronze/<dataset>/dt=YYYY-MM-DD/part-0.parquet`, ZSTD. Ghi temp → flush/fsync → replace; fsync directory trên Linux.
7. Sau khi các partition liên quan bền vững mới commit task + watermark trong cùng transaction PostgreSQL. `GREATEST` chặn watermark lùi. Lỗi ghi dataset nào chặn commit dataset đó; dataset khác có thể thành công.
8. Audit số dòng, business hash, duplicate và partition; lưu report/run log. Exit 0 là execution `completed`, exit 2 là `partial`; xem riêng `assessment`, `source_quality`, `completeness_gate_passed` để đánh giá nguồn.

Atomic theo **từng file partition**, tiếp theo là **task/watermark từng mã/dataset**. Consumer đọc trực tiếp trong lúc ghi có thể thấy partition khác lượt. Chưa có WAP toàn lake; Serving nghiệp vụ thuộc phase sau.

## 4. CLI hiện có

Lệnh dưới đây chạy **trong runtime container**, mount lake ghi được tại `/data/lake` và nhận owner environment đúng project. Xem caps/mount ở [runbook](docker-local.md#ingestion-phase-1a). Không chạy đồng thời writer khác.

```sh
# Mặc định đủ 50; initial 168h/365d, lần sau dùng watermark.
python -m src.ingestion.cli all --to 2026-12-05T02:00:00Z --state-table-prefix p1a50_
python -m src.ingestion.cli hourly --symbols BTC,ETH
python -m src.ingestion.cli daily

# Backfill nến, không phải backfill TVL.
python -m src.ingestion.cli backfill --symbols BTC --dataset binance_1h \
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

## 5. Test và bằng chứng

```powershell
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

Fixture HTTPX hữu hạn kiểm cross-midnight, Decimal/null, rerun, replay chặn HTTP, giá mới hơn, watermark Binance/OKX riêng và fault injection. Unit StateStore dùng mock; **kiểm PostgreSQL thực là lượt live local riêng**. CI không gọi API live.

`scripts/verify_phase1a.py` dùng DuckDB đọc độc lập tất cả giá/volume với trường nguồn, xác minh Raw và đọc state qua identity guard. Script kiểm cụ thể bộ artifact/prefix `p1a50_`, `p1areplay_`, hai lake fault của ngày nghiệm thu; không phải công cụ truy vấn database tùy ý.

Ngày 05/12: **50 test đạt**, 197 task cấu hình thành công, 0 duplicate/partition sai; initial/rerun/replay/old replay cùng business hash. Hai lỗi trước Bronze và trước commit không nâng watermark; retry phục hồi đúng. Xem [báo cáo](reports/phase-1a-acceptance-2026-12-05.md) cho từng mã và giới hạn nguồn.

## Version danh mục

Loader chốt snapshot đủ 50 mã trước khi lọc `--symbols`. Thay đổi mapping hoặc thành viên tạo version mới. Snapshot bất biến ở `lake/universe/versions/<version>.json`. PostgreSQL ghi selection khi quan sát cấu hình và cung cấp khoảng hiệu lực qua `state.<prefix>universe_membership`. Lượt A → B → A có hai version và ba lần chọn. Selection ghi trước khi fetch, kết quả hoàn thành nằm trong run/task log.

Mã mới bắt đầu bằng initial window. Mã rời giữ toàn bộ dữ liệu và watermark. Mã quay lại với cùng identity dùng watermark đã lưu. Replay lấy mapping từ context của lượt gốc và giữ selection hiện hành. Mã tái sử dụng ticker cần xác minh identity trước khi nối chuỗi. [Code](../src/ingestion/universe.py) · [Migration](../sql/state/002_universe_history.sql) · [Kiểm thử đổi danh mục](../tests/integration/test_phase1a_pipeline.py)

## Phần tiếp theo

- Backfill TVL history riêng với semantics nguồn sửa lịch sử/point-in-time rõ ràng; snapshot không thay thế lịch sử.
- Thêm StateStore integration trên PostgreSQL dùng một lần trong CI; hiện có integration offline và nghiệm thu PostgreSQL local.
- Phase 1B tiếp tục từ [bốn view Bronze](bronze-implementation-guide.md) sang [Silver](silver-implementation-guide.md), policy NULL/coverage và insight; chưa dùng mcap metadata rời rạc như market cap đầy đủ 50 mã.
- Phase 1C bổ sung DAG, Serving publish và monitoring. Scheduler chung tiếp tục tắt đến khi có yêu cầu bật lịch riêng.
