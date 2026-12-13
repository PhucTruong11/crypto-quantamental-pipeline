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
7. Audit Bronze dưới khóa writer trước khi ghi state. Dataset có lỗi merge, khóa trùng hoặc sai partition không được tiến watermark. Lỗi đọc Parquet có thể làm dừng cả lượt trước bước ghi state.
8. Ghi task và watermark trong cùng transaction PostgreSQL cho từng mã và dataset. `GREATEST` chặn watermark lùi. Xem riêng `assessment`, `source_quality`, `completeness_gate_passed` và `freshness` trong `reports/<run_id>.json`. Exit 0 khi thực thi hoàn tất, exit 2 khi `partial`.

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

### Kiểm tra khi review một lượt chạy

| Bước | Tình huống cần phân biệt | Cách đọc kết quả |
|---|---|---|
| CLI | Lẫn capture với replay | `--replay-run` bắt buộc khi replay. `--source-lake` chỉ dùng khi replay. `--from` và `--dataset` dành cho backfill, hai đầu cửa sổ phải khớp biên UTC. |
| Raw | Đúng checksum nhưng sai mã hoặc sàn | Kiểm metadata của từng lần thử, run, URL, instrument, interval và loại metric trước khi merge. Retry hợp lệ giữ lịch sử lỗi và lấy phản hồi cuối cùng. Body có thể tái sử dụng trong lượt, giới hạn 32 MiB. |
| Nến | Hai giá khác nhau cùng khóa | Loại cả nhóm khỏi lô, giữ từng bản trong quarantine và giữ nguyên giá Bronze cũ nếu đã có. Mã đó không tiến watermark. Khóa khác hợp lệ vẫn được ghi. |
| State | `rows` và `rows_written` | `rows` đếm dòng được nhận. `rows_written` bằng `inserted + changed + metadata_refreshed` theo mã trên các partition đã ghi thành công. `skipped` là bản cũ hoặc giống hệt. `unmerged` là dòng chưa xử lý xong do lỗi. |
| Độ mới | Chất lượng lô và độ trễ hiện tại | `stale_hours` theo config tại lúc capture, archive cũ dùng 3 giờ. `freshness[dataset][symbol].lag_intervals` so lần ghi nhận mới nhất trong Bronze với nến vừa đóng theo UTC hoặc ngày nhận snapshot. Replay lịch sử có thể thành công và vẫn trễ. |

**Kiểm toán độc lập.** Lệnh `audit` luôn đọc lại Bronze, trả mã khác 0 khi thiếu lake, dataset hiện diện nhưng trống, sai partition hoặc trùng khóa. Chỉ kiểm các dataset có trong lake, không mặc định phải đủ cả bốn khi mới chạy hourly. Đối chiếu thêm danh mục và khoảng ngày kỳ vọng để phát hiện mất hẳn một dataset hoặc thiếu ngày.

**Tái sử dụng audit.** Khi chạy job, writer kiểm SHA-256 của từng file. File đổi được kiểm tiếp theo nội dung nghiệp vụ. Nếu chỉ đổi metadata thì giữ kết quả cũ. Đổi dữ liệu nghiệp vụ hoặc tập ngày sẽ tính lại toàn dataset bằng thứ tự khóa toàn cục. SQLite tạm sắp xếp hàng trên đĩa khi cần. `audit_stats` đếm partition riêng biệt cần đọc nội dung và partition tái sử dụng. Mọi lượt vẫn đọc byte của file để kiểm checksum.

**Phục hồi.** `.bronze-audit-v1.json` là cache dẫn xuất tại gốc lake. Thiếu cache hoặc sai checksum sẽ tính lại. Khi nghi ngờ, chạy `audit` độc lập trước. Nếu cần tạo lại cache, dừng writer của đúng project và đổi tên file cache để giữ bản đối chứng trước lượt kế tiếp. Không thay đổi `.lake-id`, Raw hay watermark. Khi quay lại phiên bản cũ, lưu ý `rows_written` cũ đếm đầu vào, kết quả lịch sử không được sửa hồi tố.

## 5. Test và bằng chứng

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

## Version danh mục

Loader chốt snapshot đủ 50 mã trước khi lọc `--symbols`. Thay đổi mapping hoặc thành viên tạo version mới. Snapshot bất biến ở `lake/universe/versions/<version>.json`. PostgreSQL ghi selection khi quan sát cấu hình và cung cấp khoảng hiệu lực qua `state.<prefix>universe_membership`. Lượt A → B → A có hai version và ba lần chọn. Selection ghi trước khi fetch, kết quả hoàn thành nằm trong run/task log.

Mã mới bắt đầu bằng initial window. Mã rời giữ toàn bộ dữ liệu và watermark. Mã quay lại với cùng identity dùng watermark đã lưu. Replay lấy mapping từ context của lượt gốc và giữ selection hiện hành. Mã tái sử dụng ticker cần xác minh identity trước khi nối chuỗi. [Code](../src/ingestion/universe.py) · [Migration](../sql/state/002_universe_history.sql) · [Kiểm thử đổi danh mục](../tests/integration/test_phase1a_pipeline.py)

## Phần tiếp theo

- Backfill TVL history riêng với semantics nguồn sửa lịch sử/point-in-time rõ ràng; snapshot không thay thế lịch sử.
- Thêm StateStore integration trên PostgreSQL dùng một lần trong CI; hiện có integration offline và nghiệm thu PostgreSQL local.
- Phase 1B tiếp tục từ [bốn view Bronze](bronze-implementation-guide.md) sang [Silver](silver-implementation-guide.md), policy NULL/coverage và insight; chưa dùng mcap metadata rời rạc như market cap đầy đủ 50 mã.
- Phase 1C bổ sung DAG, Serving publish và monitoring. Scheduler chung tiếp tục tắt đến khi có yêu cầu bật lịch riêng.

## Kiểm chứng live trên Docker ngày 13/12/2026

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
