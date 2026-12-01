# Phase 1A Implementation Plan (Chi tiết theo từng Slice để tự code)

> Phiên bản: 1.0 | Liên kết: [Kế hoạch nghiệm thu Phase 1A](phase-1a-plan-2026-11-30.md) · [Thiết kế Ingestion](ingestion_design.md) · [Runbook Docker](docker-local.md)
>
> Tài liệu này chia **Phase 1A** thành **7 lát cắt nhỏ tuần tự (Slice 1 → Slice 7)**. Làm xong lát cắt nào chạy `ruff` + `pytest` xanh ngay lát cắt đó rồi mới đi tiếp.

---

## Tiến độ tổng quan

| Slice | Phạm vi | File chính | Trạng thái |
|---|---|---|---|
| **Slice 1** | Plumbing, deps, Docker context, config & danh mục 50 mã | `requirements.txt`, `pyproject.toml`, `Dockerfile`, `.dockerignore`, `config/pipeline.yaml`, `dbt/seeds/dim_asset_universe.csv` | ✅ **Đã triển khai** |
| **Slice 2** | Tầng dùng chung (config, logging, rate limit, lock, LakeWriter) | `src/common/{config,logging,rate_limit,lock,lake_writer}.py` | ⬜ Chờ code |
| **Slice 3** | Schema `Decimal` & Validator 5 lớp phòng thủ | `src/ingestion/{schemas,validator}.py` | ⬜ Chờ code |
| **Slice 4** | Migration SQL & PostgreSQL State Store | `sql/state/001_ingestion_state.sql`, `src/ingestion/state_store.py` | ⬜ Chờ code |
| **Slice 5** | 3 Adapters nguồn (Binance, OKX, DefiLlama Bulk) | `src/providers/{base,binance,okx,defillama}.py` | ⬜ Chờ code |
| **Slice 6** | Batch Runner, Partition Merge, Replay & CLI | `src/ingestion/{batch_runner,cli}.py` | ⬜ Chờ code |
| **Slice 7** | Fixtures offline + Kiểm chứng Live (5 mã → 50 mã) | `tests/fixtures/`, `tests/integration/`, `.local/phase1a/report.json` | ⬜ Chờ code |

---

## Slice 1 — Plumbing, Cấu hình & Danh mục 50 mã *(✅ Đã hoàn thành)*

Các hạng mục đã thiết lập sẵn trong repo:
- [requirements.txt](file:///d:/Dev/Project/Stock_Prediction/requirements.txt): đã pin `httpx==0.28.1`, `pydantic==2.14.4`, `pyarrow==25.0.1`, `pyyaml==6.0.3` tương thích tuyệt đối với `dbt-core==1.12.6`, `duckdb==2.0.0`, `streamlit==1.62.0`.
- [pyproject.toml](file:///d:/Dev/Project/Stock_Prediction/pyproject.toml): `pythonpath = [".", "infra/runtime"]` để `pytest` import được `src.*`.
- [.dockerignore](file:///d:/Dev/Project/Stock_Prediction/.dockerignore) & [Dockerfile](file:///d:/Dev/Project/Stock_Prediction/Dockerfile): mở whitelist & copy `config/`, `sql/`, `src/` vào `/app` cùng `ENV PYTHONPATH=/app`.
- [.github/workflows/ci.yml](file:///d:/Dev/Project/Stock_Prediction/.github/workflows/ci.yml): bổ sung `src` vào `python -m compileall -q infra src tests`.
- [config/pipeline.yaml](file:///d:/Dev/Project/Stock_Prediction/config/pipeline.yaml): tham số concurrency, weight budget, lookback và ngưỡng gate.
- [dbt/seeds/dim_asset_universe.csv](file:///d:/Dev/Project/Stock_Prediction/dbt/seeds/dim_asset_universe.csv): đủ **50 mã curated thuộc 5 ngành** (`15 Layer1`, `15 DeFi`, `8 Layer2`, `7 Infra`, `5 Pay/Meme`), không chứa mã delist (`MATIC`/`MKR`/`TON`).
- [tests/unit/test_slice1_config.py](file:///d:/Dev/Project/Stock_Prediction/tests/unit/test_slice1_config.py): test kiểm tra config và seed 50 mã.

---

## Slice 2 — Tầng dùng chung `src/common/` *(Ước tính: 1–2 giờ)*

**Mục tiêu:** Cô lập toàn bộ IO đĩa, HTTP retry/throttle, khóa ghi và structured logging ra khỏi logic nghiệp vụ.

### 2.1 Chi tiết từng file cần viết

1. **`src/common/config.py`**
   - Dataclass / Pydantic model `PipelineConfig` đọc từ `config/pipeline.yaml` + biến môi trường:
     - `binance_base_url` (`BINANCE_BASE_URL`), `okx_base_url` (`OKX_BASE_URL`), `defillama_base_url` (`DEFILLAMA_BASE_URL`)
     - `lake_uri` (`LAKE_URI`, mặc định `file:///data/lake`)
     - `state_schema` (mặc định `state`) và `state_table_prefix` (mặc định `""`, dùng `"p1a_"` khi chạy thử cô lập)
   - Hàm `load_universe(csv_path, symbols_filter: list[str] | None = None) -> list[AssetSpec]` đọc `dbt/seeds/dim_asset_universe.csv`, lọc `is_active == "true"`, và cắt theo `--symbols` nếu người dùng truyền danh sách 5 mã thử.

2. **`src/common/logging.py`**
   - Hàm `get_logger(name)` và `log_event(logger, level, event, **fields)` xuất **1 dòng JSON/event** (`ts_utc`, `level`, `event`, `run_id`, `tick_id`, `symbol`, `dataset`, `http_status`, `rows`, `duration_ms`).
   - Quy tắc bảo mật: **không bao giờ log password/DSN/credentials**.

3. **`src/common/rate_limit.py`**
   - `class TokenBucket`:
     - `__init__(self, rate_per_min: int = 1200, capacity: int | None = None)`
     - `acquire(self, weight: int = 1) -> None`: thread-safe dùng `threading.Lock` + `time.monotonic()`.
   - `def request_with_retry(client, method, url, *, params=None, headers=None, bucket=None, weight=1, max_retries=4, weight_pause_threshold=3000) -> httpx.Response`:
     - Gọi `bucket.acquire(weight)` trước mỗi request.
     - Đọc header `X-MBX-USED-WEIGHT-1M` (nếu có): vượt `weight_pause_threshold` thì chủ động `time.sleep(2.0)`.
     - Khi gặp `HTTP 429`, `5xx`, hoặc `httpx.TimeoutException`/`TransportError`:
       - Nếu có header `Retry-After` → sleep đúng số giây đó (có giới hạn trần hợp lý).
       - Nếu không → exponential backoff có jitter (`min(30, 1.5 * 2**attempt + random.uniform(0, 0.5))`).
     - Không retry lỗi client `400/404` (trừ `429`), raise ngay để cô lập mã hỏng.

4. **`src/common/lock.py`**
   - Context manager `project_write_lock(lake_root: Path, timeout_seconds: float = 30.0)`:
     - Tạo file lock `.lock` trong thư mục lake (`os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)` — chạy giống nhau trên cả Windows host lẫn Linux container), giải phóng bằng `os.unlink` trong `finally`.
     - Đảm bảo 2 lệnh CLI không ghi đè cùng 1 partition cùng lúc.

5. **`src/common/lake_writer.py`**
   - Helper `resolve_lake_root(lake_uri: str) -> Path`: hỗ trợ `file:///data/lake` và đường dẫn local; raise `NotImplementedError` nếu gặp `s3://` hoặc `gs://` (để dành Phase 3, giữ đúng ranh giới interface).
   - Helper nội bộ `_atomic_write_bytes(dest: Path, data: bytes)`: ghi ra `dest.with_suffix(dest.suffix + ".tmp.<pid>")` → `f.flush()` → `os.fsync(f.fileno())` → `os.replace(tmp, dest)`.
   - Lớp `LocalLakeWriter(root: Path)`:
     - **`write_raw(source, dataset, dt_utc, tick_id, payload, meta) -> RawArtifact(path, sha256, bytes_written)`**
       - Đường dẫn: `raw/source={source}/dataset={dataset}/dt={YYYY-MM-DD}/part-{tick_id}.jsonl.gz`
       - Tính `sha256` của canonical JSON bytes (`json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")`) rồi lưu envelope JSONL nén gzip gồm `meta` (`_ingested_at`, `_run_id`, `_tick_id`, `_body_sha256`, `source`, `dataset`, `symbol`, `http_status`) + `payload`.
     - **`read_raw(path: Path) -> tuple[dict, Any]`**
       - Giải nén `.jsonl.gz`, tính lại `SHA-256` trên `payload` và **assert khớp `_body_sha256`** (lệch → raise `ValueError("Raw checksum mismatch")`).
     - **`write_quarantine(dataset, dt_utc, tick_id, bad_rows: list[dict]) -> Path | None`**
       - Đường dẫn: `_quarantine/{dataset}/dt={YYYY-MM-DD}/part-{tick_id}.jsonl.gz`.
     - **`merge_and_write_bronze(dataset, dt_utc, new_rows, schema: pa.Schema, pk_cols: tuple[str, ...], order_col: str = "_ingested_at") -> MergeStats`**
       - Đường dẫn: `bronze/{dataset}/dt={YYYY-MM-DD}/part-0.parquet` *(hoặc `part-{tick_id}.parquet` nếu muốn compaction sau — ở Phase 1A, ghi/merge về `part-0.parquet` trên mỗi partition `dt` hoặc merge toàn bộ `part-*.parquet` giúp kiểm chứng 0 khóa trùng cực rõ)*.
       - Nếu file đã tồn tại → đọc bảng cũ bằng PyArrow/DuckDB → gộp `old + new_rows` → **dedupe theo `pk_cols`, giữ dòng có `order_col` (`_ingested_at`) lớn nhất** (đảm bảo replay lịch sử cũ **không ghi đè** bản mới hơn!) → sort tăng dần theo `pk_cols` → ghi **Parquet nén ZSTD** ra `.tmp` → `fsync` → `os.replace`.
       - Trả về `MergeStats(path, rows_before, rows_written, keys_changed, duplicate_keys=0)`.

### 2.2 Test & Verify Slice 2
Viết `tests/unit/test_lake_writer.py`:
- [ ] `write_raw` + `read_raw` khớp `SHA-256`; sửa 1 byte payload báo lỗi mismatch.
- [ ] `merge_and_write_bronze` chạy 2 lần dữ liệu chồng lấn → `0` khóa trùng; bản `_ingested_at` cũ hơn không ghi đè bản mới hơn.
- [ ] `TokenBucket` giữ nhịp đúng khi gọi đa luồng; `request_with_retry` tôn trọng `Retry-After` trên mock `429`.

```powershell
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest tests/unit/test_lake_writer.py -q
```

---

## Slice 3 — Schema `Decimal` & Validator (`src/ingestion/schemas.py`, `validator.py`) *(~1–2 giờ)*

**Mục tiêu:** Mọi dòng dữ liệu trước khi vào Bronze đều phải đi qua 5 lớp phòng thủ đã rút ra từ Stress-Test 50 mã.

### 3.1 Chi tiết cần viết

1. **`src/ingestion/schemas.py`**
   - **`CandleBar(BaseModel)`:**
     - `symbol: str`, `venue: Literal["binance", "okx"]`, `interval: Literal["1h", "1d"]`
     - `bar_ts: datetime` (bắt buộc timezone UTC), `close_time: datetime` (UTC)
     - `open`, `high`, `low`, `close`: `Decimal` (`> 0`)
     - `volume`, `quote_asset_volume`: `Decimal` (`>= 0`)
     - `number_of_trades`: `int | None` (`>= 0`, Binance có, OKX `None`)
     - `taker_buy_base_vol`, `taker_buy_quote_vol`: `Decimal | None` (`>= 0`, Binance có, OKX `None`)
     - `@model_validator(mode="after")`:
       - `high >= max(open, close)` và `low <= min(open, close)`
       - `close_time > bar_ts`
       - Nếu có `taker_buy_quote_vol`: `taker_buy_quote_vol <= quote_asset_volume + Decimal("0.01")`
   - **`DefiLlamaSnapshotRow(BaseModel)`:**
     - `snapshot_dt: date` (ngày quan sát UTC), `symbol: str`, `sector: str`
     - `tvl_usd`, `fees_24h`, `fees_7d`, `fees_30d`, `rev_24h`, `rev_7d`, `rev_30d`: `Decimal | None` (giữ `None` khi thiếu mapping, không điền `0`)
     - `tvl_source_kind: Literal["chain", "protocol", "none"]`
   - Khai báo sẵn **`CANDLE_ARROW_SCHEMA`** và **`DEFILLAMA_ARROW_SCHEMA`** (PyArrow) dùng `pa.decimal128(28, 9)` (khớp chuẩn cả DuckDB lẫn BigQuery `NUMERIC(28, 9)`!) và `pa.timestamp("us", tz="UTC")`.

2. **`src/ingestion/validator.py`**
   - **`validate_candle_batch(symbol, venue, interval, raw_items, ingest_ts, expected_closed_bar_ts, stale_lag_hours=3) -> CandleValidationResult`:**
     - Parse từ raw array Binance (12 cột) hoặc OKX (9 cột, yêu cầu `confirm == "1"`).
     - **Lọc nến mở:** nếu `close_time >= ingest_ts` → bỏ qua, tăng `dropped_unclosed += 1` (**không** cho vào `quarantine`, **không** nâng watermark).
     - **Bắt lỗi schema/OHLC:** bắt `ValidationError` / `InvalidOperation` → append vào `quarantine_rows` kèm `error_reason` + raw payload.
     - **Bắt Silent Stale Symbol:** nếu `valid_rows` không rỗng và `max(r.close_time for r in valid_rows) < expected_closed_bar_ts - timedelta(hours=stale_lag_hours)` → gắn `is_stale = True`.
     - **Bắt khoảng thiếu nội bộ (gap check):** đếm số nến thiếu giữa `min(bar_ts)` và `max(bar_ts)` theo bước `1h`/`1d` để ghi vào báo cáo.
   - **`build_defillama_snapshots(universe, protocols_raw, chains_raw, fees_raw, revenue_raw, snapshot_dt) -> tuple[list[DefiLlamaSnapshotRow], list[dict]]`:**
     - **Quy tắc gộp `parentProtocol` chuẩn (tránh cộng gấp đôi):**
       - Gom danh sách protocol theo `parent_key = p["parentProtocol"].removeprefix("parent#").lower()` (nếu có) hoặc `p["slug"].lower()`.
       - Kiểm tra xem trong `protocols_raw` có bản ghi trùng chính `parent_key` (tổng cấp cha) không; chỉ cộng tổng các bản ghi con (`aave-v2`, `aave-v3`) khi chưa có bản ghi tổng cấp cha — tránh double-count!
     - Tra `chain_name` trong `chains_raw` (so khớp lowercase, ví dụ `"op mainnet"`), tra `tvl_slug` trong map đã gộp, tra `fees_slug` trong `fees_raw["protocols"]` và `revenue_raw["protocols"]`.
     - Mã không có mapping (`RENDER`, `LINK`, `DOGE`...) → giữ `None` toàn bộ cột on-chain.

### 3.2 Test & Verify Slice 3
Viết `tests/unit/test_validator.py`:
- [ ] Nến mở (`close_time >= ingest_ts`) bị loại, không vào Bronze, không vào quarantine.
- [ ] Mã `MATIC` (HTTP 200 nhưng nến cuối từ 2024) bị gắn `is_stale = True`.
- [ ] Giá nhỏ `"0.00000357"` giữ nguyên `Decimal("0.00000357")`; dòng `high < close` vào quarantine kèm lý do.
- [ ] DefiLlama gộp `aave-v2 + aave-v3` đúng tổng; không cộng gấp đôi nếu đã có tổng cấp cha; `RENDER` giữ `None`.

```powershell
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest tests/unit/test_validator.py -q
```

---

## Slice 4 — SQL State Migration & `StateStore` (`sql/state/`, `src/ingestion/state_store.py`) *(~1 giờ)*

**Mục tiêu:** Lưu watermark, trạng thái từng mã và log phiên chạy vào PostgreSQL `crypto_quant_dev` bằng quyền `crypto_quant_owner`.

### 4.1 Lưu ý quyền quan trọng trên `airflow-platform`
- Theo [AGENTS.md](file:///d:/Dev/Project/Stock_Prediction/AGENTS.md), `crypto_quant_owner` có quyền `CREATE` trong schema **`state`** và **`serving`** (nhưng là non-superuser nên không tự `CREATE SCHEMA` cấp database).
- Vì vậy, để cô lập lượt thử Phase 1A mà không phải đụng admin provision schema mới, hãy hỗ trợ **`table_prefix`** trong `StateStore` (ví dụ chạy thử đặt `--state-table-prefix p1a_` → tạo `state.p1a_ingestion_watermark`, `state.p1a_ingestion_task_state`, `state.p1a_pipeline_run_log`; chạy thật để rỗng `""` → dùng bảng chính trong `state`).

### 4.2 Chi tiết file cần viết

1. **`sql/state/001_ingestion_state.sql`:**
   - 3 bảng với placeholder `{schema}` và `{prefix}` (chỉ chấp nhận regex `^[a-z0-9_]*$`):
     - `{schema}.{prefix}ingestion_watermark` (`PK(symbol, dataset)`, `last_bar_ts timestamptz`, `last_success_at timestamptz`, `status text`)
     - `{schema}.{prefix}ingestion_task_state` (`PK(tick_id, symbol, dataset)`, `status CHECK IN ('queued','running','ok','empty','stale','error','dlq')`, `attempts`, `rows_written`, `error_msg`, `started_at`, `finished_at`)
     - `{schema}.{prefix}pipeline_run_log` (`PK(dag_id, run_id)`, `tick_id`, `started_at`, `finished_at`, `symbols_ok`, `symbols_empty`, `symbols_stale`, `symbols_error`, `rows_ingested`, `max_lag_seconds`, `status`, `db_size_bytes`)

2. **`src/ingestion/state_store.py`:**
   - Dùng lại `connect("owner")` từ `infra/runtime/db.py` (luôn kiểm `current_database() == 'crypto_quant_dev'`, `current_user == 'crypto_quant_owner'`, non-superuser).
   - Các method:
     - `ensure_tables()` — chạy `001_ingestion_state.sql` idempotent.
     - `get_watermark(symbol, dataset) -> datetime | None`
     - `advance_watermark(symbol, dataset, max_closed_bar_ts, status="active")`:
       ```sql
       INSERT INTO state.{prefix}ingestion_watermark (symbol, dataset, last_bar_ts, last_success_at, status)
       VALUES (%s, %s, %s, now(), %s)
       ON CONFLICT (symbol, dataset) DO UPDATE
       SET last_bar_ts     = GREATEST(state.{prefix}ingestion_watermark.last_bar_ts, EXCLUDED.last_bar_ts),
           last_success_at = now(),
           status          = EXCLUDED.status;
       ```
     - `upsert_task_state(...)` và `upsert_run_log(...)`.

### 4.3 Test & Verify Slice 4
Viết `tests/unit/test_state_store.py` (mock connection như `test_db_identity.py`):
- [ ] Validate chống SQL injection cho `schema`/`table_prefix` (ký tự lạ phải raise `ValueError`).
- [ ] Kiểm câu SQL `advance_watermark` dùng `GREATEST(...)` và chỉ truyền `timestamptz` UTC.

---

## Slice 5 — 3 Adapters nguồn (`src/providers/`) *(~2–3 giờ)*

**Mục tiêu:** Đóng gói toàn bộ chi tiết HTTP của Binance, OKX, DefiLlama; mọi adapter đều nhận `httpx.Client` từ ngoài để unit test chạy 100% offline qua `httpx.MockTransport`.

### 5.1 Chi tiết từng file

1. **`src/providers/base.py`**
   - Dataclass `RawFetchResult(source, dataset, symbol, http_status, fetched_at, payload, used_weight=None, pages=1)`.
   - Hàm tiện ích `floor_to_interval(dt, interval)` để tính `expected_closed_bar_ts` chuẩn UTC.

2. **`src/providers/binance.py`**
   - `BinanceProvider(base_url, client, bucket, max_retries=4)`:
     - `fetch_exchange_info() -> tuple[RawFetchResult, dict[str, str]]`: gọi `GET /api/v3/exchangeInfo` (20 weight), trả map `{binance_symbol: status}`.
     - `fetch_klines(asset, interval, start_ts, end_ts) -> RawFetchResult`:
       - Gọi `GET /api/v3/klines` (`weight=2`, `limit=1000`, `startTime` & `endTime` tính bằng ms UTC).
       - **Phân trang tự động:** nếu trả đủ 1.000 dòng và `last_open_ms + step_ms < end_ms` → tiếp tục kéo trang kế đến khi hết cửa sổ `[start_ts, end_ts]` (có vòng lặp giới hạn an toàn, tránh vòng lặp vô hạn).

3. **`src/providers/okx.py`**
   - `OKXProvider(base_url, client, bucket, max_retries=4)`:
     - `fetch_daily_candles(asset, start_ts, end_ts) -> RawFetchResult`:
       - Nếu `asset.okx_inst_id` rỗng (như `CAKE`, `RUNE`, `FET`) → trả ngay kết quả `skipped / no_mapping`, **không** gọi API và **không** tính là lỗi.
       - Gọi `GET /api/v5/market/candles?instId={inst_id}&bar=1Dutc&limit=100` (hoặc `/history-candles` nếu kéo lịch sử xa hơn 100 ngày).
       - Kiểm `body["code"] == "0"`; lưu nguyên `body["data"]` vào Raw (validator ở Slice 3 sẽ lọc `confirm == "1"`).

4. **`src/providers/defillama.py`**
   - `DefiLlamaProvider(base_url, client, bucket, max_retries=4)`:
     - `fetch_bulk_daily() -> dict[str, RawFetchResult]`: gọi đúng **4 bulk URL** (gửi header `Accept-Encoding: gzip`):
       1. `GET /protocols`
       2. `GET /v2/chains`
       3. `GET /overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyFees`
       4. `GET /overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyRevenue`
     - Tuyệt đối không gọi `/protocol/{slug}` trong luồng daily.

### 5.2 Fixtures & Test Slice 5
Tạo fixtures nhỏ, sạch trong `tests/fixtures/`:
- `tests/fixtures/binance/`: `exchange_info.json`, `klines_1h_cross_midnight.json` (gồm nến `22:00Z`→`03:00Z` + 1 nến chưa đóng), `klines_stale_matic.json`, `klines_bad_ohlc.json`.
- `tests/fixtures/okx/`: `candles_1d_utc.json` (gồm cả `confirm="1"` và `confirm="0"`).
- `tests/fixtures/defillama/`: `protocols.json` (có `aave-v2`, `aave-v3` mang `parentProtocol="parent#aave"`), `chains.json` (có `OP Mainnet`), `fees.json`, `revenue.json`.

Viết `tests/unit/test_providers.py` dùng `httpx.MockTransport` verify:
- [ ] Binance phân trang 2 page ghép đủ nến không mất mốc.
- [ ] Mock `HTTP 429` có `Retry-After: 0` retry thành công.
- [ ] OKX bỏ qua mã không có `okx_inst_id` (`CAKE`) sạch sẽ.
- [ ] DefiLlama gọi đúng 4 bulk endpoints.

---

## Slice 6 — Batch Runner, Replay Offline & CLI (`src/ingestion/batch_runner.py`, `cli.py`) *(~2–3 giờ)*

**Mục tiêu:** Ghép toàn bộ E → L thành 1 luồng chạy tuần tự có khóa ghi, chịu lỗi tốt, hỗ trợ `replay-from-raw` 0 request mạng và fault injection để diễn tập hồi phục.

### 6.1 Luồng chuẩn trong `batch_runner.py`
1. Lấy `project_write_lock(lake_root)` ở đầu job.
2. Gọi `state_store.ensure_tables()`.
3. **Luồng `hourly` / `daily` / `backfill`:**
   - Pre-flight `binance.fetch_exchange_info()` → đánh dấu mã không `TRADING` là `stale`.
   - Với danh sách mã `TRADING`, chạy `ThreadPoolExecutor(max_workers=cfg.max_workers)`:
     - Tính cửa sổ `[start_ts, end_ts]`:
       - Nếu có `--from`/`--to` → dùng đúng cửa sổ cố định đó (rất quan trọng cho lượt kiểm thử 5 mã qua `00:00 UTC`).
       - Nếu không → `start_ts = watermark - lookback` (hoặc `now - init_window` nếu chưa có watermark).
     - **Bước 1:** Gọi Provider → ghi Raw `.jsonl.gz` + `SHA-256`.
     - **Bước 2:** Chạy `validate_candle_batch(...)` → ghi `_quarantine/` nếu có dòng lỗi.
     - **Bước 3:** Nhóm dòng hợp lệ theo **`dt = bar.bar_ts.date()` UTC**.
     - **Bước 4:** Với mỗi `dt`, gọi `lake_writer.merge_and_write_bronze(...)` (atomic `.tmp → fsync → os.replace`).
       - *(Hỗ trợ hook tùy chọn `inject_fault: Literal["before_bronze", "before_commit"] | None = None` để kiểm thử hồi phục trong integration test và lượt thử live!)*
     - **Bước 5:** Chỉ sau khi **tất cả** partition `dt` của mã đó ghi xong không lỗi → mới gọi `state_store.advance_watermark(...)` và `upsert_task_state(status="ok")`.
   - Riêng mode `daily`: chạy thêm `okx.fetch_daily_candles(...)` (ghi dataset `okx_ohlcv_1d`) và `defillama.fetch_bulk_daily()` (ghi dataset `defillama_daily` theo ngày quan sát UTC).
   - Kiểm tra Completeness Gate `(ok + empty) / total_active >= 90%`, ghi `pipeline_run_log`, trả về `RunReport` JSON.

4. **Luồng `replay-from-raw` (bắt buộc 0 API call):**
   - **Không** khởi tạo `httpx.Client` (truyền `client=None` hoặc `BlockedNetworkTransport` luôn raise `RuntimeError("HTTP disabled during replay")`).
   - Quét `source_lake/raw/source=.../dataset=.../dt=.../*.jsonl.gz` trong `[--from, --to]`.
   - Đọc qua `read_raw()` (xác minh 100% `SHA-256`) → dùng **`meta["_ingested_at"]` gốc** để đánh giá lại nến đóng → chạy cùng validator + `merge_and_write_bronze` sang `--target-lake`.
   - Vì merge giữ dòng có `_ingested_at` mới hơn, replay dữ liệu cũ sẽ **không bao giờ ghi đè** dữ liệu mới hơn đang có trong đích.

### 6.2 Giao diện `src/ingestion/cli.py`
```powershell
python -m src.ingestion.cli hourly  [--symbols BTC,ETH,SOL,AAVE,UNI] [--from ISO] [--to ISO] [--lake-uri URI] [--state-table-prefix p1a_] [--report PATH]
python -m src.ingestion.cli daily   [--symbols BTC,ETH,SOL,AAVE,UNI] [--from ISO] [--to ISO] [--lake-uri URI] [--state-table-prefix p1a_] [--report PATH]
python -m src.ingestion.cli backfill --dataset ohlcv_1h --from ISO --to ISO [--symbols ...]
python -m src.ingestion.cli replay-from-raw --from YYYY-MM-DD --to YYYY-MM-DD --source-lake PATH --target-lake PATH [--report PATH]
```

---

## Slice 7 — Integration Test Offline & Nghiệm thu Live trên Docker *(~2 giờ)*

### 7.1 Viết `tests/integration/test_phase1a_pipeline.py` (100% offline)
Chạy đủ **6 kịch bản nghiệm thu** trên fixtures + `tmp_path` + mock/in-memory `StateStore`:
1. Chạy lần đầu cửa sổ qua nửa đêm (`22:00Z` → `03:00Z`) → assert sinh đúng **2 partition `dt` UTC**, lọc nến mở, ghi Raw + SHA-256, watermark dừng ở nến đóng cuối cùng.
2. Chạy lại lần 2 chồng lấn → assert DuckDB đếm **`dup_keys == 0`**, số dòng và checksum nghiệp vụ khớp tuyệt đối.
3. Chạy `replay-from-raw` sang `target_lake` khác với mạng bị chặn → assert **`0` HTTP call**, số dòng + tập khóa + checksum nghiệp vụ khớp 100% với lượt 1.
4. Chạy `replay-from-raw` một bản cũ hơn đè lên đích đã có bản mới hơn → assert không ghi lùi giá trị mới và không lùi watermark.
5. Chèn lỗi **`before_bronze`** (giả lập crash trước `os.replace`) → watermark không tăng → chạy lại ra dữ liệu sạch `0` khóa trùng.
6. Chèn lỗi **`before_commit`** (đã `os.replace` Bronze nhưng crash trước khi commit Postgres) → chạy lại ra `0` khóa trùng và watermark tiến đúng mốc cuối.

```powershell
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

### 7.2 Trình tự nghiệm thu Live trên Docker (5 mã → 50 mã)
1. **Xác nhận scheduler chung đang TẮT và rebuild `runtime`:**
   ```powershell
   $running = docker inspect --format '{{.State.Running}}' airflow-platform-airflow-scheduler-1
   if ($LASTEXITCODE -ne 0 -or $running -ne 'false') { throw 'Scheduler chung phải đang tắt!' }
   ./platform.ps1 up -d --no-deps --no-build --wait warehouse-laplaptech
   docker compose --profile tools build runtime
   docker compose --profile tools run --rm --no-deps runtime   # kiểm smoke hạ tầng vẫn PASS
   ```
2. **Chạy 5 mã thử (`BTC,ETH,SOL,AAVE,UNI`) vào lake cô lập `.local/phase1a/lake` + bảng `state.p1a_*`:**
   - Lượt 1 (`hourly` cửa sổ `2026-11-28T22:00:00Z` → `2026-11-29T03:00:00Z` + `daily` cửa sổ đóng + DefiLlama snapshot).
   - Lượt 2 (chạy lại cùng cửa sổ chồng lấn → xác nhận `0` khóa trùng bằng DuckDB).
   - Lượt 3 (`replay-from-raw` sang `.local/phase1a/lake_replay` → xác nhận `0` request mạng & checksum nghiệp vụ khớp 100%).
   - Lượt 4 (fault injection `before_bronze` & `before_commit` → chạy lại xác nhận phục hồi sạch).
3. **Mở rộng đủ 50 mã & chốt báo cáo `.local/phase1a/report.json`:**
   - Chạy `hourly` và `daily` cho toàn bộ 50 mã trong `dbt/seeds/dim_asset_universe.csv`.
   - Ghi lại độ phủ từng nguồn (Binance / OKX / DefiLlama), `row_count`, `dup_keys == 0`, checksum trước/sau, watermark trước/sau và xác nhận lần cuối `airflow-platform-airflow-scheduler-1` vẫn tắt (`false`).
