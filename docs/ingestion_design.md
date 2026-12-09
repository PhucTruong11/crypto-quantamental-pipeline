# Ingestion Layer: Kiến trúc, Hợp đồng Dữ liệu và Chống lỗi Thực chiến

> Phiên bản: 2.0 | Phạm vi: Phase 1 (Batch `1h`/`1d` + DefiLlama Bulk + Backfill) | Liên kết: [architecture.md](architecture.md) · [airflow_orchestration_design.md](airflow_orchestration_design.md) · [dbt_medallion_design.md](dbt_medallion_design.md)

> **Trạng thái 2026-12-05:** CLI Raw/Bronze/state đã nghiệm thu local 50 mã, rerun/replay và fault recovery. Xem [kết quả từng mã](reports/phase-1a-acceptance-2026-12-05.md) và [implementation](ingestion-runbook.md). TVL history, cloud writer và DAG nghiệp vụ chưa triển khai; các phần này bên dưới là thiết kế đích.

---

## 1. Tầm nhìn & Vai trò trong dự án (Project Vision)

Tầng **Ingestion** là "cửa khẩu" duy nhất giao tiếp với thế giới bên ngoài (`Binance`, `OKX`, `DefiLlama`). Nếu tầng này thiết kế cẩu thả, toàn bộ tầng `dbt` và Dashboard phía sau sẽ liên tục sập vì dữ liệu bẩn, nến chưa đóng, mã bị delist ngầm, hoặc bị chặn IP.

**4 mục tiêu thiết kế cốt lõi:**
1. **Raw bất biến (Immutable Raw Lake):** Mọi response API đều được lưu nguyên văn dạng `.jsonl.gz` kèm `body_sha256` trước khi biến đổi. Sau này đổi logic parse hay thêm cột, ta **replay 100% từ Raw** mà không cần gọi lại API.
2. **Tách IO:** `LocalLakeWriter` nhận root từ `LAKE_URI`. Hiện chỉ hỗ trợ local/file URI; `s3://`, `gs://` bị từ chối rõ ràng. Cloud writer thuộc phase sau.
3. **Phòng thủ theo dữ liệu thực tế (Stress-Test Driven):** Tích hợp sẵn 5 lớp bảo vệ cho các lỗi đã gặp thật khi test 50 mã ngày 27/11/2026 (`MATIC/MKR/TON` delist ngầm vẫn trả HTTP 200, nến chưa đóng, `/protocol/curve-dex` nặng 80,75 MB, sai số `float`, ghi lệch partition qua mốc `00:00 UTC`).
4. **Giới hạn tài nguyên và cô lập lỗi:** `ThreadPoolExecutor(6)` + `TokenBucket`, trạng thái độc lập từng mã/dataset. Full ngày 05/12 mất khoảng **89 giây cả container**, receipt API trải khoảng 20,5 giây; chưa đạt hay đo p95 cho mục tiêu 6–7 giây.

---

## 2. Kiến trúc nội bộ Ingestion Service (`src/providers` & `src/ingestion`)

```mermaid
---
config:
  look: classic
---
flowchart TB
    CFG["config/pipeline.yaml + seeds/dim_asset_universe.csv"] --> RUNNER["BatchIngestionRunner"]
    PG_R[("Postgres state: ingestion_watermark")] -->|"đọc last_bar_ts"| RUNNER

    subgraph PRE["Bước 1: Pre-flight Guard"]
        EX["Binance /api/v3/exchangeInfo"] --> CHK["Kiểm tra status == TRADING cho 50 mã"]
    end

    subgraph FETCH["Bước 2: Parallel Fetch (ThreadPool=6 + Shared TokenBucket)"]
        TB["TokenBucket (1.200 weight/phút << trần 6.000)"]
        BN["BinanceProvider (data-api.binance.vision)"]
        OKX["OKXProvider (fallback & đối soát 1d)"]
        DL["DefiLlama: 4 bulk response / 3 URL"]
        TB --- BN
    end

    subgraph VAL["Bước 3: Defensive Validation (Pydantic Decimal)"]
        V1["Lọc close_time < ingest_ts (chặn nến chưa đóng)"]
        V2["Bắt STALE_SYMBOL (max close_time < expected - 3h)"]
        V3["Kiểm tra OHLC invariants + taker_buy <= quote_vol"]
    end

    subgraph WRITE["Bước 4: Atomic Partitioned Write (LakeWriter)"]
        RAW[("raw/source=.../dt=.../part-<tick_id>.jsonl.gz")]
        BRZ[("bronze/<dataset>/dt=date(bar_ts)/part-0.parquet")]
        QRT[("_quarantine/<dataset>/dt=.../part-<tick_id>.jsonl.gz")]
    end

    RUNNER --> PRE --> FETCH
    FETCH -->|"bytes gốc + SHA-256, trước parse"| RAW
    RAW --> VAL
    VAL -->|"hợp lệ (tách theo dt=date(bar_ts))"| BRZ
    VAL -->|"sai schema / vi phạm luật"| QRT
    BRZ -->|"sau khi ghi thành công"| PG_W[("Postgres state: GREATEST(watermark) + ingestion_task_state")]
```

### 2.1 Cấu trúc module cho ba nguồn của project

```text
src/
  common/
    config.py         # YAML + seed + policy; environment runtime
    logging.py        # Structured JSON logger gắn run_id, tick_id, symbol
    rate_limit.py     # TokenBucket thread-safe; retry ở Capture dùng chung
    lock.py           # Kernel file lock; PostgreSQL advisory lock ở StateStore
    lake_writer.py    # LocalLakeWriter: exact Raw bytes, atomic Parquet partition merge
  providers/
    market.py         # Capture/retry, Binance/OKX pagination, DefiLlama bulk, source profile
  ingestion/
    schemas.py        # Pydantic models dùng Decimal (CandleBar, DefiLlamaSnapshot)
    state_store.py    # Đọc/ghi Postgres: ingestion_watermark, ingestion_task_state
    universe.py       # Snapshot hash, mapping freeze và new/removed/returning; state lưu history
    batch_runner.py   # Điều phối ThreadPool, cô lập lỗi từng mã, ghi Raw/Bronze/Quarantine
    validator.py      # Closed/UTC/Decimal/OHLC/gap/stale và snapshot completeness
    audit.py          # Key, partition, row count và business hash
    cli.py            # python -m src.ingestion.cli all|hourly|daily|backfill|replay-from-raw|audit
```

---

## 3. Hợp đồng API, Chính sách & Ngân sách Rate Limit

### 3.1 Binance Public Market Data (`https://data-api.binance.vision`)

- **Chính sách & Legal:** Endpoint chuyên dụng của Binance cho dữ liệu thị trường công khai, **không cần API key**, không vi phạm điều khoản chia sẻ dữ liệu cá nhân/tài khoản, hợp lệ cho public portfolio (kèm dòng ghi chú nguồn & disclaimer không khuyến nghị đầu tư).
- **Giới hạn & Ngân sách thực tế (chạy 24/7):**
  - Trần Binance: `6.000 weight / phút / IP`.
  - Mỗi request `GET /api/v3/klines`: tốn **`2 weight`**, trả tối đa **`1.000` nến/lần gọi** (= **41,6 ngày** nến `1h` hoặc **2,7 năm** nến `1d`).
  - `GET /api/v3/exchangeInfo`: tốn **`20 weight`** (gọi 1 lần đầu mỗi batch).
  - **1 vòng `batch_hourly` (50 mã):** `20 + 50 × 2 = 120 weight` = **2,0% trần 1 phút** (và 1 giờ chỉ gọi 1 lần → **0,033% tổng công suất ngày**).
  - **Cả tuần (24 × 7 = 168 vòng):** `168 × 120 = 20.160 weight/tuần` — hoàn toàn vô hại, cực kỳ lịch sự với server nguồn.
  - **Cơ chế tự phanh:** Đặt `TokenBucket(capacity=1200/min)` (chỉ bằng 20% trần), luôn đọc header `X-MBX-USED-WEIGHT-1M` từ response; nếu vượt `3.000` thì chủ động sleep, nếu gặp `HTTP 429` thì tôn trọng `Retry-After` + exponential backoff có jitter.
- **12 cột dữ liệu kéo được từ `klines` (không chỉ OHLCV):**

| Index | Tên cột chuẩn hoá | Kiểu lưu (Silver) | Ý nghĩa phân tích (Insight) |
|---|---|---|---|
| `0` | `bar_ts` (`open_time`) | `TIMESTAMPTZ` (UTC) | Khoá tự nhiên cùng `(symbol, interval)` |
| `1–4` | `open, high, low, close` | `NUMERIC(38, 18)` | Giá OHLC chính xác cho coin giá nhỏ (`0.0000xxxx`) |
| `5` | `volume` | `NUMERIC(38, 18)` | Khối lượng theo base asset |
| `6` | `close_time` | `TIMESTAMPTZ` (UTC) | Dùng để lọc cứng nến chưa đóng (`close_time < ingest_ts`) |
| `7` | `quote_asset_volume` | `NUMERIC(38, 18)` | Thanh khoản quy đổi sang USDT (`USD volume`) |
| `8` | `number_of_trades` | `BIGINT` | Số lệnh khớp → tính **`avg_trade_size_usd`** (dấu vết cá voi) |
| `9` | `taker_buy_base_vol` | `NUMERIC(38, 18)` | Khối lượng mua chủ động theo base asset |
| `10` | `taker_buy_quote_vol` | `NUMERIC(38, 18)` | Giá trị mua chủ động USDT → tính **`taker_buy_ratio`** (Orderflow) |
| `11` | *(unused)* | Bỏ qua | Trường dự phòng của Binance |


### 3.2 OKX Public API (`https://www.okx.com`) — Fallback & Đối soát chéo

- Lịch sử dùng `GET /api/v5/market/history-candles?instId={BASE}-USDT&bar=1Dutc&limit=300`, phân trang lùi bằng `after`, chỉ nhận `confirm=1`. OKX hiện dùng đối soát; chưa tự thay primary khi Binance lỗi.
- Độ phủ theo `okx_inst_id` trong seed và metadata spot thực tế. Mã chưa cấu hình được ghi `not_configured`; không tự thêm sàn hoặc đổi primary vì giá chênh. Số đo từng cửa sổ nằm trong [báo cáo chất lượng](reports/api-quality-2026-12-02.md) và [review 10 mã](reports/api-review-10-2026-12-04.md).

### 3.3 DefiLlama Public API (`https://api.llama.fi`) — On-chain Fundamentals

- **Quy tắc sống còn (rút ra từ Stress-Test):**
  - **Batch hằng ngày (`batch_daily`):** **TUYỆT ĐỐI CHỈ GỌI 3 BULK ENDPOINT** (bật `Accept-Encoding: gzip`, hoàn tất ~3 giây cho toàn thị trường):
    1. `GET /protocols` → lấy TVL hiện tại, `parentProtocol`, `mcap`, `category`, `chains`.
    2. `GET /v2/chains` → lấy TVL cấp Layer1 / Layer2 (ví dụ `Bitcoin`, `Solana`, `OP Mainnet`, `Arbitrum`).
    3. `GET /overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true` (gọi 2 lần: `dataType=dailyFees` và `dataType=dailyRevenue`) → lấy `total24h`, `total7d`, `total30d`.
  - **TVL history 365 ngày — chưa triển khai:** Thiết kế gọi `/protocol/{slug}` tuần tự, timeout riêng, bật gzip. Phải lưu bytes nguồn bất biến trước khi projection bỏ `tokens`/`tokensInUsd`; đánh giá dung lượng/memory trước khi chạy. Snapshot bulk hiện có không thay thế lịch sử TVL.
  - **Gộp đa phiên bản (`parentProtocol`):** Các giao thức như Aave (`aave-v2`, `aave-v3`) và Uniswap (`uniswap-v2`, `uniswap-v3`, `uniswap-v4`) bị tách thành nhiều bản ghi con. Adapter chuẩn hoá khoá bằng `parentProtocol.removeprefix("parent#")` rồi cộng dồn TVL/Fees; đồng thời tách rõ 3 cột mapping trong seed (`chain_name`, `tvl_slug`, `fees_slug` — ví dụ THORChain dùng `tvl_slug=thorchain-dex` nhưng `fees_slug=thorchain`).

---

## 4. Năm lớp Phòng thủ Dữ liệu (Defensive Ingestion Guards)

| # | Rủi ro thực tế | Cơ chế chặn ở Ingestion | Hành động khi vi phạm |
|---|---|---|---|
| **G1** | Mã bị delist / đổi tên (`MATIC → POL`, `MKR → SKY`, `TON`) | Gọi `exchangeInfo` đầu batch, kiểm tra `status == "TRADING"` | Ghi `ingestion_task_state.status = 'stale'`, cập nhật `watermark.status = 'delisted'`, bắn cảnh báo P2 |
| **G2** | API trả HTTP 200 nhưng chỉ còn nến cũ từ nhiều tháng trước (**Silent Stale**) | So sánh `max(close_time)` của nến đã đóng với `expected_closed_bar_ts - 3h` | Gắn `stale` + cảnh báo; **không** đánh dấu `ok` im lặng |
| **G3** | Binance trả luôn cây nến giờ hiện tại đang chạy (**Unclosed Candle**) | Lọc cứng `close_time < ingest_ts` trước khi validate & ghi | Loại bỏ nến đang mở; **tuyệt đối không dùng để nâng `watermark`** |
| **G4** | Sai số dấu phẩy động (`float`) hoặc bản ghi sai OHLC (`high < close`) | Validate từng dòng qua Pydantic `CandleBar` với `Decimal` | Đẩy riêng dòng lỗi sang `_quarantine/<dataset>/dt=.../` kèm lý do; các dòng hợp lệ vẫn ghi Bronze |
| **G5** | Mất điện / tắt Docker vắt ngang `00:00 UTC` làm nến hôm qua rơi nhầm vào thư mục hôm nay | Writer nhóm DataFrame theo **`dt = date(bar_ts)`** (event date UTC), ghi tách từng partition | Đảm bảo Hive Partition Pruning ở `dbt` luôn tìm thấy đúng nến của từng ngày |

---

## 5. Watermark, Lookback, Tự phục hồi & Replay

### 5.1 Công thức kéo nến & Tự phục hồi khi mất điện (3 tiếng hoặc nhiều ngày)

1. Đọc `last_bar_ts` từ bảng `ingestion_watermark` cho từng `(symbol, dataset)`.
2. Tính mốc bắt đầu kéo:
   - Với `ohlcv_1h`: `start_ts = last_bar_ts - timedelta(hours=3)` (lookback 3 giờ chống sửa nến muộn).
   - Với `ohlcv_1d`: `start_ts = last_bar_ts - timedelta(days=5)` (lookback 5 ngày).
   - Nếu lần đầu chạy (`last_bar_ts IS NULL`): kéo backfill mặc định (`168h` cho `1h` và `365d` cho `1d`).
3. **Kịch bản mất điện 3 tiếng (hoặc tắt laptop 3 ngày):**
   - Vì 1 request Binance trả tối đa `1.000` nến `1h` (~41 ngày), chỉ **1 lần gọi duy nhất** cho mỗi mã đã kéo trọn bộ các giờ bị thiếu + 3 giờ lookback.
   - Nếu mất điện > 41 ngày, vòng lặp tự phân trang (`while cursor < end_ts`) đến khi chạm nến đóng mới nhất.
4. **Cập nhật Watermark an toàn:** Chỉ sau khi ghi Bronze Parquet thành công (atomic rename / S3 PUT), chạy:
   ```sql
   INSERT INTO ingestion_watermark (symbol, dataset, last_bar_ts, last_success_at, status)
   VALUES (%s, %s, %s, now(), 'active')
   ON CONFLICT (symbol, dataset) DO UPDATE
   SET last_bar_ts     = GREATEST(ingestion_watermark.last_bar_ts, EXCLUDED.last_bar_ts),
       last_success_at = now(),
       status          = 'active';
   ```

### 5.2 Ghi nguyên tử (Atomic Write) & Replay từ Raw

- **Raw:** Envelope JSONL.gz chứa metadata và `body_b64`. SHA-256 trên HTTP-decoded bytes trước parse; replay giải base64 và kiểm đúng bytes đó.
- **Local (`file://`):** Merge mọi mã theo partition rồi ghi temp cùng directory → fsync → replace `part-0.parquet`; fsync directory trên Linux. Atomic từng file, không phải toàn lake. Task/watermark commit transaction sau file liên quan; prefix gắn UUID `.lake-id`.
- **Cloud:** Chưa có writer. Atomic object PUT chưa đủ cho publication nhiều partition; cần thiết kế manifest/publish riêng.
- **Replay:** `python -m src.ingestion.cli replay-from-raw --replay-run <archive> --source-lake <lake>`. Giữ context/receipt gốc, xác minh manifest, không tạo HTTP client; receipt cũ không ghi đè mới. Business hash bỏ metadata `_...`.

---

## 6. Kiểm thử Ingestion (CI Offline — Chống Geo-block IP Mỹ)

CI chạy offline, không phụ thuộc API live hay vị trí runner. Test thật nằm trong `tests/unit/test_ingestion_{common,validator,state}.py`, `tests/unit/test_api_probe.py` và `tests/integration/test_phase1a_pipeline.py`; fixture HTTPX hữu hạn dựng trong test. Các tên JSON dưới đây minh họa tình huống thiết kế, không phải danh sách file đã tạo:
- `binance_klines_normal.json`: 24 nến bình thường + 1 nến cuối chưa đóng (`close_time > now`) → assert chỉ ghi 24 dòng, watermark dừng ở nến thứ 24.
- `binance_klines_stale_matic.json`: HTTP 200 nhưng nến cuối từ năm 2024 → assert trạng thái `stale`, không vào Bronze hợp lệ.
- `binance_klines_bad_decimal.json`: giá `0.00000357` và 1 dòng `high < low` → assert giữ nguyên `Decimal("0.00000357")` và dòng lỗi đi vào `_quarantine`.
- `defillama_parent_protocol.json`: `aave-v2` + `aave-v3` → assert tổng TVL/Fees gộp đúng về `AAVE`; `RENDER` không có slug → giữ `NULL`.
- `outage_cross_midnight.json`: nến kéo bù từ `22:00` hôm qua đến `03:00` hôm nay → assert ghi tách đúng 2 thư mục `dt=hôm_qua` và `dt=hôm_nay`.
