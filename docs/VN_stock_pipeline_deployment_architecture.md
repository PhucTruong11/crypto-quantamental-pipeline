# Crypto & DeFi Quantamental Pipeline: Kiến trúc triển khai từ Local đến Cloud (Chi tiết)

> Phiên bản: 2.0 (chốt Phương án 1 + áp dụng toàn bộ bản vá từ Stress-Test 50 mã) | Ngày: 2026-11-27 | Trạng thái: sẵn sàng dựng code Phase 1
> File này đi sâu vào **cách dựng, cấu hình, vận hành bền 4–6 tháng và chuyển lên cloud**.
> Xem thêm: [VN_stock_pipeline_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_architecture.md) và [VN_stock_pipeline_requirements.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_requirements.md).

---

## 1. Nguyên tắc thiết kế & Bảng chốt các bản vá kỹ thuật

Trên máy có `airflow-platform`, dùng [runbook Docker local](docker-local.md) để khởi động. Compose mẫu bên dưới mô tả phương án standalone. Bản local đã tích hợp dùng control plane và warehouse chung, với database, login, DAG và runtime riêng của Crypto.

| # | Nguyên tắc | Áp dụng cụ thể (đã cập nhật theo kết quả Stress-Test) |
|---|---|---|
| 1 | Raw bất biến, replay được | Lưu nguyên JSONL.gz + SHA-256 ở `raw/`; Bronze/Silver/Gold dựng lại hoàn toàn từ Raw |
| 2 | Cấu hình tách khỏi code | `LAKE_URI`, target dbt, lịch cron (`1h` hoặc `6h`), danh sách 50 mã nằm trong YAML/CSV/env |
| 3 | Chống chết ngầm & nến chưa đóng | Check `exchangeInfo` (`TRADING`), lọc `close_time < ingest_ts`, bắt `STALE_SYMBOL` (`MATIC/MKR/TON`) |
| 4 | Chính xác thập phân | Pydantic dùng `Decimal`, Silver/Gold dùng `NUMERIC(28, 10)` — không dùng `FLOAT` |
| 5 | Hiệu năng điều phối | Fetch 50 mã trong **1 task Python đa luồng** (~7s) thay vì 50 task Airflow; `batch_hourly` chạy **1 task `dbt build`** |
| 6 | Partition Pruning bắt buộc | Mọi model dbt incremental phải lọc `dt >= current_date - 2` trước khi lọc `_ingested_at` |
| 7 | Triệt tiêu khóa file DuckDB | Serving xuất ra `gold_export/*.parquet` (atomic) + Postgres upsert; **Dashboard tuyệt đối không mở `.duckdb`** |
| 8 | Bulk-first cho DefiLlama | Hằng ngày chỉ gọi 3 bulk API (~3s); backfill `/protocol/{slug}` chạy 1 lần (`concurrency=1`, `timeout=60s`, bỏ `tokens`) |
| 9 | Tránh Geo-block | Compute kéo Binance đặt tại **Singapore / EU / VN**, không chạy trên GitHub Actions runner Mỹ |
| 10 | An toàn chi phí 4–6 tháng | R2/GCS + BigQuery (`maximum_bytes_billed`) + Budget Alert; dữ liệu 6 tháng < 150 MB |

---

## 2. Các môi trường và luồng promote

| Môi trường | Mục đích | Lake | Engine | Compute / Điều phối | Serving | Chi phí |
|---|---|---|---|---|---|---|
| `dev` (local) | Phát triển, chạy thử | `./data/lake` (hoặc SeaweedFS) | DuckDB | Docker Compose (Airflow LocalExecutor) | `gold_export` + Postgres local + Streamlit | \$0 |
| `ci` (GitHub Actions) | Kiểm thử tự động mỗi PR | Fixtures offline (không gọi Binance) | DuckDB `:memory:` | Kiểm tra `DagBag` + `dbt build` + idempotency | Không | \$0 |
| `prod` (4–6 tháng) | Chạy thật 24/7 không bật laptop | **Cloudflare R2** (10 GB free) hoặc **GCS** (`asia-southeast1`) | **BigQuery** (Always Free) hoặc DuckDB trên VPS | **VPS Singapore/EU/VN** (Oracle Always Free hoặc VPS 4 GB) | BigQuery + Postgres (Neon/VPS) → Looker Studio & Streamlit Cloud | \$0 – ~120k/tháng |

---

## 3. Topology Local & VPS (Docker Compose)

```mermaid
flowchart LR
    subgraph HOST["Máy Local hoặc VPS Singapore/EU/VN (4 GB RAM)"]
        subgraph NET["Docker network: quant-net"]
            PG["postgres:16 :5432 (db airflow + db state + db serving)"]
            AFA["airflow-api-server :8080"]
            AFS["airflow-scheduler (LocalExecutor)"]
            RP["redpanda :9092 (profile streaming, ~300MB RAM)"]
            WSP["ws-producer (profile streaming, :443 -> raw.kline_5m)"]
            DET["anomaly-detector (profile streaming)"]
            ST["streamlit :8501 (profile ui, READ-ONLY)"]
        end
        V1[("data/lake (raw, bronze, gold_export)")]
        V2[("data/duckdb (CHỈ Airflow/dbt chạm vào!)")]
        V3[("volume pgdata")]
    end
    BN["Binance Vision + OKX + DefiLlama"]
    WEB["Telegram / Discord Webhook"]

    AFS --> PG
    AFA --> PG
    AFS -->|"1 task fetch đa luồng + 1 task dbt"| V1
    AFS -->|"pool dbt_duckdb = 1"| V2
    AFS -->|"upsert Gold"| PG
    AFS --> BN
    WSP -->|"WS :443"| BN
    WSP --> RP --> DET --> PG
    DET -.-> WEB
    AFS -.-> WEB
    ST -->|"CHỈ ĐỌC gold_export"| V1
    ST -->|"role readonly"| PG
    PG --- V3
```

### 3.1 Ước tính RAM trên VPS 4 GB

| Dịch vụ | Profile | RAM ước tính | Ghi chú |
|---|---|---|---|
| `postgres:16` | `core` | 256 MB | 3 database/schema: `airflow`, `state`, `serving` |
| `airflow` (`scheduler` + `api-server`) | `core` | 1,5–2,0 GB | Bỏ Celery/Redis, dùng `LocalExecutor` |
| `redpanda` (thay Kafka JVM) | `streaming` (P2) | ~300 MB | Nhẹ hơn Apache Kafka 3 lần, tương thích 100% API |
| `ws-producer` + `anomaly-detector` | `streaming` (P2) | ~200 MB | 2 container Python nhẹ |
| `streamlit` | `ui` | ~256 MB | Prod có thể host trên Streamlit Community Cloud (\$0) |
| **Tổng `core + streaming`** | | **~2,5–2,8 GB** | Chạy dư dả trên VPS 4 GB RAM |

---

## 4. Docker Compose (Bản mẫu tinh gọn)

```yaml
name: crypto-quant-pipeline

x-airflow-common: &airflow-common
  image: ${AIRFLOW_IMAGE:-crypto-quant/airflow:local}
  env_file: .env
  environment:
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:${AIRFLOW_DB_PASSWORD}@postgres:5432/airflow
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__CORE__DEFAULT_TIMEZONE: UTC
    STATE_DB_DSN: postgresql://state:${STATE_DB_PASSWORD}@postgres:5432/state
    SERVING_DB_DSN: postgresql://serving_rw:${SERVING_RW_PASSWORD}@postgres:5432/serving
    LAKE_URI: ${LAKE_URI:-file:///data/lake}
  volumes:
    - ./orchestration/dags:/opt/airflow/dags
    - ./src:/opt/airflow/src
    - ./dbt:/opt/dbt
    - ./config:/opt/airflow/config:ro
    - ./data/lake:/data/lake
    - ./data/duckdb:/data/duckdb
  depends_on:
    postgres:
      condition: service_healthy
  networks: [quant-net]

services:
  postgres:
    image: postgres:16
    profiles: ["core"]
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_ADMIN_PASSWORD}
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./docker/postgres/init.sh:/docker-entrypoint-initdb.d/init.sh:ro
      - ./sql/state:/sql/state:ro
    ports: ["127.0.0.1:5432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 10s
      retries: 5
    networks: [quant-net]

  airflow-init:
    <<: *airflow-common
    profiles: ["core"]
    command: ["bash", "-c", "airflow db migrate && airflow pools set dbt_duckdb 1 'DuckDB single writer'"]

  airflow-scheduler:
    <<: *airflow-common
    profiles: ["core"]
    command: scheduler
    restart: unless-stopped

  airflow-api-server:
    <<: *airflow-common
    profiles: ["core"]
    command: api-server
    ports: ["127.0.0.1:8080:8080"]
    restart: unless-stopped

  # --- Phase 2: 1 Insight Realtime (WebSocket -> Redpanda -> Anomaly Detector) ---
  redpanda:
    image: redpandadata/redpanda:v24.3.1
    profiles: ["streaming"]
    command:
      - redpanda start --smp 1 --memory 512M --overprovisioned
      - --kafka-addr internal://0.0.0.0:9092 --advertise-kafka-addr internal://redpanda:9092
    volumes: [rpdata:/var/lib/redpanda/data]
    networks: [quant-net]

  ws-producer:
    build: {context: ., dockerfile: docker/streaming/Dockerfile}
    profiles: ["streaming"]
    command: ["python", "-m", "src.streaming.ws_producer"]
    env_file: .env
    environment:
      KAFKA_BOOTSTRAP: redpanda:9092
      BINANCE_WS_URL: "wss://data-stream.binance.vision:443/stream"
    depends_on: [redpanda]
    restart: unless-stopped
    networks: [quant-net]

  anomaly-detector:
    build: {context: ., dockerfile: docker/streaming/Dockerfile}
    profiles: ["streaming"]
    command: ["python", "-m", "src.streaming.anomaly_consumer"]
    env_file: .env
    environment:
      KAFKA_BOOTSTRAP: redpanda:9092
      SERVING_DB_DSN: postgresql://serving_rw:${SERVING_RW_PASSWORD}@postgres:5432/serving
    depends_on: [redpanda, postgres]
    restart: unless-stopped
    networks: [quant-net]

  # --- Dashboard (READ-ONLY: tuyệt đối KHÔNG mount ./data/duckdb) ---
  streamlit:
    build: {context: ., dockerfile: docker/streamlit/Dockerfile}
    profiles: ["ui"]
    environment:
      LAKE_URI: ${LAKE_URI:-file:///data/lake}
      SERVING_DB_DSN: postgresql://serving_ro:${SERVING_RO_PASSWORD}@postgres:5432/serving
    volumes:
      - ./data/lake/gold_export:/data/lake/gold_export:ro
    ports: ["127.0.0.1:8501:8501"]
    networks: [quant-net]

volumes:
  pgdata:
  rpdata:

networks:
  quant-net:
```

> [!IMPORTANT]
> Chú ý container `streamlit` **không mount thư mục `./data/duckdb`**, chỉ mount `./data/lake/gold_export:ro` và dùng role Postgres `serving_ro` (chỉ có quyền `SELECT`). Thiết kế này ngăn chặn 100% lỗi `Database locked` của DuckDB ngay ở tầng hạ tầng.

---

## 5. Airflow và Cosmos (Tối ưu hiệu năng)

### 5.1 Cấu hình cốt lõi

| Hạng mục | Giá trị | Lý do |
|---|---|---|
| Executor | `LocalExecutor` | Đủ cho 1 máy/VPS; nhẹ RAM |
| Timezone | `UTC` | Khớp chuẩn nến Binance & DefiLlama (24/7) |
| Pool `dbt_duckdb` | **1 slot** | DuckDB single-writer cho dev/local; bỏ giới hạn khi chuyển target `bigquery` |
| `max_active_runs` | `1` cho mọi DAG | Tránh chạy chồng |
| `catchup` | `True` cho `batch_daily`; `False` cho `batch_hourly` | `batch_hourly` tự bù qua `watermark` (1 request lấy tối đa 1.000 nến `1h`) |
| `execution_timeout` | `batch_hourly`: 5 phút; `batch_daily`: 20 phút | Tránh task treo vô hạn |

### 5.2 DAG `batch_hourly` (Chạy < 20 giây)

```mermaid
flowchart LR
    T1["check_exchange_info"] --> T2["fetch_ohlcv_1h_batch (1 task ThreadPool=6)"]
    T2 --> T3["gate_ingest (>=90% OK)"]
    T3 --> T4["dbt_build_hourly (1 task Bash/DbtRunner: -s tag:hourly, pool dbt_duckdb)"]
    T4 --> T5["publish_hourly_serving (atomic gold_export + upsert asset_baseline_7d)"]
    T5 --> T6["write_run_log"]
```

- **Vì sao gộp `fetch_ohlcv_1h_batch` thành 1 task (không dùng Dynamic Task Mapping 50 task)?** Kiểm chứng cho thấy 1 task Python đa luồng gọi 50 mã mất **6,7 giây**, còn map thành 50 task Airflow tốn 2–4 phút overhead khởi tạo tiến trình và ghi DB metadata. Cô lập lỗi theo mã vẫn đảm bảo 100% bằng `try/except` từng mã + ghi `ingestion_task_state`.
- **Vì sao `dbt_build_hourly` là 1 task?** Tránh Cosmos mở 10–15 subprocess nối đuôi mỗi giờ.
- **Tự bù khi tắt Docker / mất điện (3 tiếng hoặc > 2 ngày):** Trước khi gọi `dbt build`, DAG tính `lookback_days = max(2, days_since_min_watermark + 1)` rồi truyền `--vars '{"lookback_days": <N>}'` vào `dbt build --select tag:hourly`. Nhờ đó cả nến kéo bù trong ngày lẫn nhiều ngày đều được quét partition đầy đủ chỉ trong 1 lần chạy.

### 5.3 DAG `batch_daily` (Cosmos tách từng model)

```mermaid
flowchart TB
    A["fetch_daily_ohlcv (Binance 1d + OKX cross-check)"] --> B["fetch_defillama_bulk (3 bulk calls ~3s)"]
    B --> C["gate_ingest"]
    C --> D["compact_bronze_prev_day"]
    D --> E["dbt_daily (Cosmos DbtTaskGroup, LoadMode.DBT_MANIFEST, pool dbt_duckdb)"]
    E --> F["publish_daily_serving (chỉ chạy khi mọi task dbt/test pass)"]
    F --> G["write_run_log"]
```

---

## 6. Dịch vụ Ingestion: Chi tiết chống lỗi thực tế

### 6.1 Pydantic Schema với `Decimal` & Kiểm tra nến đóng

```python
from datetime import datetime, timezone
from decimal import Decimal
from pydantic import BaseModel, Field, model_validator

class CandleBar(BaseModel):
    symbol: str = Field(min_length=2, max_length=15)
    interval: str                       # "1h" | "1d" | "5m"
    bar_ts: datetime                    # open_time UTC
    close_time: datetime                # close_time UTC
    open: Decimal = Field(gt=0)
    high: Decimal = Field(gt=0)
    low: Decimal = Field(gt=0)
    close: Decimal = Field(gt=0)
    volume: Decimal = Field(ge=0)
    quote_asset_volume: Decimal = Field(ge=0)
    number_of_trades: int = Field(ge=0)
    taker_buy_quote_vol: Decimal = Field(ge=0)
    source: str

    @model_validator(mode="after")
    def check_rules(self):
        if self.high < max(self.open, self.close):
            raise ValueError("high < max(open, close)")
        if self.low > min(self.open, self.close):
            raise ValueError("low > min(open, close)")
        if self.taker_buy_quote_vol > self.quote_asset_volume + Decimal("0.01"):
            raise ValueError("taker_buy_quote_vol > quote_asset_volume")
        if self.close_time >= datetime.now(timezone.utc):
            raise ValueError("unclosed_candle")
        return self
```

### 6.2 Xử lý 4 bẫy dữ liệu đã phát hiện khi Stress-Test

1. **Bắt `STALE_SYMBOL` (Delist / Rebrand ngầm như `MATIC`, `MKR`, `TON`):**
   - Trước khi fetch: tải `GET /api/v3/exchangeInfo`, kiểm tra `status == "TRADING"`. Nếu không còn `TRADING` → ghi `ingestion_task_state.status = 'stale'`, cập nhật `ingestion_watermark.status = 'delisted'`, bắn cảnh báo P2.
   - Sau khi fetch: nếu `max(close_time) < expected_closed_bar_ts - timedelta(hours=3)` → gắn `stale` (không cho đi qua im lặng).
2. **DefiLlama Bulk Daily & Gộp `parentProtocol`:**
   - Hằng ngày chỉ gọi 3 URL (bật `Accept-Encoding: gzip`):
     - `https://api.llama.fi/protocols`
     - `https://api.llama.fi/v2/chains`
     - `https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true` (và `dataType=dailyRevenue`).
   - Adapter cộng dồn TVL/Fees theo `parentProtocol` (loại bỏ tiền tố `parent#`) để không bị sót `aave-v2/v3`, `uniswap-v2/v3/v4`.
   - Backfill lịch sử TVL (chạy 1 lần duy nhất): `concurrency=1`, `timeout=60s`, chỉ giữ trường `tvl: [{date, totalLiquidityUSD}]`, bỏ toàn bộ `tokens` và `tokensInUsd` (giảm `curve-dex` từ 80,75 MB xuống `<100 KB`).
3. **Seed mapping (`seeds/dim_asset_universe.csv`):**
   ```csv
   symbol,name,sector,chain_name,tvl_slug,fees_slug,fallback_exchange,is_active
   BTC,Bitcoin,Layer1,bitcoin,,bitcoin,okx,true
   AAVE,Aave,DeFi,,aave,aave,okx,true
   OP,OP Mainnet,Layer2,op mainnet,,op-mainnet,okx,true
   CAKE,PancakeSwap,DeFi,,pancakeswap,pancakeswap,bybit,true
   RUNE,THORChain,DeFi,,thorchain-dex,thorchain,bybit,true
   RENDER,Render,Infra,,,,okx,true
   ```
4. **Ghi nguyên tử, tách partition theo `date(bar_ts)` & Idempotent:**
   - Khi kéo bù nhiều giờ (đặc biệt vắt ngang qua `00:00 UTC`), writer **nhóm dữ liệu theo `dt = date(bar_ts)`** để ghi từng ngày vào đúng thư mục `dt=YYYY-MM-DD/` (không ghi tất cả vào ngày chạy máy).
   - Raw lưu `part-{tick_id}.jsonl.gz` kèm `body_sha256`; Bronze ghi vào file tạm `.tmp` rồi `os.replace` (local) hoặc PUT nguyên khối (R2/GCS).
   - Chỉ cập nhật `watermark = GREATEST(old, max_closed_bar_ts)` sau khi ghi Bronze thành công.

---

## 7. Lake, Compaction và DuckDB/dbt

### 7.1 Compaction hằng đêm (`maintenance` / `batch_daily`)

```sql
COPY (
  SELECT * FROM read_parquet('lake/bronze/ohlcv_1h/dt=2026-11-26/part-*.parquet')
  ORDER BY symbol, bar_ts
) TO 'lake/bronze/ohlcv_1h/dt=2026-11-26/_tmp/part-compacted.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD);
```

Kiểm tra `count(*)` file gộp bằng tổng `count(*)` các file nguồn → atomic rename → mới xóa file nhỏ theo manifest.

### 7.2 `profiles.yml` (DuckDB dev/CI + BigQuery prod)

```yaml
crypto_quant:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: /data/duckdb/crypto_quant.duckdb
      threads: 1
      extensions: [httpfs, parquet, postgres]
    ci:
      type: duckdb
      path: ":memory:"
      threads: 1
      extensions: [parquet]
    prod:
      type: bigquery
      method: service-account
      project: "{{ env_var('GCP_PROJECT') }}"
      dataset: prod_silver
      location: asia-southeast1
      keyfile: "{{ env_var('GOOGLE_APPLICATION_CREDENTIALS') }}"
      threads: 4
      maximum_bytes_billed: 500000000    # chặn cứng 500 MB mỗi query
```

### 7.3 Export Gold an toàn (tránh lock DuckDB)

Sau khi `dbt build` pass 100% test `error`:
1. Ghi Parquet ra `gold_export/_tmp/screener.parquet` rồi `os.replace` thành `gold_export/screener.parquet` (atomic).
2. Upsert vào bảng Serving trên Postgres (`INSERT ... ON CONFLICT DO UPDATE` trong 1 transaction).
3. Nếu `dbt test` fail → dừng trước bước 1, Serving giữ nguyên bản sạch cũ.

---

## 8. Triển khai Cloud bền 4–6 tháng (Phase 3)

### 8.1 Chọn vị trí Compute & Storage

- **VPS (Airflow + Ingestion + Redpanda P2):**
  - *Miễn phí:* Oracle Cloud Always Free (region `ap-singapore-1`, ARM Ampere A1, Ubuntu 24.04).
  - *Trả phí nhẹ:* VPS Singapore/EU/VN 4 GB RAM (~100–150k VNĐ/tháng).
  - Bind cổng Airflow UI (`8080`) và Postgres (`5432`) chỉ trên `127.0.0.1` — truy cập quản trị qua SSH tunnel (`ssh -L 8080:127.0.0.1:8080 user@vps`), không mở công khai ra Internet.
- **Object Storage:**
  - Nếu dùng **BigQuery** làm Warehouse: dùng **GCS (`asia-southeast1`)** (~1 cent/tháng cho 500 MB) để nối Hive External Table trực tiếp, cùng region không tốn phí chuyển vùng.
  - Nếu giữ **DuckDB trên VPS** và chỉ cần Lake Cloud bền vững: dùng **Cloudflare R2** (10 GB free, 0 phí egress, S3 API).
- **Dashboard Public:**
  - **Looker Studio** đọc thẳng bảng `prod_gold.*` trên BigQuery (chia sẻ link public thoải mái vì dữ liệu Binance/DefiLlama public).
  - **Streamlit Community Cloud** (miễn phí, deploy từ GitHub) đọc `prod_gold` trên BigQuery hoặc Postgres (Neon/Supabase) bằng tài khoản `readonly`.

---

## 9. CI/CD (GitHub Actions — Không bị Binance Geo-Block)

> [!NOTE]
> Vì runner GitHub Actions nằm ở Mỹ (dễ bị Binance chặn IP), CI **tuyệt đối không gọi API Binance thật**. Toàn bộ unit test, `dbt build` và kiểm thử idempotency chạy 100% trên **fixtures offline** (có sẵn mẫu nến bình thường, nến chưa đóng, mã `MATIC` stale, payload `parentProtocol` DefiLlama và mã `RENDER` `NULL`).

Các bước bắt buộc trong `.github/workflows/ci.yml`:
1. `ruff check .` & `ruff format --check .`
2. `pytest tests/unit` (test validator `Decimal`, lọc nến chưa đóng, bắt `STALE_SYMBOL`, gộp `parentProtocol`, `TokenBucket`)
3. `pytest tests/test_dagbag.py` (không lỗi import DAG)
4. `dbt deps && dbt parse --target ci && dbt build --target ci` (trên DuckDB `:memory:` + fixtures)
5. `python scripts/check_idempotency.py` (chạy ingest + dbt 2 lần liên tiếp, so sánh số dòng & checksum)
6. `gitleaks` quét secret

---

## 10. Runbook vận hành & xử lý sự cố

| Sự cố | Dấu hiệu phát hiện | Cách xử lý |
|---|---|---|
| Mã bị delist / đổi tên (`MATIC`, `MKR`, `TON`) | `exchangeInfo` báo không `TRADING` hoặc `task_state = 'stale'` + cảnh báo P2 | Cập nhật `dim_asset_universe.csv` (`is_active=false`, thêm mã mới như `POL`/`SKY`), chạy `dbt snapshot` để ghi nhận SCD2 |
| DefiLlama chậm hoặc lỗi tạm thời | Bulk call timeout / 5xx | Retry exponential backoff; nếu quá ngưỡng, `screener_score` vẫn chạy với giá mới + BCTC on-chain ngày hôm trước kèm cờ `fundamental_stale = true` |
| Binance trả HTTP 429 hoặc 451 | Log rate limit / geo-block | Nếu 429: tôn trọng `Retry-After`, hạ `max_workers` từ 6 xuống 3. Nếu 451: kiểm tra IP VPS có ở vùng bị chặn không; chuyển tạm sang nguồn `okx` cho các mã được hỗ trợ |
| Sai lệch giá Binance vs OKX > 1% | Singular test `assert_binance_okx_close_diff` báo warn/error | Xem `store_failures`, kiểm tra sàn nào có wick bất thường hoặc ngừng giao dịch tạm thời |
| WebSocket ngắt kết nối (P2) | Container log `ConnectionClosed` (bình thường mỗi 24h) | Worker tự reconnect cổng `443`; nếu mất dữ liệu > 10 phút thì Batch `1h` tự bù vào Gold |
| `dbt test` fail | Cổng WAP chặn bước `publish_serving` | Kiểm tra bảng `store_failures`, sửa dữ liệu hoặc mapping seed, chạy lại DAG (idempotent) |
| Đĩa VPS tăng dần theo thời gian | Cảnh báo dung lượng từ DAG `maintenance` | Kiểm tra `airflow db clean`, retention `_quarantine` (90 ngày), xác nhận compaction `ohlcv_1h` đang chạy |

---

## Phụ lục: `.env.example`

```bash
# --- Postgres (Airflow, State, Serving) ---
POSTGRES_ADMIN_PASSWORD=change_me
AIRFLOW_DB_PASSWORD=change_me
STATE_DB_PASSWORD=change_me
SERVING_RW_PASSWORD=change_me
SERVING_RO_PASSWORD=change_me
AIRFLOW__CORE__FERNET_KEY=generate_a_new_key

# --- Lake ---
LAKE_URI=file:///data/lake
# Phase 3 (Cloudflare R2): s3://crypto-quant-lake
# Phase 3 (GCS):           gs://crypto-quant-prod

# --- Cloudflare R2 / S3 (nếu dùng R2 ở P3) ---
S3_ENDPOINT_URL=
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=

# --- GCP / BigQuery (nếu dùng BigQuery ở P3) ---
GCP_PROJECT=
BQ_LOCATION=asia-southeast1
GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/gcp_sa.json

# --- Providers (0 API key bắt buộc) ---
BINANCE_BASE_URL=https://data-api.binance.vision
BINANCE_WS_URL=wss://data-stream.binance.vision:443/stream
OKX_BASE_URL=https://www.okx.com
DEFILLAMA_BASE_URL=https://api.llama.fi

# --- Streaming (Phase 2) ---
KAFKA_BOOTSTRAP=redpanda:9092

# --- Alerts ---
ALERT_WEBHOOK_URL=
```
