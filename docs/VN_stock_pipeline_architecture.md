# Crypto & DeFi Quantamental Pipeline: System Architecture và Data Flow

> Phiên bản: 2.0 (đã chốt Phương án 1 sau kiểm chứng nguồn dữ liệu thực tế) | Ngày: 2026-11-27 | Trạng thái: sẵn sàng triển khai Phase 1
> Các sơ đồ dùng Mermaid, xem được trên GitHub hoặc VS Code (extension Markdown Preview Mermaid Support).
>
> **Bộ tài liệu chi tiết theo từng thành phần:** [Tổng mục lục (README)](file:///d:/Dev/Project/Stock_Prediction/docs/README.md) · [Ingestion Layer](file:///d:/Dev/Project/Stock_Prediction/docs/ingestion_design.md) · [Airflow & Cosmos](file:///d:/Dev/Project/Stock_Prediction/docs/airflow_orchestration_design.md) · [dbt Medallion & DQ](file:///d:/Dev/Project/Stock_Prediction/docs/dbt_medallion_design.md) · [Kafka / Redpanda Streaming](file:///d:/Dev/Project/Stock_Prediction/docs/kafka_streaming_design.md) · [Triển khai Local → Cloud](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_deployment_architecture.md) · [Yêu cầu FR/NFR](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_requirements.md).
>
> **Ghi chú chuyển đổi từ v1.0 (Chứng khoán VN → Crypto + DeFi):** Trong kiểm chứng ngày 27/11/2026, thư viện `vnstock` đã gỡ khỏi PyPI (404), bản trước thế hệ 6 ngừng hoạt động từ 10/11/2026, bản thế hệ 6 yêu cầu BYOK tài khoản công ty chứng khoán, BCTC chỉ còn 1 nguồn (`fhsc`, key hết hạn sau 30 ngày) và điều khoản cả 4 nguồn (SSI, DNSE, TCBS, FHSC) đều cấm chia sẻ dữ liệu ra bên thứ ba (vướng public portfolio). Dự án giữ lại ~85% kiến trúc lakehouse gốc và chuyển sang **Phương án 1: Crypto + DeFi Quantamental** (`Binance` + `OKX` + `DefiLlama`) — miễn phí 100%, không cần API key, chạy 24/7 và hợp lệ public portfolio.

---

## 1. Tổng quan

### 1.1 Mục tiêu

- Xây pipeline dữ liệu **Crypto & DeFi Quantamental** end-to-end để học và làm portfolio (thực tập Data Engineering), chi phí gần 0, chạy bền 4–6 tháng trên cloud/VPS, thời gian triển khai 3–4 tháng.
- Đầu ra: **Insight theo ngành & dòng tiền on-chain** (Capital Efficiency `Fee/TVL`, Orderflow/Taker Buy, hiệu ứng phiên Á–Âu–Mỹ, tách Alpha khỏi Beta BTC, tương quan ngành) và **Screener Quantamental** (kết hợp dữ liệu thị trường với dòng tiền giao thức).
- Dùng stack đầy đủ có chủ đích (**Airflow, Cosmos, dbt, DuckDB/BigQuery, Object Storage S3/R2/GCS, Postgres**, và nhánh tùy chọn **WebSocket → Kafka/Redpanda** ở Phase 2 cho đúng 1 insight realtime); mọi thành phần đều có lý do kỹ thuật rõ ràng và đặt sau interface thay thế được.

### 1.2 Phạm vi dữ liệu

| Nhóm | Nội dung | Nguồn | Tần suất |
|---|---|---|---|
| Nến, Volume & Orderflow | OHLCV `1h` và `1d`, `quote_asset_volume`, `number_of_trades`, `taker_buy_quote_vol` | `Binance` (`data-api.binance.vision`, chính) + `OKX` (`okx.com`, fallback/đối soát chéo) | Batch **`1h`** (cấu hình linh hoạt 2–4 lần/ngày khi chạy laptop, vẫn kéo nến `interval=1h`) + chốt **`1d`** |
| On-chain Fundamentals | TVL theo protocol/chain, Fees 30d, Protocol Revenue 30d, Stablecoins, Yields | `DefiLlama` (3 bulk API: `/protocols`, `/v2/chains`, `/overview/fees`) | Batch **`1d`** (`00:15 UTC`) |
| Tương quan ngành & Beta | Rolling correlation 30d giữa 5 nhóm ngành, BTC-beta & Residual Return (Alpha riêng) | Tự tính trong dbt Gold | Theo batch `1d` |
| Danh mục tài sản | Trạng thái `TRADING`/delist, phân ngành, mapping `tvl_slug`/`fees_slug` | `Binance exchangeInfo` + seed `dim_asset_universe.csv` (SCD2) | Kiểm tra đầu mỗi DAG + cập nhật hằng tuần |
| Live Anomaly Radar *(Phase 2 tùy chọn)* | Nến `5m` đóng (`x=true`) so với `asset_baseline_7d` của tầng Batch | `Binance WebSocket` (cổng `443`, 1 kết nối, `0 weight`) → Kafka/Redpanda | Realtime (`5m` event-driven), **không chạy Airflow/dbt 5 phút** |

- Universe: **Curated 50 mã phân ngành rõ** (`~15 Layer1`, `~15 DeFi`, `~8 Layer2`, `~7 Infra/Oracle/AI`, `~5 Pay/Meme` đối chứng không có TVL/Fees). **Không** chọn mù "Top 50 volume 24h" vì kiểm chứng thực tế cho thấy bị lẫn stablecoin ẩn (`UUSDT`, `RWUSDUSDT`), wrapped token trùng (`WBTCUSDT`), cổ phiếu/vàng mã hóa (`SOXLBUSDT`, `PAXGUSDT`) và meme coin ký tự đặc biệt (`牛来USDT`).

### 1.3 Ràng buộc

- Chi phí gần 0; chạy bền 4–6 tháng không phụ thuộc bật máy cá nhân (dữ liệu nằm trên Cloud Managed: R2/GCS + BigQuery/Neon).
- Không cần API key; giới hạn rate: Binance `6.000 weight/phút/IP` (50 mã chỉ tốn ~`100–200 weight`, <4%); DefiLlama rate limit mềm nhưng endpoint chi tiết `/protocol/{slug}` rất nặng nên hằng ngày **chỉ dùng bulk API**.
- Thị trường giao dịch **24/7 theo UTC** (không có lịch nghỉ lễ hay giờ nghỉ trưa).
- **Ràng buộc địa lý (Geo-block):** Binance chặn một số dải IP Mỹ/Azure (bao gồm GitHub-hosted runner mặc định) bằng HTTP 451/403 → server kéo data **phải đặt tại Singapore (`asia-southeast1`), Châu Âu hoặc Việt Nam**.

---

## 2. Tóm tắt các quyết định kiến trúc

| # | Quyết định | Lý do ngắn | Ghi chú |
|---|---|---|---|
| D1 | Local phát triển, ổn định rồi đưa lên VPS Singapore/EU + Cloud Data | Chi phí gần 0, chạy bền 4–6 tháng, tránh IP Mỹ bị Binance chặn | Chuyển bằng cấu hình (`LAKE_URI`, target dbt) |
| D2 | **Phase 1: Batch `1h` (Giá/Orderflow) + `1d` (DefiLlama + Full Gold)**; bỏ Airflow/dbt 5 phút | `1h` đủ học incremental, watermark, lookback, compaction & insight phiên Á–Âu–Mỹ mà cực nhẹ (~30 MB/6 tháng) | Trên laptop có thể chạy cron 2 lần/ngày nhưng vẫn kéo `interval=1h` |
| D3 | **Raw bất biến lưu JSONL.gz (nguyên bản + SHA-256) và Bronze Parquet** trên Object Storage | Replay được khi đổi logic parse mà không gọi lại API | Local: thư mục hoặc SeaweedFS/Garage; Cloud: Cloudflare R2 hoặc GCS |
| D4 | Không dùng MinIO community | Bản community đã vào maintenance mode, không còn image chính thức | Dùng thư mục local, SeaweedFS (Apache 2.0) hoặc Garage nếu học S3 local |
| D5 | dbt + DuckDB cho dev/CI, BigQuery (hoặc MotherDuck) cho prod | DuckDB đọc Parquet/S3 trực tiếp; BigQuery Always Free 10 GB + 1 TB query/tháng | DuckDB 1 writer: **chốt cứng Dashboard KHÔNG đọc trực tiếp file `.duckdb`** |
| D6 | **Tối ưu Airflow & Cosmos (tránh overhead)** | Dynamic task mapping 50 task mất 2–4 phút overhead; 1 task batch đa luồng chỉ mất **6,7 giây** | Fetch gom 1 task (`ThreadPoolExecutor` + ghi `task_state` theo mã); DAG `1h` dùng 1 task `dbt build`, Cosmos tách model chỉ ở DAG `1d` |
| D7 | **Phase 2 (tùy chọn): WebSocket → Kafka/Redpanda cho đúng 1 Insight Realtime** | Dùng Kafka đúng chất streaming (Live Anomaly Radar), không gượng ép làm claim-check cho batch 50 mã | Đặt sau interface, tắt/bật bằng Docker Compose profile `streaming` |
| D8 | Postgres giữ state (`watermark`, `task_state`, `run_log`), metadata Airflow và Serving Gold | Nguồn sự thật duy nhất cho trạng thái ingestion; Serving tách biệt khỏi file `.duckdb` | Local/VPS Postgres hoặc Neon Free (đủ cho batch `1h`/`1d`) |
| D9 | Tách `ingestion-service` thành module/container độc lập | Tập trung rate limiter, retry, kiểm tra `exchangeInfo`, dễ bảo trì & nâng cấp | Phase 1 chạy qua CLI/DockerOperator; Phase 2 thêm WS producer |
| D10 | Dữ liệu on-chain lưu chuẩn hóa theo `parentProtocol`, giữ `NULL` có kiểm soát | Giao thức DeFi tách nhiều bản (`aave-v2/v3`, `uniswap-v2/v3/v4`); nhóm Infra/Meme không có TVL | Xếp hạng trong cùng ngành; gắn cờ `RANKED` / `PARTIAL` / `NOT_RANKABLE` |

---

## 3. Kiến trúc tổng thể (Phase 1 Batch Core + Phase 2 Live Radar)

```mermaid
flowchart TB
    subgraph SRC["1. Nguồn dữ liệu (Public, 0 API key)"]
        BN["Binance REST (1h, 1d, exchangeInfo)"]
        OKX["OKX REST (fallback & đối soát chéo)"]
        DL["DefiLlama Bulk API (protocols, chains, fees)"]
        WS["Binance WebSocket :443 (50x kline_5m, Phase 2)"]
    end

    subgraph ORCH["2. Điều phối: Airflow (+ Cosmos cho batch_daily)"]
        D1["batch_hourly (1h: fetch_batch + dbt tag:hourly)"]
        D2["batch_daily (1d: EOD + DefiLlama + full dbt)"]
        D3["watchdog (1h: lag, stale symbol, alert)"]
        D4["maintenance (đêm: compaction, db clean, dump)"]
    end

    subgraph ING["3. Ingestion Service (Python, ThreadPool + TokenBucket)"]
        FB["Batch Fetcher + Validator (Decimal, close_time, stale check)"]
        WSP["WS Producer (Phase 2, x=true)"]
    end

    subgraph LAKE["4. Object Storage Lake (Local / SeaweedFS / R2 / GCS)"]
        RAW[("raw/*.jsonl.gz (nguyên bản + SHA-256)")]
        BRZ[("bronze/*.parquet (partition dt)")]
        QRT[("_quarantine (bản ghi sai schema)")]
        GEXP[("gold_export/*.parquet (cho Dashboard)")]
    end

    subgraph TRF["5. Transform: dbt 3 lớp (DuckDB dev / BigQuery prod)"]
        SLV["silver (incremental + partition pruning dt)"]
        GLD["gold (screener, sector insight, corr, baseline_7d)"]
        TST["dbt tests + contracts + cross-check"]
    end

    subgraph RT["6. Nhánh Realtime gọn (Phase 2 tùy chọn)"]
        KF[("Kafka / Redpanda: raw.kline_5m, dlq")]
        DET["Consumer: Anomaly Detector"]
    end

    subgraph STATE["7. State & Serving"]
        PG[("Postgres: watermark, task_state, run_log + Serving Gold & realtime_alerts")]
        UI["Streamlit / Looker Studio (CHỈ ĐỌC gold_export hoặc Postgres/BQ)"]
    end

    ORCH --> FB
    BN --> FB
    OKX --> FB
    DL --> FB
    FB -->|"nguyên bản"| RAW
    FB -->|"hợp lệ"| BRZ
    FB -->|"sai schema"| QRT
    FB <-->|"watermark, task_state"| PG
    BRZ --> SLV --> GLD
    TST -.->|"error chặn publish"| GLD
    GLD --> GEXP
    GLD -->|"upsert gold"| PG
    GEXP --> UI
    PG --> UI

    WS --> WSP --> KF --> DET
    GLD -.->|"đọc asset_baseline_7d"| DET
    DET --> PG
    DET -.->|"Telegram/Discord"| ALERT["Webhook Alert"]
    ORCH -.->|"run_log, alert"| PG
```

### 3.1 Vai trò từng tầng

| Tầng | Thành phần | Trách nhiệm |
|---|---|---|
| Nguồn | `Binance` (chính), `OKX` (fallback/đối soát), `DefiLlama` (on-chain) | Cung cấp OHLCV + Orderflow (`1h`/`1d`), TVL, Fees, Revenue, Stablecoins |
| Điều phối | Airflow (+ Cosmos chỉ cho `batch_daily`) | Lập lịch `1h`/`1d`, retry, cổng chất lượng, giám sát, bảo trì |
| Ingestion | `fetch_ohlcv_batch`, `fetch_defillama_bulk`, Validator Pydantic (`Decimal`) | Check `exchangeInfo`, fetch song song có throttle, lọc nến chưa đóng & mã chết ngầm, ghi Raw + Bronze |
| Lake | `raw` (JSONL.gz), `bronze` (Parquet), `_quarantine`, `gold_export` | Lưu raw bất biến để replay, tách storage khỏi compute |
| Transform | `dbt-duckdb` (dev/CI) / `dbt-bigquery` (prod) | `bronze → silver → gold`, partition pruning, tests, contracts, SCD2 |
| Realtime *(P2)* | `Binance WS :443` → `Kafka/Redpanda` → `Anomaly Detector` | Đúng 1 insight realtime: phát hiện nổ vol / gom ngầm `5m` so với `asset_baseline_7d` |
| State & Serving | Postgres (`state` + `serving`) / BigQuery + Streamlit / Looker Studio | Giữ watermark/run_log; phục vụ dashboard hoàn toàn tách khỏi file `.duckdb` |

---

## 4. Kiến trúc Cloud cho vận hành bền 4–6 tháng (Phase 3)

Toàn bộ dữ liệu (Raw + Warehouse + State) được lưu trên **Cloud Managed** để máy chạy pipeline hỏng/xóa tạo lại cũng không mất dữ liệu. Compute đặt tại **Singapore / EU / VN** (tránh IP Mỹ bị Binance chặn).

```mermaid
flowchart LR
    subgraph VPS["VPS Singapore / EU / VN (Oracle Always Free hoặc VPS 4GB)"]
        AF["Airflow (LocalExecutor)"]
        ING["Ingestion Service (Batch 1h/1d)"]
        RT["WS Producer + Redpanda + Detector (P2)"]
        PGL[("Postgres: Airflow metadata & local cache")]
    end

    subgraph CLOUD["Cloud Data (Always Free / Gần $0)"]
        R2[("Cloudflare R2 hoặc GCS (asia-southeast1): Raw & Bronze")]
        BQ["BigQuery: bronze / silver / gold (Always Free 10GB + 1TB/mo)"]
        PGC[("Neon / Supabase Postgres: state & realtime_alerts")]
        BUD["Budget Alert + maximum_bytes_billed"]
    end

    subgraph USERS["Public Portfolio Users"]
        LK["Looker Studio (đọc BigQuery Gold)"]
        ST["Streamlit Community Cloud (đọc BigQuery / R2 / Postgres)"]
    end

    AF --> ING --> R2
    R2 --> BQ
    AF -->|"dbt-bigquery prod"| BQ
    ING <--> PGC
    RT --> PGC
    BQ --> LK
    BQ --> ST
    PGC --> ST
    BUD -.-> BQ
```

### 4.1 Cái gì đổi, cái gì giữ

| Thành phần | Local (Dev/CI) | Cloud (Prod 4–6 tháng) | Cách đổi |
|---|---|---|---|
| Lake Raw/Bronze | Thư mục local (hoặc SeaweedFS) | **Cloudflare R2** (10 GB free, 0 egress) hoặc **GCS** (`asia-southeast1`) | Đổi biến `LAKE_URI` (`file://` → `s3://` hoặc `gs://`) |
| Engine Transform | `dbt-duckdb` | `dbt-bigquery` (hoặc `MotherDuck` free 10 GB) | Đổi target dbt `dev` → `prod` |
| Serving | `gold_export/*.parquet` + Postgres local | BigQuery Gold + Postgres (Neon/Supabase) | Đổi biến kết nối của Dashboard |
| Compute / Orchestration | Docker Compose trên laptop | VPS Singapore/EU/VN (Oracle Free / VPS 4 GB) | Giữ nguyên `docker-compose.yml` |
| Dashboard | Streamlit local | Looker Studio + Streamlit Community Cloud | Public link 24/7 hợp lệ ToS |

---

## 5. Data flow chi tiết

### 5.1 Batch hằng giờ (`batch_hourly`, Phase 1 — Xương sống)

```mermaid
flowchart LR
    A["check_exchange_info (phát hiện delist/đổi mã)"] --> B["fetch_ohlcv_batch (1 task Python, ThreadPool 6, lookback 3h)"]
    B --> C["validate_and_write (lọc close_time < now, check STALE_SYMBOL, Decimal)"]
    C --> D["gate_ingest (>= 90% mã OK/empty?)"]
    D -->|"đạt"| E["dbt_hourly (1 task: dbt build --select tag:hourly)"]
    D -->|"không đạt"| F["alert_and_stop"]
    E --> G{"dbt tests pass?"}
    G -->|"có"| H["export_gold_atomic (parquet + Postgres upsert, cập nhật asset_baseline_7d)"]
    G -->|"không"| I["hold_serving + alert"]
    H --> J["write_run_log"]
    I --> J
    F --> J
```

**Các điểm tối ưu cốt lõi đã sửa từ v1.0:**
- **Không dùng Dynamic Task Mapping 50 task Airflow:** Một task Python chạy `ThreadPoolExecutor(max_workers=6)` + `TokenBucket` chỉ mất **~6–7 giây** cho 50 mã (thay vì 2–4 phút overhead fork 50 process Airflow), trong khi vẫn ghi trạng thái từng mã vào `ingestion_task_state` để cô lập lỗi hoàn toàn.
- **Không dùng Cosmos tách từng model cho `batch_hourly`:** Chạy gọn trong 1 task `dbt build --select tag:hourly` (tổng thời gian 1 vòng `1h` dưới 20 giây).
- **Linh hoạt khi chạy trên laptop:** Có thể đặt cron 2–4 lần/ngày; mỗi lần kéo `interval=1h` từ `watermark - 3h` đến nến đóng gần nhất (Binance trả tối đa 1.000 nến/request = 41 ngày) nên không mất bất kỳ nến `1h` nào.

### 5.2 Batch cuối ngày (`batch_daily`, Phase 1)

```mermaid
flowchart LR
    A["fetch_daily_ohlcv (Binance 1d + OKX đối soát, lookback 5d)"] --> B["fetch_defillama_bulk (3 bulk calls: /protocols, /v2/chains, /overview/fees)"]
    B --> C["gate_ingest (>= 90% mã OK)"]
    C --> D["compact_bronze_prev_day (gộp 24 file 1h -> 1 file Parquet ZSTD)"]
    D --> E["dbt_daily (Cosmos DbtTaskGroup, pool dbt_duckdb=1)"]
    E --> F{"quality_gate (bao gồm đối soát 1h vs 1d & Binance vs OKX)?"}
    F -->|"pass"| G["publish_gold (gold_export + Postgres/BigQuery upsert)"]
    F -->|"fail"| H["chặn publish, giữ bản sạch cũ + alert P1"]
    G --> I["write_run_log"]
    H --> I
```

- **Chốt DefiLlama Bulk API:** Tuyệt đối **không** gọi `/protocol/{slug}` từng mã trong batch hằng ngày (vì kiểm chứng thực tế `/protocol/curve-dex` nặng **80,75 MB** và 5/20 mã timeout >25s). Chỉ gọi 3 bulk endpoint (~3 giây toàn thị trường). Backfill lịch sử TVL chỉ chạy 1 lần lúc khởi tạo với `concurrency=1`, `timeout=60s`, `gzip` và loại bỏ nhánh `tokens`/`tokensInUsd` (giảm từ 80 MB còn `<100 KB`).
- **Write–Audit–Publish:** Nếu bất kỳ dbt test mức `error` nào fail, bước `publish_gold` bị chặn; dashboard tiếp tục phục vụ snapshot sạch gần nhất.

### 5.3 Nhánh 1 Insight Realtime (`Live 5m Anomaly Radar`, Phase 2 tùy chọn)

```mermaid
sequenceDiagram
    autonumber
    participant WS as Binance WS (:443)
    participant P as WS Producer
    participant K as Kafka / Redpanda
    participant D as Anomaly Detector
    participant PG as Postgres (Gold Baseline & Alerts)
    participant TG as Telegram / Discord

    Note over WS,P: 1 kết nối gộp 50 stream @kline_5m (0 API weight)
    WS->>P: Event kline_5m (chỉ xử lý khi k.x == true: nến đã đóng)
    P->>K: Publish vào raw.kline_5m (key = symbol)
    K->>D: Consume batch nến 5m
    D->>PG: Đọc cache gold.asset_baseline_7d (avg/std vol_5m, taker_buy)
    alt vol_5m >= 3x baseline HOẶC |ret_5m| >= 2.5% HOẶC Stealth Accum
        D->>PG: Upsert realtime_alerts (giữ 7 ngày)
        D->>TG: Gửi cảnh báo tức thời
    else Message hỏng schema
        D->>K: Đẩy dlq.kline_5m
    end
    D->>K: Commit offset SAU khi xử lý xong
```

- **Bỏ hoàn toàn Airflow & dbt 5 phút:** Nhánh này chạy độc lập bằng 2 container Python nhẹ + Redpanda; Airflow chỉ lo Batch `1h`/`1d` và sinh bảng `asset_baseline_7d` định kỳ.

### 5.4 Vòng đời một mã trong task ingestion

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    running --> ok: có nến đã đóng hợp lệ
    running --> empty: nguồn trả rỗng (hợp lệ tạm thời)
    running --> stale: HTTP 200 nhưng nến cuối quá cũ (delist/đổi mã)
    running --> retrying: lỗi tạm thời (429, 5xx, timeout)
    retrying --> running: backoff + thử fallback OKX
    retrying --> error: hết retry
    ok --> [*]
    empty --> [*]
    stale --> [*]
    error --> [*]
```

---

## 6. Lịch chạy và các DAG

| DAG | Lịch (UTC) | Việc | Ghi chú tối ưu |
|---|---|---|---|
| `batch_hourly` | `5 * * * *` *(hoặc `5 */6 * * *` khi dev trên laptop)* | Check `exchangeInfo`, fetch `1h` (1 task đa luồng), `dbt build -s tag:hourly` (1 task), cập nhật `asset_baseline_7d` | Không dùng Dynamic Task Mapping 50 task; không tách Cosmos |
| `batch_daily` | `15 0 * * *` | Fetch `1d` (Binance + OKX), fetch 3 bulk DefiLlama, compaction ngày cũ, Cosmos full graph `dbt`, đối soát chéo, publish Gold | Cosmos `LoadMode.DBT_MANIFEST`, `pool=dbt_duckdb` (1 slot) |
| `watchdog` | `30 * * * *` | Kiểm tra lag `watermark`, phát hiện `STALE_SYMBOL`, lag Kafka (P2), cảnh báo webhook | Thay SLA cũ của Airflow |
| `maintenance` | `0 2 * * *` | Compaction bổ sung, `airflow db clean`, dọn log > 3 ngày, dọn `_quarantine` > 90 ngày, `pg_dump` state | Giữ VPS & DB gọn nhẹ suốt 4–6 tháng |

Thiết lập chung: `max_active_runs=1`, `catchup=True` cho `batch_daily`, `catchup=False` cho `batch_hourly` (vì lookback/watermark tự bù nến `1h` trong 1 request duy nhất), `on_failure_callback` gửi Telegram/Discord.

---

## 7. Danh sách vấn đề thực tế đã Stress-Test & Giải pháp (Spike 50 mã ngày 27/11/2026)

| # | Vấn đề thực tế đã gặp khi kéo 50 mã thật | Mức độ | Giải pháp đã tích hợp vào thiết kế |
|---|---|---|---|
| **P1** | **Silent Delist / Rebrand:** `MATIC` (dừng `2024-09-10`), `MKR` (dừng `2025-09-15`), `TON` (dừng `2026-06-30`) vẫn trả **HTTP 200 đủ 365 nến cũ**; `MNT` trả HTTP 400 `-1121` | 🔴 Cao | Check `exchangeInfo` (`status == 'TRADING'`) đầu DAG + Validator bắt `max(close_time) < expected_ts - grace` → trạng thái `stale` + cảnh báo; theo dõi đổi mã bằng SCD2 `snap_dim_asset` |
| **P2** | **Nến chưa đóng trong response:** Binance trả luôn cây nến hiện tại đang chạy (`close_time >= now_ms`) | 🔴 Cao | Lọc cứng `close_time < ingest_ts` trước khi ghi Silver và **tuyệt đối không dùng nến chưa đóng để nâng `watermark`** |
| **P3** | **DefiLlama `/protocol/{slug}` siêu nặng & timeout:** `curve-dex` nặng **80,75 MB**, 5/20 mã timeout >25s khi gọi 4 luồng song song; `thorchain` trả HTTP 400 ở TVL nhưng OK ở Fees | 🔴 Cao | Hằng ngày chỉ gọi **3 bulk API** (~3s). Backfill 1 lần duy nhất với `concurrency=1`, `timeout=60s`, `gzip`, cắt bỏ nhánh `tokens`/`tokensInUsd` (`<100 KB`). Tách `tvl_slug` và `fees_slug` trong seed |
| **P4** | **Mapping đa phiên bản & lệch tên chain:** `AAVE`/`UNI` tách `v2/v3/v4` (`parentProtocol`); `OP` mang tên `OP Mainnet` | 🟠 Trung bình | Adapter gộp theo `parentProtocol` + bảng seed `dim_asset_universe.csv` khai báo tường minh `chain_name`, `tvl_slug`, `fees_slug` |
| **P5** | **OKX Fallback chỉ phủ 44/50 mã:** thiếu các mã gắn riêng hệ sinh thái khác (`CAKE`, `RUNE`, ...) | 🟠 Trung bình | Khai báo `fallback_exchange` (`okx`/`bybit`) theo mã trong seed; đối soát chéo chỉ áp dụng cho mã có nguồn thứ 2 (`diff < 1%`) |
| **P6** | **Sai số kiểu `float` cho coin giá siêu nhỏ:** Binance trả số dạng string (`"0.00000357"`) | 🟠 Trung bình | Dùng `Decimal` trong Pydantic và `NUMERIC(28, 10)` ở Silver/Gold thay vì `FLOAT` |
| **P7** | **Airflow Dynamic Task Mapping 50 task & Cosmos 15 task nối đuôi quá chậm:** 50 task Airflow mất 2–4 phút overhead vs 1 task đa luồng mất **6,7s** | 🟠 Trung bình | Gộp fetch vào 1 task `ThreadPoolExecutor(6)` + ghi `task_state` theo mã; `batch_hourly` chạy 1 task `dbt build`, Cosmos tách model chỉ ở `batch_daily` |
| **P8** | **SQL Incremental thiếu Hive Partition Pruning (`dt`):** quét toàn bộ lake mỗi giờ | 🟠 Trung bình | Bắt buộc lọc `WHERE dt >= current_date - interval 2 day` trước khi lọc `_ingested_at` |
| **P9** | **Tranh chấp khóa file `.duckdb` (Single-Writer Lock):** Dashboard đọc cùng lúc dbt ghi gây `Database locked` | 🔴 Cao | Chốt cứng: **Dashboard chỉ đọc `gold_export/*.parquet` hoặc Postgres/BigQuery Serving**, tuyệt đối không mở file `.duckdb` |
| **P10** | **Geo-block IP Mỹ (HTTP 451/403) & WS ngắt sau 24h:** GitHub Actions US IP bị Binance chặn | 🟠 Trung bình | Đặt VPS/Cloud Run tại Singapore/EU/VN; WebSocket dùng cổng `443` + auto-reconnect + Batch `1h` đối soát/bù |

---

## 8. Thiết kế để chuyển local sang cloud mà không viết lại

| Việc cần làm từ đầu | Để sau này chuyển |
|---|---|
| Đường dẫn lake qua biến `LAKE_URI` | `file://` → `s3://` (R2) hoặc `gs://` (GCS) |
| Mọi đọc/ghi đi qua lớp `LakeWriter` | Không hard-code đường dẫn |
| dbt có 2 target `dev` (DuckDB) và `prod` (BigQuery) | Dùng macro + `adapter.dispatch` |
| Adapter nguồn sau `MarketDataProvider` | Thêm `Bybit` hoặc đổi nguồn không ảnh hưởng downstream |
| Seed `dim_asset_universe.csv` tách khỏi code | Đổi 50 sang 100 mã chỉ sửa seed/config |
| CI chạy trên DuckDB + fixtures mẫu | Kiểm thử mọi PR không tốn tiền cloud, không bị Binance geo-block |

---

## 9. Mô hình dữ liệu và xử lý nghiệp vụ

### 9.1 Lineage (Medallion 3 lớp)

```mermaid
flowchart LR
    R1["raw_ohlcv_1h / raw_ohlcv_1d (Binance + OKX)"] --> S1["stg_ohlcv_1h / stg_ohlcv_1d"]
    R2["raw_defillama_protocols / chains / fees"] --> S2["stg_protocol_fundamental"]
    R3["raw_exchange_info + dim_asset_universe (seed)"] --> S3["snap_dim_asset (SCD2)"]
    S1 --> G1["fact_price_1h / fact_price_daily"]
    G1 --> G2["feature_orderflow_1h & asset_baseline_7d"]
    G1 --> G3["feature_technical_daily"]
    G1 --> G4["fact_sector_correlation (kèm BTC-beta & Residual Alpha)"]
    S2 --> G5["fact_protocol_fundamental (TVL, Fees, Rev, Fee/TVL)"]
    S3 --> G6["dim_asset / dim_sector"]
    G3 --> G7["screener_score (OBT)"]
    G5 --> G7
    G6 --> G7
    G4 --> G8["insight_sector & session_performance"]
    G2 --> G8
```

| Layer | Bảng | Grain / Khoá tự nhiên |
|---|---|---|
| Raw | `raw/source=.../dataset=.../dt=.../*.jsonl.gz` | Payload gốc + `_ingested_at`, `_run_id`, `_body_sha256` |
| Bronze | `brz_ohlcv_1h`, `brz_ohlcv_1d`, `brz_defillama_*` | View/Parquet đã ép kiểu sơ bộ, thêm metadata |
| Silver | `stg_ohlcv_1h`, `stg_ohlcv_1d`, `stg_protocol_fundamental` | `(symbol, interval, bar_ts)` hoặc `(asset_symbol, dt)` |
| Gold | `fact_price_1h`, `fact_price_daily`, `feature_orderflow_1h`, `asset_baseline_7d`, `feature_technical_daily`, `fact_protocol_fundamental`, `fact_sector_correlation`, `insight_sector`, `screener_score` | Theo grain từng fact/mart |
| Dimension | `dim_asset` (SCD2), `dim_sector`, `dim_time_spine` | `symbol`, `sector_id`, `bar_ts` |
| Seed | `dim_asset_universe.csv`, `factor_weights.csv` | Curated 50 mã kèm `tvl_slug`, `fees_slug`, `chain_name`, `fallback_exchange` |
| Ops & Realtime | `ingestion_watermark`, `ingestion_task_state`, `pipeline_run_log`, `realtime_alerts` (P2) | Theo khoá trạng thái trong Postgres |

### 9.2 Nến, Volume & Orderflow

- Khoá tự nhiên `(symbol, interval, bar_ts)` ở mọi tầng; mốc giờ **UTC thống nhất**.
- Kiểu dữ liệu giá/volume: `NUMERIC(28, 10)` (từ `Decimal` ở ingestion), tuyệt đối không dùng `FLOAT`.
- Chỉ nạp nến đã đóng (`close_time < ingest_ts`).
- Gold dựng trên `dim_time_spine × dim_asset` (time spine) và `LEFT JOIN` để gắn cờ `is_missing = true` (giữ `NULL`, không chèn dòng `NULL` giả vào Bronze/Silver).
- Chỉ báo đặc trưng khai thác đủ 12 cột Binance:
  - `taker_buy_ratio = taker_buy_quote_vol / quote_asset_volume`
  - `avg_trade_size_usd = quote_asset_volume / number_of_trades`
  - Hiệu suất & thanh khoản theo 3 phiên toàn cầu từ nến `1h` (`Asia 00–08 UTC`, `Europe 08–16 UTC`, `US 16–24 UTC`).

### 9.3 On-chain Fundamentals (DefiLlama)

- Hằng ngày kéo 3 bulk API (`/protocols`, `/v2/chains`, `/overview/fees` gồm cả `dailyFees` và `dailyRevenue`) → lưu snapshot theo `dt=YYYY-MM-DD`.
- Silver gộp đa phiên bản theo `parentProtocol` (`aave-v2 + v3`, `uniswap-v2 + v3 + v4`) và ánh xạ `chain_name` (`OP Mainnet`) thông qua seed `dim_asset_universe.csv`.
- Gold tính tỷ số bằng macro `safe_ratio` (trả `NULL` khi mẫu số `<= 0` hoặc `NULL`, không điền `0`):
  - `fee_tvl_ann = (fees_30d * 12) / tvl` (Capital Efficiency)
  - `ps_fees_ann = mcap / (fees_30d * 12)` và `ps_rev_ann = mcap / (rev_30d * 12)`
  - Gắn cờ `metric_status` (`ok` / `missing_input` / `not_applicable`) và `data_completeness` (`%`).

### 9.4 Screener & Insight ngành

- 6 nhân tố Quantamental: `Momentum 30d`, `Taker Buy Flow 7d`, `Liquidity 7d`, `Low Volatility 30d`, `On-chain Fees 30d`, `Capital Efficiency (Fee/TVL)`.
- **Xếp hạng Percentile trong cùng nhóm ngành** (`Layer1`, `DeFi`, `Layer2`, `Infra`, `Pay/Meme`).
- Nhóm không có TVL/Fees theo bản chất (như `Infra` DePIN/Oracle hay `Pay/Meme`): giữ `NULL`, gắn cờ `PARTIAL` (chế độ linh hoạt) hoặc `NOT_RANKABLE` (chế độ Strict Fundamental), **không bao giờ điền `0` hay trung vị**.
- **Tách Alpha khỏi BTC-Beta:** Trong `fact_sector_correlation` và `insight_sector`, tính thêm `beta_vs_btc_30d` và `residual_return = r_asset - beta * r_btc` để nhìn rõ luân chuyển dòng tiền thực giữa các ngành ngay cả khi thị trường risk-off đồng pha (`corr 0.85–0.95`).

---

## 10. State và Lake

### 10.1 Bố cục Lake

```text
lake/
  raw/
    source=binance/dataset=ohlcv_1h/dt=YYYY-MM-DD/tick=HHMM/part-<tick_id>.jsonl.gz
    source=binance/dataset=ohlcv_1d/dt=YYYY-MM-DD/part-<run_id>.jsonl.gz
    source=okx/dataset=ohlcv_1d/dt=YYYY-MM-DD/part-<run_id>.jsonl.gz
    source=defillama/dataset=bulk_daily/dt=YYYY-MM-DD/part-<run_id>.jsonl.gz
  bronze/
    ohlcv_1h/dt=YYYY-MM-DD/part-<tick_id>.parquet   # compaction cuối ngày -> part-compacted.parquet
    ohlcv_1d/dt=YYYY-MM-DD/part-compacted.parquet
    defillama_daily/dt=YYYY-MM-DD/part-0.parquet
  _quarantine/<dataset>/dt=YYYY-MM-DD/...
  gold_export/
    screener/part-0.parquet
    sector_insight/part-0.parquet
    sector_correlation/part-0.parquet
  _meta/compaction_manifest/dt=YYYY-MM-DD.json
```

- Partition theo `dt = date(bar_ts)` (Hive style, **tách theo ngày UTC của từng cây nến**, không ghi theo ngày chạy máy — để khi mất điện/tắt Docker vắt ngang qua `00:00 UTC`, nến hôm qua vẫn rơi đúng vào `dt=hôm_qua/`). `symbol` là một cột, **không** partition theo `symbol` để tránh sinh quá nhiều file nhỏ.

### 10.2 Bảng State (Postgres)

```sql
CREATE TABLE ingestion_watermark (
  symbol            text NOT NULL,
  dataset           text NOT NULL,       -- 'ohlcv_1h', 'ohlcv_1d', 'defillama_daily'
  last_bar_ts       timestamptz,         -- CHỈ cập nhật bằng nến ĐÃ ĐÓNG (GREATEST)
  last_success_at   timestamptz,
  status            text,                -- 'active', 'stale', 'delisted'
  PRIMARY KEY (symbol, dataset)
);

CREATE TABLE ingestion_task_state (
  tick_id       text NOT NULL,
  symbol        text NOT NULL,
  dataset       text NOT NULL,
  status        text NOT NULL
                CHECK (status IN ('queued','running','ok','empty','stale','error','dlq')),
  attempts      int  NOT NULL DEFAULT 0,
  rows_written  int,
  error_msg     text,
  started_at    timestamptz,
  finished_at   timestamptz,
  PRIMARY KEY (tick_id, symbol, dataset)
);

CREATE TABLE pipeline_run_log (
  dag_id           text NOT NULL,
  run_id           text NOT NULL,
  tick_id          text,
  started_at       timestamptz,
  finished_at      timestamptz,
  symbols_ok       int,
  symbols_empty    int,
  symbols_stale    int,
  symbols_error    int,
  rows_ingested    bigint,
  max_lag_seconds  int,
  status           text,
  db_size_bytes    bigint,
  PRIMARY KEY (dag_id, run_id)
);
```

---

## 11. Kafka / Redpanda (Phase 2 — Tùy chọn cho 1 Insight Realtime)

| Topic | Key | Partitions | Retention | Vai trò |
|---|---|---|---|---|
| `raw.kline_5m` | `symbol` | 3 | 3 ngày | Luồng nến `5m` đóng (`x=true`) từ 1 kết nối WebSocket Binance (50 mã) |
| `dlq.kline_5m` | `symbol` | 1 | 14 ngày | Message sai schema hoặc lỗi xử lý sau khi hết retry |

- Khái niệm DE học được đúng bản chất: streaming producer (WS), topic/partition/key ordering theo mã, consumer group (`anomaly-detector`), manual offset commit (`enable.auto.commit=false` — commit sau khi ghi `realtime_alerts`), DLQ, consumer lag, kết hợp Batch Gold (`asset_baseline_7d`) với Streaming (Lambda pattern thu nhỏ).
- **Không** dùng Kafka cho đường Batch `1h`/`1d` (Phase 1 chạy thuần Batch sạch và nhanh). Khuyến nghị dùng **Redpanda** (tương thích 100% Kafka API, tốn RAM chỉ ~300 MB trên VPS 4 GB).

---

## 12. dbt (3 lớp chuẩn)

### 12.1 Cấu trúc project

```text
dbt/crypto_quant/
  dbt_project.yml
  profiles.yml                 # target dev (duckdb), ci (duckdb :memory:), prod (bigquery)
  models/
    bronze/    sources.yml, brz_*.sql
    silver/    stg_ohlcv_1h.sql, stg_ohlcv_1d.sql, stg_protocol_fundamental.sql
    gold/      fact_price_1h.sql, fact_price_daily.sql, feature_orderflow_1h.sql,
               asset_baseline_7d.sql, feature_technical_daily.sql,
               fact_protocol_fundamental.sql, fact_sector_correlation.sql,
               insight_sector.sql, screener_score.sql
    ops/       pipeline_health.sql
  macros/      safe_ratio.sql, session_bucket.sql, generate_schema_name.sql
  seeds/       dim_asset_universe.csv, factor_weights.csv
  snapshots/   snap_dim_asset.sql
  tests/       assert_1h_reconciles_1d.sql, assert_binance_okx_close_diff.sql,
               assert_no_unclosed_candles.sql, assert_no_stale_active_symbols.sql
```

### 12.2 Incremental với Partition Pruning `dt` + Lookback (đã sửa lỗi quét toàn bộ lake)

```sql
-- models/silver/stg_ohlcv_1h.sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    tags=['hourly']
) }}

with src as (
  select *
  from {{ ref('brz_ohlcv_1h') }}
  where close_time < _ingested_at                           -- chặn nến chưa đóng
  {% if is_incremental() %}
    and dt >= current_date - interval '{{ var("lookback_days", 2) }} day'   -- Hive Partition Pruning động (mặc định 2 ngày; tự mở rộng khi tắt máy > 2 ngày)
    and _ingested_at >= (
      select coalesce(max(_ingested_at), timestamp '1970-01-01') from {{ this }}
    ) - interval 3 hour                                                     -- lọc theo _ingested_at để tóm trọn các nến cũ vừa được kéo bù
  {% endif %}
)
select
  symbol,
  bar_ts,
  close_time,
  cast(open as numeric(28, 10))                 as open,
  cast(high as numeric(28, 10))                 as high,
  cast(low as numeric(28, 10))                  as low,
  cast(close as numeric(28, 10))                as close,
  cast(volume as numeric(28, 10))               as volume,
  cast(quote_asset_volume as numeric(28, 10))   as quote_asset_volume,
  cast(number_of_trades as bigint)              as number_of_trades,
  cast(taker_buy_quote_vol as numeric(28, 10))  as taker_buy_quote_vol,
  _source,
  _ingested_at,
  dt
from src
qualify row_number() over (
  partition by symbol, bar_ts order by _ingested_at desc
) = 1
```

**Cơ chế tự phục hồi khi mất điện / tắt Docker (ví dụ tắt 3 tiếng hoặc vài ngày):**
- Nhờ `catchup=False`, khi bật lại chỉ chạy **1 lần duy nhất**; fetcher kéo bù toàn bộ nến `1h` từ `watermark - 3h` đến nến đóng mới nhất (1 request lấy tối đa 1.000 nến = 41 ngày) và tách ghi vào đúng thư mục `dt = date(bar_ts)`.
- Airflow tự tính `lookback_days = max(2, days_since_min_watermark + 1)` và truyền `--vars '{"lookback_days": N}'` cho `dbt build`. Vì mọi nến vừa kéo bù đều mang `_ingested_at` mới nhất, `delete+insert` tự động chèn đủ các giờ bị thiếu và ghi đè idempotent các giờ lookback mà không sinh bản trùng.

### 12.3 Freshness 24/7

Vì Crypto chạy 24/7 UTC, `dbt source freshness` hoạt động chuẩn xác mọi thời điểm mà không báo giả ngoài giờ phiên:

```yaml
sources:
  - name: bronze
    loaded_at_field: _ingested_at
    tables:
      - name: raw_ohlcv_1h
        freshness:
          warn_after: {count: 90, period: minute}
          error_after: {count: 180, period: minute}
      - name: raw_defillama_daily
        freshness:
          warn_after: {count: 26, period: hour}
          error_after: {count: 48, period: hour}
```

### 12.4 Tests, Contracts & Macros

| Loại | Chi tiết |
|---|---|
| Generic | `not_null`, `dbt_utils.unique_combination_of_columns(symbol, bar_ts)`, `relationships` tới `dim_asset`, `accepted_values` cho `sector` |
| Biểu thức | `high >= greatest(open, close)`, `low <= least(open, close)`, `open > 0`, `volume >= 0`, `taker_buy_quote_vol <= quote_asset_volume` |
| Singular (Quality nâng cao) | `assert_no_unclosed_candles` (`close_time < _ingested_at`); `assert_no_stale_active_symbols` (mã `TRADING` phải có nến trong 2h qua); `assert_1h_reconciles_1d` (`sum(vol_1h)` khớp `vol_1d` trong `<1%`); `assert_binance_okx_close_diff` (giá đóng `1d` lệch `<1%` trên các mã có OKX) |
| Severity & Contract | `error` chặn publish sang Serving; `warn` cho outlier thống kê; `store_failures: true`; `contract: {enforced: true}` cho mọi model Gold |
| Unit test | Test macro `safe_ratio` (mẫu `NULL` hoặc `<= 0` → `NULL`), `session_bucket` (`Asia`/`Europe`/`US`) |

```sql
-- macros/safe_ratio.sql
{% macro safe_ratio(numerator, denominator, require_positive_denom=true) %}
  case
    when {{ denominator }} is null
      or {{ denominator }} = 0
      {% if require_positive_denom %} or {{ denominator }} < 0 {% endif %}
    then null
    else ({{ numerator }} * 1.0) / {{ denominator }}
  end
{% endmacro %}
```

---

## 13. Incremental loading và idempotency

1. **Khoá tự nhiên** `(symbol, interval, bar_ts)` ở mọi tầng; mốc giờ UTC.
2. **`tick_id` = `data_interval_start`** (Airflow) — chạy lại cùng interval ghi đè đúng file Parquet/JSONL.gz (atomic rename local / atomic PUT trên S3/R2/GCS).
3. **Watermark theo `(symbol, dataset)`** chỉ cập nhật bằng `GREATEST(old, max_closed_bar_ts)` **sau khi** ghi thành công — không tăng bằng nến chưa đóng.
4. **Lookback window:** `1h` lookback **3 giờ**; `1d` lookback **5 ngày**; `DefiLlama` bulk snapshot hằng ngày + dedupe theo `dt`.
5. **dbt:** `delete+insert` theo `unique_key` + Hive Partition Pruning `dt`.
6. **Serving Postgres:** `INSERT ... ON CONFLICT DO UPDATE` trong transaction (hoặc swap bảng tạm).
7. **Kiểm thử idempotency trong CI:** chạy pipeline 2 lần trên cùng fixtures, đối chiếu số dòng và checksum.

---

## 14. Data quality, reliability và giám sát

| Lớp | Kiểm tra | Hành động khi lỗi |
|---|---|---|
| Pre-flight | `exchangeInfo` kiểm tra trạng thái `TRADING` của 50 mã | Phát hiện delist/rebrand, cảnh báo P2 |
| Ingestion | Pydantic (`Decimal`), OHLC hợp lệ, `close_time < ingest_ts`, `max(close_time)` không bị cũ (`STALE_SYMBOL`) | Bản ghi sai vào `_quarantine`; mã stale gắn trạng thái `stale` + cảnh báo; không chặn mã khác |
| Completeness Gate | Tỷ lệ mã `ok` hoặc `empty` hợp lệ `>= 90%` | Dưới ngưỡng thì dừng + cảnh báo P1 (tránh chạy dbt trên dữ liệu rách) |
| Cross-Reconciliation | `sum(vol 24 nến 1h)` vs `vol 1d` (`<1%`); `close Binance` vs `close OKX` (`<1%`) | Cảnh báo P2 điều tra lệch nguồn |
| dbt Tests & Contracts | Mục 12.4 | `error` chặn bước publish; Serving giữ snapshot sạch gần nhất |
| Freshness & Watchdog | DAG `watchdog` kiểm tra độ trễ `watermark`, mã `stale`, Kafka lag (P2), dung lượng DB | Gửi webhook Telegram/Discord theo mức P1/P2/P3 |

---

## 15. Cấu hình mẫu (`config/pipeline.yaml`)

```yaml
universe:
  seed_file: dbt/crypto_quant/seeds/dim_asset_universe.csv
  size: 50
modes:
  batch_hourly: true
  batch_daily: true
  realtime_radar: false        # bật ở Phase 2 (WS -> Redpanda -> Anomaly Detector)
schedule:
  hourly_cron: "5 * * * *"     # trên laptop có thể đổi thành "5 */6 * * *" (vẫn kéo interval=1h)
  daily_cron: "15 0 * * *"
  tz: UTC
providers:
  primary: binance
  base_url: "https://data-api.binance.vision"
  fallback: okx
  defillama_mode: bulk_only    # hằng ngày chỉ gọi /protocols, /v2/chains, /overview/fees
  max_workers: 6
  rate_limit_weight_per_min: 1200   # an toàn dưới trần 6000 weight/phút
lake:
  uri: "file:///data/lake"     # Cloud: s3://crypto-quant-lake (R2) hoặc gs://crypto-quant-prod
thresholds:
  tick_min_symbols_pct: 90
  stale_bar_max_lag_hours: 3
  cross_exchange_max_diff_pct: 1.0
  radar_vol_mult_critical: 4.0
  radar_vol_mult_watch: 2.5
```

---

## 16. Hạ tầng, dung lượng và chi phí (4–6 tháng)

| Dữ liệu (50 mã, 6 tháng = 180 ngày) | Số dòng ước tính | Dung lượng Parquet ZSTD |
|---|---|---|
| `ohlcv_1h` (50 × 24 × 180) | ~216.000 dòng | ~25–35 MB |
| `ohlcv_1d` (50 × 365 backfill + 180) | ~27.000 dòng | ~3 MB |
| `defillama_daily` (bulk đã lọc) | ~9.000 dòng | ~15–25 MB |
| Gold marts + `realtime_alerts` (7d) | ~100.000 dòng | ~20 MB |
| **Tổng cộng 6 tháng** | **< 400.000 dòng** | **< 150 MB** (gọn trong Free Tier!) |

- **Lưu trữ & Warehouse Cloud:** Cloudflare R2 (10 GB free, 0 egress) hoặc GCS Singapore (~1 cent/tháng) + BigQuery Always Free (10 GB + 1 TB query/tháng) + Neon Free (1 GB, 100 CU-giờ/tháng).
- **Compute 24/7 (tránh IP Mỹ):** Oracle Cloud Always Free (Singapore ARM) = **\$0**, hoặc VPS Singapore/EU/VN 4 GB RAM (~100–150k VNĐ/tháng).
- **Dashboard:** Looker Studio / Streamlit Community Cloud = **\$0**, public portfolio hợp lệ.

---

## 17. Cấu trúc repo đề xuất

```text
crypto-quant-pipeline/
  README.md
  docker-compose.yml           # profiles: core, streaming, ui
  .env.example
  config/
    pipeline.yaml
  src/
    common/                    # config, JSON logging, LakeWriter (file/s3/gs), TokenBucket, retry
    providers/                 # binance.py, okx.py, defillama.py (bulk + single backfill)
    ingestion/                 # batch_fetcher.py (ThreadPool), validator.py (Decimal), state.py
    streaming/                 # ws_producer.py (:443), anomaly_consumer.py (Phase 2)
    load/                      # export_gold.py (atomic parquet + Postgres/BQ upsert)
  orchestration/
    dags/                      # batch_hourly.py, batch_daily.py, watchdog.py, maintenance.py
  dbt/
    crypto_quant/              # mục 12.1
  sql/
    state/                     # DDL watermark, task_state, run_log, serving gold, realtime_alerts
  dashboard/
    app.py                     # Streamlit 4 tabs (Insights, Live Radar, Screener, Pipeline Ops)
  tests/
    unit/                      # validator, adapter, stale check, Decimal, parentProtocol agg
    fixtures/                  # dữ liệu mẫu offline cho CI (tránh phụ thuộc mạng/geo-block)
  docs/
    adr/                       # ADR-001 (pivot domain), ADR-002 (batch 1h vs mapped task), ...
  .github/workflows/
    ci.yml                     # ruff, pytest, DagBag, dbt build (DuckDB fixtures), idempotency check
```

---

## 18. Lộ trình và tiêu chí (Phase Gate)

| Phase | Nội dung | Tiêu chí hoàn thành |
|---|---|---|
| **Spike (ĐÃ XONG 27/11/2026)** | Stress-test 50 mã Binance + OKX + DefiLlama + WebSocket `:443` | Đã có số liệu thật và khóa giải pháp cho 10 vấn đề (mục 7) |
| **Phase 1 (Tuần 1–6)** | Batch `1h` + `1d` (1 task fetch đa luồng); Raw JSONL.gz + Bronze Parquet; dbt 3 lớp (DuckDB + partition pruning + tests đối soát); Postgres State & Serving; Streamlit 4 tab (chỉ đọc Serving/Parquet); CI đầy đủ | Chạy ổn định 2 tuần liên tục không can thiệp tay; 1 vòng `1h` < 20s; dbt tests + idempotency CI xanh; dashboard trả lời đủ insight ngành & screener |
| **Phase 2 (Tuần 7–9)** | Nhánh 1 Insight Realtime: Binance WS `:443` → Redpanda (`raw.kline_5m`) → `anomaly-detector` đọc `asset_baseline_7d` → `realtime_alerts` + Telegram + Tab Live Radar | Reconnect ổn định qua chu kỳ 24h; phát hiện đúng vol spike/stealth accum; DLQ hoạt động khi mô phỏng message lỗi |
| **Phase 3 (Tuần 10–12)** | Deploy bền 4–6 tháng: VPS Singapore/EU + R2/GCS + BigQuery (`dbt prod`) + Looker Studio / Streamlit Cloud + Budget Alert | Đối soát local vs cloud khớp tuyệt đối; public link chạy 24/7; chi phí trong ngân sách |
