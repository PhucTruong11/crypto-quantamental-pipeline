# Crypto & DeFi Quantamental Lakehouse

Project Data Engineering đang phát triển cho danh mục mục tiêu gồm 50 tài sản crypto thuộc 5 nhóm ngành. Thiết kế kết hợp giá và orderflow từ Binance, nến ngày từ OKX để đối soát, cùng TVL, phí và doanh thu giao thức từ DefiLlama.

Hướng phân tích **quantamental** kết hợp đặc điểm định lượng của thị trường với hoạt động cơ bản của giao thức. Đầu ra dự kiến gồm insight ngành, bảng xếp hạng tài sản, báo cáo chất lượng dữ liệu và radar bất thường khi nến 5 phút đóng.

## Insight mà project hướng tới

| Câu hỏi phân tích | Dữ liệu và cách đo dự kiến | Đầu ra |
|---|---|---|
| Giá và hoạt động giao thức đang thay đổi cùng chiều hay phân kỳ? | So sánh return, TVL, phí và doanh thu 7/30 ngày trên các khoảng dữ liệu đủ độ phủ. | `insight_sector`, `fact_protocol_fundamental` |
| Giao thức nào tạo nhiều phí so với lượng vốn đang sử dụng? | Đối chiếu `Fee/TVL`, phí và doanh thu trong cùng ngành, cùng đơn vị và cửa sổ thời gian. | Nhóm chỉ tiêu hiệu suất vốn và định giá tương đối |
| Tài sản nào có phần biến động riêng sau khi điều chỉnh theo BTC? | Ước tính beta và tương quan 30 ngày, tính residual return theo beta đã ước tính. | `fact_sector_correlation` |
| Dòng giao dịch mua chủ động tập trung ở đâu và khi nào? | Tính `taker_buy_ratio`, giá trị giao dịch trung bình từ quote volume/trade count và nhóm giờ UTC theo phiên Á–Âu–Mỹ. | `feature_orderflow_1h` |
| Tài sản nào nổi bật trong cùng nhóm ngành? | Xếp hạng percentile theo momentum, taker flow, liquidity, low volatility, fees và Fee/TVL. Trả kèm `data_completeness` và trạng thái `RANKED`, `PARTIAL`, `NOT_RANKABLE`. | `screener_score` |
| Số liệu đang xem mới đến đâu và đáng tin cậy đến mức nào? | Theo dõi freshness, khoảng thiếu, khóa trùng, mã stale, đối soát nến `1h`/`1d` và Binance/OKX. | `pipeline_health`, màn hình Data Quality & Pipeline Ops |
| Mã nào vừa xuất hiện nến 5 phút có giá hoặc volume bất thường? | Phase 2 đối chiếu nến đóng với baseline 7 ngày do batch công bố, lưu loại tín hiệu và thời điểm phát hiện. | Live 5m Anomaly Radar, `realtime_alerts` |

Danh mục dự kiến gồm Layer1, Layer2, DeFi, Infrastructure và Payments/Meme. Các chỉ tiêu TVL, phí và doanh thu được áp dụng theo đặc điểm từng tài sản. Giá trị thiếu được giữ cùng lý do và độ phủ để người xem diễn giải kết quả. Thiết kế screener và các câu hỏi nghiệp vụ chi tiết nằm trong [tài liệu yêu cầu](docs/requirements.md).

## Kiến trúc

[![Sơ đồ Crypto & DeFi Lakehouse từ API qua Raw và Bronze tới Gold, dashboard và radar 5 phút](docs/diagrams/03-phuong-an-b-bang-trang.png)](docs/diagrams/03-phuong-an-b-bang-trang.svg)

Nhấn vào sơ đồ để mở bản SVG. Sơ đồ mô tả kiến trúc đích. Batch theo giờ và theo ngày đưa dữ liệu qua Raw, Bronze, Silver và Gold. Streamlit đọc bản đã công bố từ lớp Serving. Nhánh realtime dự kiến dùng `asset_baseline_7d` do batch tạo để đánh giá nến 5 phút.

| Lớp | Công nghệ và trách nhiệm |
|---|---|
| **Thu thập** | Python lấy nến Binance `1h`/`1d`, nến OKX `1Dutc` và snapshot DefiLlama theo ngày. |
| **Lưu trữ và trạng thái** | Raw lưu payload gốc trong JSONL.gz kèm SHA-256. Bronze lưu Parquet theo ngày UTC. PostgreSQL giữ watermark và trạng thái lần chạy. |
| **Xử lý và phục vụ** | dbt + DuckDB chuẩn hóa dữ liệu và dựng Gold trong thiết kế local. Streamlit đọc `gold_export` hoặc PostgreSQL Serving bằng quyền chỉ đọc. |
| **Điều phối** | Phase 1A dự kiến chạy CLI trong Docker với scheduler chung tắt. Phase 1C dùng Airflow và Cosmos trên `airflow-platform`. |
| **Realtime** | Phase 2 dự kiến nối Binance WebSocket → Redpanda → detector → bảng cảnh báo và Telegram/Discord. |

### Sơ đồ luồng ELT bản Local (Tổng thể)

```mermaid
flowchart LR
    subgraph SRC["1. Nguồn ngoài (Public, 0 API key)"]
        API["Binance REST (1h, 1d) / OKX (1Dutc) / DefiLlama (3 Bulk API)"]
        WS["Binance WebSocket :443 (50x kline_5m - Phase 2)"]
    end

    subgraph ORCH["2. Điều phối (Shared airflow-platform)"]
        AF["Airflow 3.3.2 + Cosmos 1.15.1 / BudgetDockerOperator (1 GiB, 1 CPU)"]
    end

    subgraph EL["3. Extract & Load (crypto-quant-runtime:local-v1)"]
        PY["Python 3.13.17: ThreadPool(6) + Pydantic Decimal + Lọc nến đóng & STALE"]
    end

    subgraph LAKE["4. Data Lake Local (.local/lake/)"]
        RAW[("raw/*.jsonl.gz (Payload gốc + SHA-256)")]
        BRZ[("bronze/*.parquet (ZSTD, partition dt UTC)")]
        QRT[("_quarantine/ (Dòng sai schema)")]
        GEXP[("gold_export/*.parquet (Read-only cho UI)")]
    end

    subgraph TRF["5. Transform & Quality (trong runtime container)"]
        DBT["dbt-core 1.12.6 + dbt-duckdb 1.11.0 + DuckDB 2.0.0 (Bronze -> Silver -> Gold + WAP)"]
    end

    subgraph PG["6. State & Serving (warehouse-laplaptech:5432)"]
        PG_S[("PostgreSQL 16.15: crypto_quant_dev / state (watermark, task_state, run_log)")]
        PG_G[("PostgreSQL 16.15: crypto_quant_dev / serving (Gold + baseline_7d + alerts)")]
    end

    subgraph RT["7. Nhánh Streaming (Phase 2 - profile streaming)"]
        RP["Redpanda v24.3.1 (raw.kline_5m & dlq.kline_5m)"]
        DET["ws-producer + anomaly-detector (Python)"]
    end

    subgraph UI["8. Trình diễn (profile ui - :8502)"]
        ST["Streamlit 1.62.0 (CHỈ ĐỌC gold_export + role reader)"]
    end

    AF -->|"gọi container"| PY
    API --> PY
    PY --> RAW
    PY --> BRZ
    PY --> QRT
    PY <-->|"owner (psycopg 3.3.6)"| PG_S
    BRZ --> DBT
    DBT -->|"WAP pass -> export atomic"| GEXP
    DBT -->|"upsert Gold (owner)"| PG_G
    GEXP --> ST
    PG_G -->|"role reader (SELECT only)"| ST

    WS --> DET <--> RP
    PG_G -.->|"đọc asset_baseline_7d"| DET
    DET -->|"upsert realtime_alerts"| PG_G
```

### Luồng chi tiết theo 3 pha E — L — T

#### 1. E — Extract (Thu thập dữ liệu, Rate Limit & Cô lập lỗi)

```mermaid
flowchart TB
    subgraph E_IN["1. Khởi tạo phiên chạy (Run Context)"]
        TRIG["Airflow BudgetDockerOperator (1 GiB, 1 CPU) hoặc Docker CLI"] --> CTX["Gán run_id + tick_id (data_interval_start UTC) + khóa ghi theo project"]
        CTX --> SEED["Đọc config/pipeline.yaml + dbt/seeds/dim_asset_universe.csv (50 mã, 5 ngành)"]
        CTX --> WMR["Đọc state.ingestion_watermark (last_bar_ts theo symbol, dataset)"]
    end

    subgraph E_PRE["2. Pre-flight Guard (Phát hiện Delist / Rebrand sớm)"]
        SEED --> EX["GET Binance /api/v3/exchangeInfo (20 weight, 1 lần/batch)"]
        EX --> CHK{"status == TRADING?"}
        CHK -->|"Không (delist / đổi mã)"| STALE_PRE["Ghi task_state = stale + watermark.status = delisted + Alert P2"]
        CHK -->|"Có (TRADING)"| WIN["Tính cửa sổ kéo: start = last_bar_ts - lookback (3h cho 1h, 5d cho 1d; lần đầu: 168h / 365d)"]
    end

    subgraph E_FETCH["3. Parallel Fetch (ThreadPoolExecutor max 6 + Shared TokenBucket 1.200 weight/phút)"]
        WMR --> WIN
        WIN --> BN_H["Binance REST 1h/1d: GET /api/v3/klines (2 weight, tối đa 1.000 nến/req, tự phân trang nếu > 41 ngày)"]
        WIN --> OKX_D["OKX REST 1d: GET /api/v5/market/candles (bar=1Dutc, confirm=1; theo fallback_exchange)"]
        WIN --> DL_B["DefiLlama Bulk 1d (gzip, ~3s): /protocols + /v2/chains + /overview/fees (dailyFees & dailyRevenue)"]
    end

    subgraph E_GUARD["4. Kiểm soát lỗi HTTP & Cổng độ phủ (Completeness Gate)"]
        BN_H --> HTTP{"Kết quả HTTP & X-MBX-USED-WEIGHT-1M"}
        OKX_D --> HTTP
        DL_B --> HTTP
        HTTP -->|"429 / 5xx / timeout"| RETRY{"Còn lượt retry?"}
        RETRY -->|"Có"| SLEEP["Tôn trọng Retry-After + Exponential Backoff (jitter) + hạ nhịp nếu weight > 3.000"] --> BN_H
        RETRY -->|"Hết retry"| ERR["Ghi task_state = error (cô lập, không làm hỏng 49 mã còn lại)"]
        HTTP -->|"200 OK (rỗng hợp lệ)"| EMPTY["Ghi task_state = empty"]
        HTTP -->|"200 OK (có dữ liệu)"| GATE{"Gate độ phủ: (ok + empty) / active >= 90%?"}
        ERR --> GATE
        EMPTY --> GATE
        GATE -->|"Dưới 90%"| STOP["Dừng pipeline trước dbt + Alert P1 (tránh dữ liệu rách)"]
        GATE -->|"Đạt >= 90%"| TO_L["Chuyển payload thô + metadata sang Pha L (Load)"]
    end
```

| Hạng mục | Chi tiết kỹ thuật pha Extract |
|---|---|
| **Ngân sách API** | Binance `1h` 50 mã = `20 + 50x2 = 120 weight/vòng` (~2% trần `6.000/phút`); DefiLlama chỉ gọi 3 bulk endpoint hằng ngày (tránh `/protocol/{slug}` nặng 80 MB). |
| **Tự bù mất điện** | Nhờ `start = watermark - 3h` và 1 request Binance trả tới `1.000` nến `1h` (~41 ngày), máy tắt nhiều giờ/ngày bật lại chỉ cần 1 lượt kéo duy nhất. |
| **Cô lập lỗi** | Mỗi `(tick_id, symbol, dataset)` ghi 1 dòng trong `state.ingestion_task_state` (`ok`, `empty`, `stale`, `error`); 1 mã lỗi không chặn các mã còn lại. |

---

#### 2. L — Load (Raw bất biến, Validate Decimal, Bronze Parquet & Commit State)

```mermaid
flowchart TB
    subgraph L_RAW["1. Lưu Raw bất biến (Source of Truth để Replay)"]
        IN["Payload thô từ Pha E"] --> RAW_W["Ghi nguyên văn ra .local/lake/raw/source=.../dataset=.../dt=YYYY-MM-DD/part-tick.jsonl.gz"]
        RAW_W --> META["Đính kèm _ingested_at (UTC), _run_id, _tick_id, _body_sha256"]
        REPLAY["Chế độ --replay-from-raw (0 API call)"] -.->|"kiểm SHA-256 + dùng _ingested_at gốc"| VAL_IN
    end

    subgraph L_VAL["2. Phòng thủ dữ liệu (Pydantic Validator với kiểu Decimal)"]
        META --> VAL_IN["Parse JSON string -> Decimal (cấm float cho coin giá 0.0000xxxx)"]
        VAL_IN --> F_CLOSE{"Nến đã đóng? (close_time < ingest_ts)"}
        F_CLOSE -->|"Chưa đóng (nến đang chạy)"| DROP["Loại bỏ nến đang mở (KHÔNG nâng watermark)"]
        F_CLOSE -->|"Đã đóng"| F_STALE{"max(close_time) >= expected - 3h?"}
        F_STALE -->|"Quá cũ (Silent Delist: MATIC/MKR/TON)"| STALE_L["Gắn task_state = stale + Alert P2"]
        F_STALE -->|"Hợp lệ"| F_RULE{"OHLC hợp lệ & taker_buy <= quote_vol? / DefiLlama gộp parentProtocol"}
        F_RULE -->|"Sai schema / vi phạm luật"| QRT["Ghi sang .local/lake/_quarantine/{dataset}/dt=.../ kèm lý do lỗi (TTL 90d)"]
        F_RULE -->|"Sạch 100%"| SPLIT["Tách nhóm theo dt = date(bar_ts) UTC (nến) hoặc ngày quan sát UTC (DefiLlama)"]
    end

    subgraph L_BRZ["3. Merge theo khóa & Ghi nguyên tử (Atomic Parquet ZSTD)"]
        SPLIT --> READ_OLD["Đọc partition dt hiện hữu trên .local/lake/bronze/ (nếu có)"]
        READ_OLD --> MERGE["Dedupe & Merge theo khóa tự nhiên: (symbol, interval, bar_ts) hoặc (protocol/chain, dt)"]
        MERGE --> TMP["Ghi Parquet nén ZSTD ra file tạm *.parquet.tmp -> fsync()"]
        TMP --> SWAP["os.replace() thay thế nguyên tử vào .local/lake/bronze/{dataset}/dt=YYYY-MM-DD/"]
    end

    subgraph L_STATE["4. Commit State & Hồi phục sau lỗi ghi"]
        SWAP -->|"Ghi Bronze thành công"| WM_UP["PostgreSQL state: GREATEST(last_bar_ts, max_closed_bar_ts) + task_state = ok"]
        SWAP -->|"Lỗi đĩa trước khi replace"| NO_WM["KHÔNG nâng watermark -> lượt chạy sau tự kéo lại cùng cửa sổ"]
        WM_UP -->|"Lỗi DB sau khi replace"| RECOVER["Lượt chạy sau kéo trùng -> bước Merge khử trùng -> 0 khóa trùng"]
    end
```

| Hạng mục | Chi tiết kỹ thuật pha Load |
|---|---|
| **Chống lệch ngày `00:00 UTC`** | Writer nhóm từng cây nến theo `dt = date(bar_ts)` UTC (event date), không ghi theo ngày chạy máy — kéo bù qua nửa đêm vẫn rơi đúng 2 thư mục `dt`. |
| **DefiLlama Mapping** | Cộng dồn đa phiên bản theo `parentProtocol` (`aave-v2 + v3`, `uniswap-v2/v3/v4`), tách `tvl_slug` và `fees_slug`, giữ `NULL` cho mã Infra/Meme không có TVL. |
| **Idempotency & Replay** | Ghi `.tmp` + `fsync` + `os.replace` tránh file Parquet hỏng; `replay-from-raw` đọc lại `.jsonl.gz`, xác minh SHA-256 và chạy cùng validator với **0 request mạng**. |

---

#### 3. T — Transform, Quality Gate & Publish (dbt + DuckDB → Serving)

```mermaid
flowchart TB
    subgraph T_PREP["1. Chuẩn bị trước Transform (Compaction & Lookback động)"]
        BRZ_DISK[(".local/lake/bronze/*.parquet")] --> CMP["batch_daily: Compaction ngày hôm qua (24 file 1h -> 1 Parquet ZSTD, check count(*) theo manifest)"]
        W_MIN["Đọc min_bar_dt vừa kéo bù"] --> LBD["Tính lookback_days = max(2, days_since_min_bar + 1) -> truyền --vars vào dbt"]
    end

    subgraph T_BRZ_SLV["2. dbt Bronze (VIEW) -> Silver (DuckDB Incremental)"]
        CMP --> BRZ_V["Bronze VIEW (0 byte trong DuckDB): brz_ohlcv_1h, brz_ohlcv_1d, brz_okx_ohlcv_1d, brz_defillama_daily"]
        LBD --> SLV_H["stg_ohlcv_1h (tag:hourly, delete+insert): Hive Partition Pruning dt + _ingested_at - 3h, ép NUMERIC, QUALIFY dedupe"]
        BRZ_V --> SLV_H
        BRZ_V --> SLV_D["stg_ohlcv_1d, stg_okx_ohlcv_1d, stg_protocol_fundamental (tag:daily, gộp parentProtocol + seed)"]
        BRZ_V --> SNAP["dbt snapshot: snap_dim_asset (SCD Type 2 theo dõi đổi mã MATIC->POL, trạng thái, ngành)"]
    end

    subgraph T_GOLD["3. dbt Gold (Facts, Features & Quantamental Marts — pool dbt_duckdb=1)"]
        SLV_H --> G_H1["fact_price_1h + feature_orderflow_1h (taker_buy_ratio, avg_trade_size_usd, phiên Á/Âu/Mỹ, Time Spine is_missing)"]
        G_H1 --> G_BASE["asset_baseline_7d (avg/std vol_5m, taker_buy_7d -> cầu nối Lambda cho Phase 2 Streaming)"]
        SLV_D --> G_D1["fact_price_daily + feature_technical_daily (momentum 7d/30d, vol 30d, liquidity)"]
        SLV_D --> G_D2["fact_protocol_fundamental (safe_ratio: fee_tvl_ann, ps_fees_ann, ps_rev_ann; mẫu <=0 -> NULL)"]
        G_D1 --> G_CORR["fact_sector_correlation (tương quan 30d 5 ngành + beta_vs_btc_30d + Residual Alpha)"]
        SNAP --> G_MART
        G_H1 --> G_MART
        G_D1 --> G_MART
        G_D2 --> G_MART
        G_CORR --> G_MART["insight_sector & screener_score (xếp hạng Percentile trong ngành + RANKED / PARTIAL / NOT_RANKABLE)"]
    end

    subgraph T_WAP["4. Cổng chất lượng Write-Audit-Publish (WAP) & Serving Isolation"]
        G_BASE --> TEST{"dbt Tests & Contracts (enforced: true trên toàn bộ Gold)"}
        G_MART --> TEST
        TEST --> T_DETAIL["Kiểm: Freshness 24/7 + Generic + 4 Singular (no_unclosed, no_stale, 1h_vs_1d < 1%, Binance_vs_OKX < 1%)"]
        T_DETAIL --> PASS{"100% test mức error PASS?"}
        PASS -->|"FAIL"| HOLD_S["CHẶN PUBLISH + lưu store_failures + Alert P1 (Dashboard giữ nguyên snapshot sạch cũ)"]
        PASS -->|"PASS"| EXP_P["Export atomic (.tmp -> os.replace) ra .local/lake/gold_export/*.parquet"]
        PASS -->|"PASS"| EXP_PG["Upsert trong 1 transaction (role owner) vào PostgreSQL crypto_quant_dev / serving"]
        EXP_P --> UI_SRV["Streamlit :8502 (CHỈ ĐỌC gold_export:ro + role reader, TUYỆT ĐỐI không mở .duckdb)"]
        EXP_PG --> UI_SRV
        EXP_PG --> RT_SRV["Phase 2 Anomaly Detector (cache asset_baseline_7d, đối chiếu nến 5m Redpanda)"]
    end
```

| Hạng mục | Chi tiết kỹ thuật pha Transform & Publish |
|---|---|
| **Hiệu năng điều phối** | `batch_hourly` chạy gọn **1 task** `dbt build --select tag:hourly` (`< 20 giây`); `batch_daily` dùng **Cosmos (`LoadMode.DBT_MANIFEST`)** tách từng model Gold để dễ retry cục bộ. |
| **Chống khóa DuckDB** | Chỉ 1 writer duy nhất chạy qua pool `dbt_duckdb = 1` (`threads: 1`). Sau khi WAP pass, dữ liệu được xuất ra `gold_export/` và Postgres `serving`; UI không bao giờ mount `.local/duckdb`. |
| **Minh bạch `NULL`** | Mọi tỷ số đi qua macro `safe_ratio` (mẫu `NULL` hoặc `<= 0` trả về `NULL`); mã nhóm `Infra`/`Pay/Meme` gắn cờ `PARTIAL`/`NOT_RANKABLE` kèm `data_completeness`, không bao giờ điền giả `0`. |

## Trạng thái triển khai

- **Hạ tầng local đã kiểm chứng ngày 29/11/2026.** Airflow chạy thành công một DAG thủ công để kiểm tra quyền PostgreSQL, build model mẫu bằng dbt/DuckDB và đọc lại kết quả Parquet. Streamlit kết nối được bằng tài khoản reader, Redpanda đã qua kiểm tra gửi và nhận message. [Runbook Docker](docs/docker-local.md)
- **Kết nối nguồn đã qua preflight từ Docker.** Tài liệu ghi nhận Binance trả dữ liệu nến `1h`/`1d`, OKX trả nến `1Dutc`, DefiLlama trả bốn response bulk. Việc ghi và đối soát dữ liệu nghiệp vụ thuộc Phase 1A. [Thiết kế ingestion](docs/ingestion_design.md)
- **Đã khảo sát dữ liệu thật 50 mã ngày 02/12/2026.** Script lấy 168 giờ và 365 ngày Binance, lịch sử ngày OKX và bốn response DefiLlama bulk, lưu bằng chứng cùng checksum và hỗ trợ replay offline. Binance đủ 26.650 nến. Kết quả tổng thể cần review lịch sử TAO, 11 cặp giá lệch ngưỡng và fundamentals thiếu. [Báo cáo và cách chạy](docs/api-quality-2026-12-02.md)
- **Đã xử lý ngoại lệ và đo lại cùng cửa sổ.** TAO đủ dữ liệu từ niêm yết, ATOM sửa mapping CosmosHub, DefiLlama có trạng thái partial/source unavailable rõ ràng. Cả 11 chênh lệch giá được tái hiện và giữ cờ review. [Kết quả follow-up](docs/data-quality-followup-2026-12-02.md) · [Nhật ký triển khai](HISTORY.md)
- **Đã review bộ mẫu 10 mã ngày 04/12/2026.** Archive nhận ngày 03/12 có 8.771 nến, checksum/replay/CSV đã đối chiếu; vẫn giữ `review_required` cho chênh giá, fundamentals và precision trước khi ghi Bronze. [Review và case còn mở](docs/api-review-10-2026-12-04.md)
- **CI đã chạy thành công trên GitHub ngày 01/12/2026.** Ba job kiểm Python/dbt fixture, Docker runtime với PostgreSQL tạm và secret trong lịch sử Git. [Kết quả CI](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/46599027541)
- **Phase 1A có kế hoạch triển khai.** Mục tiêu là ghi dữ liệu thật vào Raw/Bronze, kiểm watermark, khoảng thiếu và kết quả chạy lại. Các module ingestion và model nghiệp vụ đang ở giai đoạn chuẩn bị cấu trúc. [Kế hoạch Phase 1A](docs/phase-1a-plan-2026-11-30.md)

## Nguồn và hợp đồng dữ liệu

| Nguồn | Dataset dự kiến | Quy ước cần giữ |
|---|---|---|
| Binance REST | OHLCV và orderflow `1h`, `1d` | Chỉ ghi nến đã đóng, giữ định danh venue/symbol/interval và phân biệt base volume với quote volume. |
| OKX REST | Nến ngày dùng đối soát | Dùng `1Dutc`, `confirm=1` và so các cặp đủ điều kiện trên cùng ngày UTC. |
| DefiLlama | Snapshot protocol/chain TVL, fees, revenue | Lưu thời điểm quan sát, mapping chain/protocol và quy tắc tổng hợp cấp cha/con. |
| Binance WebSocket | Nến `5m` ở Phase 2 | Chỉ phát nến đóng, định danh sự kiện nhất quán và xử lý message lặp khi retry. |

Raw dự kiến giữ response gốc cùng checksum và thời điểm thu thập để replay. Bronze dùng Parquet theo ngày UTC của sự kiện đối với nến và ngày quan sát đối với snapshot. Khóa merge của nến trong từng dataset là `(symbol, interval, bar_ts)` cùng phạm vi nguồn tương ứng. Watermark theo mã/dataset chỉ tiến sau khi dữ liệu liên quan đã ghi thành công. Các phép thử Phase 1A sẽ đối chiếu số dòng, tập khóa, khoảng thiếu và checksum nghiệp vụ sau rerun/replay.

Gold được thiết kế theo Write–Audit–Publish. Sau khi kiểm tra chất lượng đạt, bước publish đưa dữ liệu sang Serving/Parquet cho dashboard đọc bằng quyền reader. Chi tiết grain và model nằm trong [thiết kế dbt](docs/dbt_medallion_design.md).

## Cấu trúc repository

Các thư mục chứa `.gitkeep` đang giữ chỗ cho implementation. Cấu trúc dùng dbt project tại `dbt/` và DAG tại `infra/dags/` theo runtime hiện có.

```text
crypto-quantamental-pipeline/
├── .github/                 # Workflow CI, Dependabot, mẫu PR và issue
├── config/                  # Cấu hình pipeline dự kiến
├── src/
│   ├── common/              # Config, logging, retry, rate limit, lake writer
│   ├── providers/           # Adapter Binance, OKX và DefiLlama
│   ├── ingestion/           # Validator, batch runner, CLI và state store
│   ├── load/                # Publish Gold sang Serving/Parquet
│   └── streaming/           # Producer, consumer và detector ở Phase 2
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml         # Target dev và smoke hiện có
│   ├── models/
│   │   ├── platform_probe.sql  # Model fixture đã chạy
│   │   ├── bronze/          # Views đọc Bronze Parquet
│   │   ├── silver/          # Chuẩn hóa, dedupe và mapping
│   │   ├── gold/            # Facts, features và insight marts
│   │   └── ops/             # Models theo dõi sức khỏe dữ liệu
│   ├── seeds/               # Danh mục tài sản, mapping và trọng số
│   ├── snapshots/           # Lịch sử thay đổi dimension
│   ├── macros/              # Macro dùng chung và khác biệt adapter
│   └── tests/               # Singular tests và đối soát SQL
├── sql/
│   ├── state/               # DDL watermark, task state và run log
│   └── serving/             # DDL Serving và bảng cảnh báo
├── dashboard/               # Ứng dụng phân tích Streamlit dự kiến
├── infra/
│   ├── runtime/             # Entrypoint, DB guard, smoke check và UI hiện có
│   ├── dags/                # DAG kiểm chứng; DAG nghiệp vụ bổ sung theo phase
│   ├── platform.overlay.yaml
│   └── ...                  # Công cụ khởi tạo env và đăng ký project
├── tests/
│   ├── unit/                # Unit tests hiện có và test nghiệp vụ theo phase
│   ├── fixtures/
│   │   ├── binance/
│   │   ├── okx/
│   │   └── defillama/
│   ├── integration/         # Kiểm thử giữa các thành phần dự kiến
│   ├── ci/                  # PostgreSQL fixture và kiểm quyền reader
│   └── test_dbt_smoke.py    # Build lại fixture và đọc Parquet
├── scripts/                 # Probe API và báo cáo chất lượng; backfill nghiệp vụ theo phase
├── docs/
│   ├── adr/                 # Nhật ký quyết định kiến trúc
│   ├── diagrams/            # SVG và PNG kiến trúc
│   └── ...                  # Thiết kế, runbook và plan theo phase
├── .local/                  # Dữ liệu, credentials và môi trường local ngoài Git
├── .env.example
├── compose.yaml
├── Dockerfile
├── platform.ps1
├── pyproject.toml
├── requirements.txt
├── requirements-ci.txt
├── LICENSE
└── README.md
```

`dbt/seeds/` là vị trí dành cho danh mục tài sản và trọng số khi triển khai. Các file cấu hình, adapter, CLI, model SQL và fixture nghiệp vụ sẽ được thêm khi có logic tương ứng. Dữ liệu runtime nằm dưới `.local/lake` và `.local/duckdb`, được quản lý theo runbook local.

## Chạy local

Project dùng lại warehouse PostgreSQL của `airflow-platform` qua mạng `laplaptech-lab`. Database `crypto_quant_dev`, runtime image và lake thuộc riêng project. `.env.example` mô tả biến cấu hình. `.env` và credentials trong `.local/` được giữ ngoài Git.

- Đọc cách chuẩn bị môi trường, chạy kiểm tra runtime và vận hành từng service. [Runbook Docker](docs/docker-local.md)
- Đọc các giới hạn tài nguyên, quyền truy cập và cách phối hợp với project dùng chung scheduler. [Quy ước tích hợp platform](AGENTS.md)

### Kiểm thử code và dbt fixture

Chuẩn bị Python 3.13 và `uv`, rồi chạy từ root repo bằng PowerShell. Bộ test dùng DB guard giả lập và target dbt `smoke` với file DuckDB/Parquet trong thư mục tạm.

```powershell
uv venv .local/ci-venv --python 3.13
uv pip install --python .local/ci-venv/Scripts/python.exe -r requirements-ci.txt
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q
```

### Kiểm chứng runtime trên shared platform

Đọc runbook và chuẩn bị Docker, warehouse cùng cấu hình project trước khi chạy lệnh sau. Target là database `crypto_quant_dev` và lake riêng của Crypto. Bài smoke tạo fixture tạm, thử transaction rollback, build model mẫu và đối chiếu Parquet.

```powershell
docker compose --profile tools run --rm --no-deps runtime
```

Phase 1A dùng cửa sổ thử nghiệm với scheduler chung tắt. Thực hiện checklist scheduler, target/window và kiểm soát writer trong [plan Phase 1A](docs/phase-1a-plan-2026-11-30.md). Lệnh runtime hiện tại chạy bài kiểm chứng hạ tầng đã có.

## Lộ trình

| Phase | Kết quả dự kiến | Bằng chứng nghiệm thu |
|---|---|---|
| 1A | Ingestion thật từ Binance, OKX, DefiLlama vào Raw/Bronze và PostgreSQL state | Watermark đúng, phát hiện khoảng thiếu, 0 khóa trùng, replay cùng Raw cho checksum nghiệp vụ khớp, phục hồi sau lỗi ghi. |
| 1B | dbt Bronze/Silver/Gold và các chỉ tiêu quantamental | Grain/key đúng, đối soát nguồn, xử lý NULL và kiểm cổng publish khi test lỗi. |
| 1C | DAG nghiệp vụ, Cosmos, publish và dashboard phân tích | Lịch chạy có kiểm soát, reader truy cập đúng scope, dashboard hiển thị thời điểm dữ liệu và độ phủ. |
| 2 | Live 5m Anomaly Radar | Reconnect, xử lý lặp, baseline freshness, DLQ và phát hiện cảnh báo trên fixture. |
| 3 | Cloud staging rồi production | Đối chiếu kết quả local/cloud, diễn tập backup/restore và rollback, đo chi phí và độ trễ thực tế. |

## GitHub và kiểm thử

Workflow `CI` kiểm Python, dbt/DuckDB fixture, Docker runtime với PostgreSQL tạm và secret trong lịch sử Git. Các mẫu PR/issue hỗ trợ ghi bằng chứng kiểm thử và công việc theo phase. [Hướng dẫn GitHub và phạm vi CI](docs/github.md)

CI hiện kiểm chứng runtime, dbt fixture và các test offline của probe/export API. Test Bronze/state, idempotency ingestion, DagBag đầy đủ và phát hành cloud sẽ được bổ sung theo lộ trình.

## Tài liệu thiết kế

[Mục lục](docs/README.md) · [Yêu cầu](docs/requirements.md) · [Ingestion](docs/ingestion_design.md) · [dbt Medallion](docs/dbt_medallion_design.md) · [Airflow và Cosmos](docs/airflow_orchestration_design.md) · [Realtime](docs/kafka_streaming_design.md) · [Triển khai](docs/deployment.md)

## License

Mã nguồn và tài liệu do project cung cấp được phát hành theo [MIT License](LICENSE). Dữ liệu từ Binance, OKX và DefiLlama được sử dụng theo điều kiện của từng nhà cung cấp.
