# Airflow & Cosmos Orchestration: Kiến trúc Điều phối Hiệu năng cao

> Phiên bản: 2.0 | Phạm vi: Phase 1 (4 DAG cốt lõi) & giám sát Phase 2 | Liên kết: [architecture.md](architecture.md) · [ingestion_design.md](ingestion_design.md) · [dbt_medallion_design.md](dbt_medallion_design.md)

> **Trạng thái:** Thiết kế DAG nghiệp vụ chưa triển khai; hiện chỉ có DAG kiểm chứng `crypto_quant_platform_check`. Shared scheduler giữ tắt. Tên pool/cron trong thiết kế không tự đăng ký hay bật lịch; vận hành theo [AGENTS.md](../AGENTS.md) và [Docker local](docker-local.md).

> `compute_dbt_lookback` bên dưới là phương án tối ưu cho DAG tương lai. Silver local đối soát từng khóa và receipt theo [hướng dẫn Silver](silver-implementation-guide.md). Chỉ giới hạn scan khi danh sách partition bao phủ cả backfill và replay dữ liệu cũ.

---

## 1. Tầm nhìn & Triết lý Điều phối (Project Vision)

Trong các dự án Data Engineering nhỏ đến vừa, sai lầm phổ biến nhất là biến Airflow thành "cái máy sinh overhead" (chạy DAG 5 phút/lần hoặc map 50 task cho 50 mã cổ phiếu/coin). Ở dự án này, **Airflow 3 (`LocalExecutor`)** được thiết kế đúng chuẩn công nghiệp: **nhẹ RAM (chạy mượt trên VPS 4 GB), thời gian thực thi `batch_hourly` dưới 20 giây, chịu lỗi tốt, tự phục hồi sau mất điện, và giữ nguyên DAG khi chuyển từ Local lên Cloud**.

**4 quyết định kiến trúc cốt lõi của tầng Orchestration:**
1. **Airflow chỉ lo Batch `1h`/`1d` + Ops (`watchdog`, `maintenance`) — KHÔNG chạy 5 phút:** Nhánh realtime `5m` ở Phase 2 được tách hẳn sang WebSocket + Redpanda (event-driven), giúp Airflow DB không bị phình to sau 4–6 tháng.
2. **Không dùng Dynamic Task Mapping 50 task cho bước fetch:** Kiểm chứng thực tế cho thấy 1 task Python đa luồng (`ThreadPoolExecutor=6`) kéo 50 mã chỉ mất **6,7 giây**, còn map thành 50 task Airflow mất 2–4 phút overhead fork tiến trình và ghi metadata. Cô lập lỗi từng mã vẫn đạt 100% nhờ bảng `ingestion_task_state`.
3. **Dùng Cosmos đúng chỗ (chỉ ở `batch_daily`):** `batch_hourly` chạy 1 lệnh `dbt build --select tag:hourly` (< 10 giây); còn `batch_daily` dùng **Astronomer Cosmos (`DbtTaskGroup`, `LoadMode.DBT_MANIFEST`)** để trực quan hoá từng model Bronze/Silver/Gold và cho phép retry cục bộ từng mart cuối ngày.
4. **Cổng chất lượng Write–Audit–Publish (WAP) & Pool chống xung đột DuckDB:** Mọi task ghi vào DuckDB đi qua pool `dbt_duckdb = 1 slot`; bước `publish_*_serving` chỉ chạy khi toàn bộ dbt test mức `error` vượt qua.

---

## 2. Bản đồ 4 DAG toàn dự án

| DAG ID | Lịch chạy (UTC) | `catchup` | `max_active_runs` | `execution_timeout` | Mục tiêu & SLA |
|---|---|---|---|---|---|
| `batch_hourly` | `5 * * * *` *(dev laptop: `5 */6 * * *`)* | `False` | `1` | 5 phút | Kéo nến `1h` + build `tag:hourly` + cập nhật `asset_baseline_7d` (**p95 < 30s**) |
| `batch_daily` | `15 0 * * *` | `True` | `1` | 20 phút | Kéo `1d` (Binance + OKX) + 3 bulk DefiLlama + compaction + Cosmos full `dbt` + đối soát chéo + publish Gold (**p95 < 5m**) |
| `watchdog` | `30 * * * *` | `False` | `1` | 3 phút | Kiểm tra độ trễ `watermark`, mã `STALE_SYMBOL`, Kafka consumer lag (P2), kích thước đĩa/DB → bắn alert P1/P2/P3 |
| `maintenance` | `0 2 * * *` | `False` | `1` | 15 phút | Compaction, retention artifact Crypto, dọn `_quarantine` (>90d), backup state project; không dọn metadata dùng chung |

> [!TIP]
> **Tại sao `batch_hourly` đặt `catchup=False`, còn `batch_daily` đặt `catchup=True`?**
> - Khi máy local tắt điện 3 tiếng (hoặc 3 ngày), nếu `batch_hourly` để `catchup=True`, Airflow sẽ xếp hàng chạy bù 3–72 DAG run liên tiếp rất tốn thời gian. Với `catchup=False`, khi máy bật lại chỉ chạy **đúng 1 DAG run**, fetcher tự nhìn `watermark` để kéo trọn bộ nến `1h` bị thiếu trong 1 request và truyền `lookback_days` động sang `dbt`.
> - Ngược lại, `batch_daily` có dữ liệu snapshot cuối ngày của DefiLlama và compaction theo từng ngày `ds`, nên `catchup=True` giúp backfill gọn từng ngày bị lỡ.

---

## 3. Chi tiết DAG 1: `batch_hourly` (Xương sống chạy dưới 20 giây)

### 3.1 Đồ thị Task & Truyền biến động khi phục hồi sau mất điện

```mermaid
---
config:
  look: classic
---
flowchart LR
    T1["1. check_exchange_info<br/>(Binance status==TRADING)"] --> T2["2. fetch_ohlcv_1h_batch<br/>(1 task, ThreadPool=6,<br/>watermark - 3h)"]
    T2 --> T3{"3. gate_ingest<br/>(ok + empty >= 90%?)"}
    T3 -->|"Đạt >= 90%"| T4["4. compute_dbt_lookback<br/>(tính lookback_days động)"]
    T3 -->|"Dưới 90%"| F1["alert_p1_and_fail"]
    T4 --> T5["5. dbt_build_hourly<br/>(pool=dbt_duckdb,<br/>--select tag:hourly,<br/>--vars lookback_days)"]
    T5 -->|"100% error tests pass"| T6["6. publish_hourly_serving<br/>(atomic gold_export +<br/>upsert Postgres & baseline_7d)"]
    T5 -->|"Có test error fail"| F2["hold_serving_and_alert_p1"]
    T6 --> T7["7. write_run_log<br/>(trigger_rule=ALL_DONE)"]
    F1 --> T7
    F2 --> T7
```

### 3.2 Trách nhiệm chi tiết từng Task

1. **`check_exchange_info`**:
   - Tải danh sách cặp `TRADING` hiện tại từ Binance, đối chiếu với 50 mã active trong `dim_asset_universe.csv`.
   - Nếu phát hiện mã ngừng giao dịch (`BREAK` / `HALT` / không tồn tại) → cập nhật trạng thái cảnh báo trong Postgres, bắn webhook P2, nhưng **không chặn** 49 mã còn lại.
2. **`fetch_ohlcv_1h_batch`**:
   - Chạy `BatchIngestionRunner(dataset="ohlcv_1h", max_workers=6)`.
   - Ghi Raw `.jsonl.gz`, Bronze Parquet tách theo `dt = date(bar_ts)`, cập nhật `ingestion_task_state` cho từng mã và nâng `watermark`.
   - Chỉ trả về XCom một dict gọn nhẹ (< 1 KB): `{"ok": 49, "empty": 0, "stale": 1, "error": 0, "rows": 200, "min_bar_dt": "2026-11-26"}` (**không bao giờ đẩy DataFrame qua XCom**).
3. **`gate_ingest` (ShortCircuitOperator)**:
   - Kiểm tra `(ok + empty) / total_active >= 0.90`. Nếu sàn sập hoặc mất mạng diện rộng (tỷ lệ < 90%) → dừng ngay trước khi chạy `dbt` để không làm méo bảng tổng hợp ngành, bắn alert P1.
4. **`compute_dbt_lookback`**:
   - Đọc `min_bar_dt` (ngày của cây nến cũ nhất vừa được kéo bù ở bước 2).
   - Tính `lookback_days = max(2, (utc_today - min_bar_dt).days + 1)`.
   - Bình thường `lookback_days = 2`; nếu máy tắt 5 ngày rồi bật lại, `lookback_days` tự mở rộng thành `6` để Hive Partition Pruning ở `dbt` không bỏ sót nến cũ.
5. **`dbt_build_hourly` (`pool="dbt_duckdb"`)**:
   - Chạy lệnh: `dbt build --target ${DBT_TARGET} --select tag:hourly --vars '{"lookback_days": <N>}'`.
   - Build & test ngay các model gắn tag `hourly`: `stg_ohlcv_1h`, `fact_price_1h`, `feature_orderflow_1h`, `asset_baseline_7d`.
6. **`publish_hourly_serving`**:
   - Chỉ chạy khi bước 5 thành công hoàn toàn (mặc định `ALL_SUCCESS` — thực thi chuẩn Write–Audit–Publish).
   - Xuất `gold_export/market_hourly.parquet` (atomic rename) và upsert bảng `serving.asset_baseline_7d` + `serving.market_hourly` trong Postgres (để cả Dashboard lẫn Phase 2 Anomaly Detector đọc mượt không đụng `.duckdb`).
7. **`write_run_log` (`trigger_rule=TriggerRule.ALL_DONE`)**:
   - Ghi 1 dòng tổng kết đầy đủ (`symbols_ok`, `symbols_stale`, `symbols_error`, `rows_ingested`, `max_lag_seconds`, `status`, `db_size_bytes`) vào `pipeline_run_log` dù DAG thành công hay thất bại.

---

## 4. Chi tiết DAG 2: `batch_daily` (Cosmos Full Graph & Cross-Reconciliation)

```mermaid
---
config:
  look: classic
---
flowchart TB
    subgraph ING["1. Daily Ingestion (song song 2 nhánh nhẹ)"]
        A1["fetch_ohlcv_1d_batch<br/>(Binance 1d + OKX đối soát, lookback 5d)"]
        A2["fetch_defillama_bulk<br/>(3 bulk APIs: protocols, chains, fees/rev ~3s)"]
    end

    A1 --> G["2. gate_ingest (>= 90% OK)"]
    A2 --> G
    G --> CMP["3. compact_bronze_prev_day<br/>(gộp 24 file 1h ngày hôm qua -> 1 Parquet ZSTD)"]
    CMP --> SNAP["4. dbt_snapshot<br/>(snap_dim_asset SCD2, pool=dbt_duckdb)"]

    subgraph COSMOS["5. Astronomer Cosmos: DbtTaskGroup (LoadMode.DBT_MANIFEST, pool=dbt_duckdb)"]
        M1["silver: stg_ohlcv_1d, stg_protocol_fundamental"]
        M2["gold facts: fact_price_daily, fact_protocol_fundamental"]
        M3["gold analytics: feature_technical_daily, fact_sector_correlation"]
        M4["gold marts: insight_sector, screener_score"]
        M5["singular tests: assert_1h_reconciles_1d, assert_binance_okx_close_diff"]
        M1 --> M2 --> M3 --> M4 --> M5
    end

    SNAP --> COSMOS
    COSMOS -->|"100% pass"| PUB["6. publish_daily_serving<br/>(atomic gold_export + Postgres/BQ Serving)"]
    PUB --> LOG["7. write_run_log (ALL_DONE)"]
```

### Cấu hình Cosmos tối ưu (tránh parse lại mỗi lần scheduler quét DAG)

- **Chế độ load:** Dùng **`LoadMode.DBT_MANIFEST`** (đọc file `target/manifest.json` đã compile sẵn lúc build Docker image hoặc trong CI) thay vì gọi `dbt ls` mỗi 30 giây trong vòng parse DAG của Airflow Scheduler.
- **Pool:** Gán toàn bộ `DbtTaskGroup` vào `pool="dbt_duckdb"` (1 slot) khi chạy `target=dev` (DuckDB). Khi lên Phase 3 với `target=prod` (BigQuery), chỉ cần tăng pool lên `4` slot mà không sửa code DAG.
- **Test behavior:** Cấu hình `TestBehavior.AFTER_EACH` để nếu tầng Silver lỗi (ví dụ trùng khoá hoặc sai số OHLC), DAG dừng ngay trước khi tính các mart Gold tốn tài nguyên.

---

## 5. Chi tiết DAG 3 & DAG 4: `watchdog` và `maintenance`

### 5.1 DAG `watchdog` (`30 * * * *`) — Giám sát chủ động thay thế SLA cũ

Airflow 3 đã loại bỏ cơ chế SLA cũ thiếu tin cậy; thay vào đó `watchdog` chạy độc lập mỗi giờ để kiểm tra 5 chỉ số sức khoẻ:

| Kiểm tra | Ngưỡng cảnh báo | Mức độ | Kênh báo |
|---|---|---|---|
| Độ trễ `watermark` của `ohlcv_1h` | `> 90 phút` (warn) / `> 180 phút` (error) | P2 / P1 | Telegram / Discord |
| Số mã `STALE_SYMBOL` liên tiếp | `>= 1 mã` đang active bị `stale` > 2 giờ | P2 | Telegram / Discord |
| Tỷ lệ lỗi `batch_daily` / `fundamental_stale` | Quá `26 giờ` chưa có snapshot DefiLlama mới | P2 | Telegram / Discord |
| *(Phase 2)* Redpanda Consumer Lag (`anomaly-detector`) | Lag `> 50 message` hoặc container ngắt > 15 phút | P2 | Telegram / Discord |
| Dung lượng đĩa VPS / Postgres | Dung lượng trống `< 20%` hoặc `pgdata > 70%` quota | P1 | Telegram / Discord |

### 5.2 DAG `maintenance` (`0 2 * * *`) — Giữ hệ thống chạy bền 4–6 tháng

1. **Compaction kiểm tra chéo:** Quét các ngày `dt < today - 1` chưa có trong `_meta/compaction_manifest/`, gộp tất cả file `part-*.parquet` thành `part-compacted.parquet` (ZSTD, `ORDER BY symbol, bar_ts`), so `count(*)` khớp tuyệt đối rồi mới xoá file lẻ.
2. **Ranh giới platform:** dọn Airflow metadata thuộc quản trị shared platform; DAG maintenance Crypto chỉ xử lý dữ liệu/artifact của project, không chạy `airflow db clean` trên metadata dùng chung.
3. **Dọn log & Quarantine:** Xoá Airflow task logs cũ hơn `3 ngày` (đủ để debug sự cố gần nhất) và các file `_quarantine` cũ hơn `90 ngày`.
4. **Sao lưu State DB:** Chạy `pg_dump` schema `state` (`watermark`, `task_state`, `run_log`) nén `.sql.gz` và đẩy lên Object Storage (`_meta/backups/state_YYYY-MM-DD.sql.gz`).

---

## 6. Ranh giới platform, tài nguyên và kiểm thử DAG

- Airflow metadata nằm ở instance riêng, database `airflow_meta`. Dữ liệu Crypto nằm trong `crypto_quant_dev`, schema `state` và `serving`, với owner/reader theo [AGENTS.md](../AGENTS.md).
- Runtime nghiệp vụ dùng image riêng và `BudgetDockerOperator`; RAM/CPU/pool lấy từ registry platform hiện hành. Không tạo pool trong `airflow-init` hoặc dùng pool mới để vượt ngân sách chung.
- DuckDB cần một writer cho cùng file; CLI và DAG phải dùng writer lock của project. Cơ chế serialize DAG nghiệp vụ phải được kiểm chứng khi triển khai, không suy từ tên pool trong sơ đồ.
- DAG source ở `infra/dags/`, prefix `crypto_quant_`; wrapper `platform.ps1` giữ đủ các mounts dùng chung. Không tạo thêm cây `orchestration/dags/`.
- DagBag thật và các kiểm tra import/concurrency/cycle/parse time là tiêu chí khi thêm DAG nghiệp vụ. CI hiện tại mới compile DAG và kiểm runtime/fixtures; xem [github.md](github.md).
- Khi triển khai kiểm thử DagBag: `include_examples=False`, 0 lỗi import/cycle; mỗi DAG có `max_active_runs=1`, tags và failure callback; parse mỗi file dưới 2 giây, không gọi API/SQL ở top-level. Đây là tiêu chí dự kiến, chưa phải test CI hiện có.
- Giữ scheduler chung tắt khi chạy CLI theo cửa sổ đã được phép. Chỉ mở lịch sau khi kiểm import, identity, effective Compose, resource caps và một run có đối soát.

## Lịch sử chỉnh tài liệu

- **2026-12-04:** Bỏ mô hình ba database trong một Postgres riêng và lệnh tạo pool từ template. Giới hạn maintenance vào dữ liệu Crypto; metadata, service lifecycle và registry vẫn do shared platform quản lý.
