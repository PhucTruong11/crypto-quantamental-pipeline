# Crypto & DeFi Quantamental Pipeline: Yêu cầu chức năng, phi chức năng và khái niệm

> Phiên bản: 2.0 (chốt Phương án 1: Crypto + DeFi Quantamental) | Ngày: 2026-11-27 | Trạng thái: sẵn sàng triển khai Phase 1
> Tài liệu này ghi nhận **yêu cầu** (làm cái gì, đạt chuẩn nào), **các khái niệm**, và **nhật ký quyết định** bao gồm lý do chuyển từ chứng khoán VN (v1.0) sang Crypto + DeFi (v2.0).
> Xem thêm: [VN_stock_pipeline_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_architecture.md) và [VN_stock_pipeline_deployment_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_deployment_architecture.md).

---

## 0. Cách đọc tài liệu

| Ký hiệu | Ý nghĩa |
|---|---|
| `FR-xxx-nn` | Functional Requirement (yêu cầu chức năng), nhóm `xxx`, số thứ tự `nn` |
| `NFR-xxx-nn` | Non-Functional Requirement (yêu cầu phi chức năng) |
| Ưu tiên `M` / `S` / `C` | Must (bắt buộc) / Should (nên có) / Could (có thì tốt) |
| Phase `P1` / `P2` / `P3` | P1: Batch `1h`/`1d` local; P2: 1 nhánh WS + Kafka/Redpanda (`Live 5m Anomaly Radar`); P3: Cloud bền 4–6 tháng (VPS SG/EU + R2/GCS + BigQuery + Looker/Streamlit Cloud) |

---

## 1. Bối cảnh và mục tiêu

### 1.1 Bối cảnh chuyển đổi (v1.0 → v2.0)

Phiên bản 1.0 dự kiến dùng dữ liệu chứng khoán Việt Nam qua `vnstock`. Tuy nhiên, kiểm chứng thực tế ngày `27/11/2026` chỉ ra 4 rào cản lớn:
1. Gói `vnstock` đã gỡ khỏi PyPI (HTTP 404); các bản trước thế hệ 6 ngừng hoạt động từ `10/11/2026`.
2. Thế hệ 6 dùng mô hình BYOK (bắt buộc tự mở tài khoản và xin Open API key ở từng công ty chứng khoán); phần chuẩn hoá dữ liệu thuộc bản Mở rộng trả phí.
3. Báo cáo tài chính chỉ còn 1 nguồn duy nhất (`fhsc`) không có fallback và API key hết hạn mỗi 30 ngày.
4. Điều khoản sử dụng của SSI, DNSE, TCBS và FHSC đều **cấm cung cấp dữ liệu cho bên thứ ba** → không thể public dashboard portfolio.

Sau khi stress-test trực tiếp 50 mã ở cả hai phương án thay thế (**Phương án 1: Crypto + DeFi** và **Phương án 2: US Stocks + SEC EDGAR**), dự án chốt **Phương án 1** để giữ nguyên ~85% kiến trúc gốc, 0 API key, public dashboard hợp lệ và có dữ liệu thật để học trọn vẹn cả **Batch `1h`/`1d`** lẫn **1 nhánh Streaming WebSocket → Kafka**.

### 1.2 Mục tiêu

| # | Mục tiêu | Cách đo |
|---|---|---|
| G1 | Pipeline end-to-end chạy bền 4–6 tháng: ingest → raw bất biến → dbt 3 lớp → serving | Chạy liên tục nhiều tuần không can thiệp tay |
| G2 | Sản phẩm phân tích Quantamental & Insight thực chiến | Dashboard 4 tab trả lời đủ các câu hỏi ở Phụ lục B |
| G3 | Portfolio Data Engineering thuyết phục nhà tuyển dụng | Có README, sơ đồ, ADR (ghi rõ các problem stress-test), CI idempotency, test, runbook |
| G4 | Chi phí gần 0 | P1–P2: 0 đồng; P3: Free Tier Cloud (R2/GCS + BigQuery + Neon) + Oracle Free hoặc VPS nhẹ |
| G5 | Mọi công nghệ có lý do tồn tại rõ ràng, tối ưu hiệu năng | Tránh anti-pattern (không map 50 task Airflow, không khóa file DuckDB, không full-scan lake) |
| G6 | Chuyển local lên cloud bằng cấu hình | Đổi `LAKE_URI`, target dbt, biến kết nối không sửa logic |

### 1.3 Tiêu chí thành công (MVP — Phase 1)

Curated 50 mã thuộc 5 ngành, Batch `1h` (OHLCV + Orderflow) và `1d` (đối soát OKX + DefiLlama Bulk), Raw JSONL.gz + Bronze Parquet, dbt 3 lớp trên DuckDB (partition pruning `dt`, tests, contracts, SCD2), State + Serving trên Postgres (tách hoàn toàn khỏi `.duckdb`), Dashboard Streamlit đọc Serving/Parquet; 1 vòng `1h` chạy dưới 20 giây; CI test idempotency xanh.

---

## 2. Đối tượng sử dụng

| Persona | Nhu cầu | Ưu tiên |
|---|---|---|
| **Chủ dự án** (DE xây và vận hành) | Dễ debug, chạy nhanh, không mất dữ liệu khi máy tắt, chi phí gần 0 | Cao |
| **Nhà tuyển dụng / Reviewer** | Thấy tư duy DE thực chiến (xử lý delist ngầm, partition pruning, single-writer lock, Write–Audit–Publish), xem được live public dashboard | Cao |
| **Nhà phân tích / Trader cá nhân** | Lọc tài sản theo dòng tiền on-chain vs giá, xem tương quan/Alpha sau khi trừ BTC-beta, biết độ tin cậy & cờ `NULL` | Trung bình |

---

## 3. Phạm vi

### 3.1 Trong phạm vi

- **Universe:** **Curated 50 mã Crypto & DeFi** thuộc 5 nhóm ngành (`Layer1`, `DeFi`, `Layer2`, `Infra`, `Pay/Meme` đối chứng NULL), quản lý qua `seeds/dim_asset_universe.csv` (SCD2).
- **Dữ liệu Batch (Phase 1):**
  - Binance `1h` & `1d` OHLCV + `quote_asset_volume`, `number_of_trades`, `taker_buy_quote_vol`.
  - OKX `1d` (fallback và đối soát chéo giá).
  - DefiLlama Bulk Daily (`/protocols`, `/v2/chains`, `/overview/fees` gồm Fees & Revenue, Stablecoins).
- **1 Insight Realtime (Phase 2 tùy chọn):** Binance WebSocket `5m` đóng (`x=true`) → Kafka/Redpanda → Anomaly Detector đối chiếu `asset_baseline_7d` → bảng `realtime_alerts` + cảnh báo Telegram/Discord.
- **Triển khai:** Local (Docker Compose) → Cloud 4–6 tháng (VPS Singapore/EU + R2/GCS + BigQuery + Looker/Streamlit Cloud).

### 3.2 Ngoài phạm vi

- Đặt lệnh tự động, bot giao dịch, khuyến nghị đầu tư.
- Dữ liệu tick-by-tick / sổ lệnh L2/L3 (orderbook depth) và phái sinh/funding rate (có thể mở rộng sau).
- Apache Spark (dữ liệu 6 tháng < 150 MB Parquet; DuckDB/Polars nhanh và gọn hơn, tránh over-engineering).
- Chạy Airflow/dbt mỗi 5 phút.
- Đăng nhập đa người dùng / phân quyền phức tạp.

---

## 4. Bảng thuật ngữ và khái niệm

| Nhóm | Khái niệm | Giải thích ngắn trong dự án |
|---|---|---|
| Kiến trúc | **Medallion (Raw / Bronze / Silver / Gold)** | Raw lưu JSONL.gz nguyên văn + SHA-256; Bronze là Parquet sạch sơ bộ; Silver dedupe + ép kiểu `NUMERIC(28,10)`; Gold là mart phân tích |
| Kiến trúc | **Write–Audit–Publish (WAP)** | Ghi & build dbt trước → chạy dbt tests → chỉ publish ra Serving khi test `error` pass; fail thì dashboard giữ bản sạch cũ |
| Kiến trúc | **Hive Partition Pruning** | Lọc cột partition `dt` trong SQL incremental để DuckDB/BigQuery chỉ đọc 1–2 ngày gần nhất thay vì quét cả lake |
| Độ tin cậy | **Silent Stale Symbol** | Mã bị delist/đổi tên (như `MATIC`, `MKR`, `TON`) nhưng API vẫn trả HTTP 200 với nến cũ; phải kiểm tra `max(close_time)` |
| Độ tin cậy | **Closed-Candle Watermark** | Chỉ tăng `watermark` bằng `GREATEST(old, max_closed_bar_ts)` của nến có `close_time < ingest_ts` |
| Nghiệp vụ | **Taker Buy Ratio & Avg Trade Size** | `taker_buy_quote_vol / quote_vol` (lực mua chủ động) và `quote_vol / trades` (kích thước lệnh trung bình — dấu vết dòng tiền lớn) |
| Nghiệp vụ | **Fee / TVL (Capital Efficiency)** | `(fees_30d * 12) / tvl` — đo hiệu suất tạo dòng tiền trên mỗi USD khóa trong giao thức |
| Nghiệp vụ | **Residual Return (BTC-Adjusted Alpha)** | `r_asset - beta * r_BTC` — tách sức mạnh nội tại của mã/ngành khỏi biến động chung của Bitcoin |
| Nghiệp vụ | **Parent Protocol Aggregation** | Gộp TVL/Fees các phiên bản (`aave-v2 + v3`, `uniswap-v2 + v3 + v4`) theo `parentProtocol` của DefiLlama |
| Streaming | **Lambda Pattern thu nhỏ (P2)** | Batch `1h` tạo bảng `asset_baseline_7d`; Streaming WebSocket `5m` → Kafka đối chiếu với baseline để phát hiện bất thường tức thời |

---

## 5. Yêu cầu chức năng

### 5.1 Thu thập dữ liệu (FR-ING)

| ID | Yêu cầu | Ưu tiên | Phase | Tiêu chí chấp nhận |
|---|---|---|---|---|
| FR-ING-01 | Kiểm tra `exchangeInfo` đầu mỗi batch để xác nhận trạng thái `TRADING` của 50 mã | M | P1 | Mã delist/đổi tên bị phát hiện và ghi log cảnh báo ngay |
| FR-ING-02 | Kéo OHLCV + Orderflow `1h` cho 50 mã trong **1 task Python đa luồng** (`ThreadPoolExecutor` + `TokenBucket`) | M | P1 | Hoàn tất 50 mã dưới 15 giây; ghi `ingestion_task_state` cho từng mã; không dùng Dynamic Task Mapping 50 task |
| FR-ING-03 | Kéo OHLCV `1d` từ Binance (chính) và OKX (fallback / đối soát chéo) | M | P1 | Mã thiếu trên OKX (như `CAKE`, `RUNE`) tự nhận diện theo cột `fallback_exchange`, không fail batch |
| FR-ING-04 | Kéo On-chain Fundamentals từ **3 bulk endpoints DefiLlama** hằng ngày (`/protocols`, `/v2/chains`, `/overview/fees`) | M | P1 | Hoàn tất dưới 10 giây; không gọi `/protocol/{slug}` từng mã trong batch hằng ngày |
| FR-ING-05 | Script backfill lịch sử TVL một lần (`/protocol/{slug}`) chạy tuần tự (`concurrency=1`, `timeout=60s`, `gzip`), loại bỏ nhánh `tokens`/`tokensInUsd` | S | P1 | Không timeout; dung lượng sau lọc < 100 KB/giao thức (từ 80 MB gốc) |
| FR-ING-06 | Lọc cứng nến chưa đóng (`close_time < ingest_ts`) trước khi lưu và tăng `watermark` | M | P1 | Không có nến chưa chốt làm nhảy watermark |
| FR-ING-07 | Phát hiện **Silent Stale Symbol** (`max(close_time) < expected_bar_ts - grace`) | M | P1 | Gắn trạng thái `stale` trong `ingestion_task_state`, cảnh báo webhook, không chặn mã khác |
| FR-ING-08 | Validate schema bằng Pydantic dùng kiểu **`Decimal`** (không dùng `float`), bản ghi sai đẩy vào `_quarantine` | M | P1 | Không mất độ chính xác coin giá `0.0000xxxx`; bản ghi lỗi giữ lại kèm lý do |
| FR-ING-09 | Watermark theo `(symbol, dataset)` cập nhật bằng `GREATEST` sau khi ghi thành công; lookback `3h` (cho `1h`) và `5d` (cho `1d`) | M | P1 | Chạy lại hoặc gián đoạn nhiều giờ tự bù đủ không trùng |
| FR-ING-10 | Cô lập lỗi theo mã: 1 mã lỗi/rỗng/stale không làm hỏng 49 mã còn lại | M | P1 | 49 mã còn lại vẫn vào Lake và dbt bình thường |
| FR-ING-11 | Backfill theo khoảng ngày bằng cùng code path (`from`/`to`) | M | P1 | Chạy lại cho kết quả checksum y hệt |
| FR-ING-12 | WebSocket Producer kết nối cổng `443` gộp 50 stream `@kline_5m`, chỉ đẩy nến đóng (`x=true`) vào Kafka/Redpanda `raw.kline_5m` | S | P2 | Tự reconnect qua mốc 24h; consumer commit offset sau khi ghi; lỗi vào `dlq.kline_5m` |

### 5.2 Lưu trữ (FR-STO)

| ID | Yêu cầu | Ưu tiên | Phase | Tiêu chí chấp nhận |
|---|---|---|---|---|
| FR-STO-01 | Lưu Raw nguyên bản dạng `.jsonl.gz` kèm `body_sha256` và Bronze Parquet ZSTD partition theo `dt = date(bar_ts)` (không ghi theo ngày chạy máy, không partition theo `symbol`) | M | P1 | Replay được từ Raw; kéo bù vắt qua `00:00 UTC` vẫn rơi đúng thư mục `dt` của từng nến |
| FR-STO-02 | Lưu bản ghi sai schema ở `_quarantine` kèm `dt` và lý do | M | P1 | Dọn tự động sau 90 ngày |
| FR-STO-03 | Compaction cuối ngày gộp 24 file `1h` của ngày hôm trước thành 1 file Parquet ZSTD | M | P1 | Số dòng trước và sau compaction khớp tuyệt đối; ghi manifest |
| FR-STO-04 | Truy cập Lake qua biến `LAKE_URI` (`file://`, `s3://`, `gs://`) | M | P1 | Đổi từ local lên R2/GCS không sửa code ingest |
| FR-STO-05 | Tách biệt Serving khỏi file `.duckdb`: xuất Gold ra `gold_export/*.parquet` (atomic) và upsert bảng Serving Postgres | M | P1 | Dashboard không bao giờ mở file `.duckdb`, triệt tiêu lỗi `Database locked` |

### 5.3 Biến đổi dữ liệu (FR-TRF)

| ID | Yêu cầu | Ưu tiên | Phase | Tiêu chí chấp nhận |
|---|---|---|---|---|
| FR-TRF-01 | Silver: dedupe theo `(symbol, bar_ts)`, ép giá/volume sang `NUMERIC(28, 10)`, chuẩn hoá UTC | M | P1 | Không trùng khoá, không lệch thập phân |
| FR-TRF-02 | Model incremental **bắt buộc có Hive Partition Pruning động (`WHERE dt >= current_date - var('lookback_days', 2)`)** kèm lọc `_ingested_at` | M | P1 | Không quét toàn bộ lịch sử lake mỗi giờ; tự mở rộng `lookback_days` khi máy tắt > 2 ngày |
| FR-TRF-03 | Gộp đa phiên bản DefiLlama theo `parentProtocol` và ánh xạ qua seed `dim_asset_universe.csv` (`tvl_slug`, `fees_slug`, `chain_name`) | M | P1 | 100% mã nhóm `Layer1`, `DeFi`, `Layer2` có đủ TVL & Fees |
| FR-TRF-04 | Gold `fact_price_1h`, `fact_price_daily`, `feature_orderflow_1h` (Taker Buy, Avg Trade Size, Session Á–Âu–Mỹ), `asset_baseline_7d` | M | P1 | Tính theo `partition by symbol`, không rò rỉ giữa các mã |
| FR-TRF-05 | Gold `fact_protocol_fundamental`: TVL, Fees 30d, Revenue 30d, `fee_tvl_ann`, `ps_fees_ann` dùng macro `safe_ratio` (mẫu `<= 0` → `NULL`) | M | P1 | Không lỗi chia 0, không bịa giá trị cho nhóm không có TVL |
| FR-TRF-06 | `dim_asset` SCD2 (`snap_dim_asset`) theo dõi đổi mã (`MATIC → POL`), đổi trạng thái niêm yết, đổi ngành | M | P1 | Dữ liệu lịch sử vẫn liên kết đúng phiên bản tài sản |
| FR-TRF-07 | Time Spine (`dim_time_spine × dim_asset`) đánh dấu `is_missing`, giữ `NULL` ở Gold | M | P1 | Hiển thị rõ khoảng thiếu dữ liệu |
| FR-TRF-08 | `dbt` tests, freshness 24/7, unit tests macro, `contract: enforced` cho Gold | M | P1 | `dbt build --target ci` pass 100% trên fixtures |

### 5.4 Phân tích & Insight (FR-ANA)

| ID | Yêu cầu | Ưu tiên | Phase | Tiêu chí chấp nhận |
|---|---|---|---|---|
| FR-ANA-01 | `screener_score`: xếp hạng Percentile trong cùng ngành theo 6 nhân tố (Momentum, Taker Flow, Liquidity, Low Vol, Fees, Fee/TVL) | M | P1 | Lọc/sắp xếp theo ngành và trọng số |
| FR-ANA-02 | Xử lý `NULL` minh bạch: `data_completeness`, `RANKED` / `PARTIAL` / `NOT_RANKABLE` (chế độ Strict Fundamental) | M | P1 | Nhóm `Infra`/`Pay/Meme` không bị điền giả `0` |
| FR-ANA-03 | `insight_sector`: hiệu suất, TVL, Fees/Revenue 30d, Taker Buy trung bình, hiệu ứng phiên Á–Âu–Mỹ | M | P1 | Trả lời đủ câu hỏi ở Phụ lục B |
| FR-ANA-04 | `fact_sector_correlation`: tương quan 30d giữa 5 ngành + `beta_vs_btc_30d` & **Residual Return (Alpha riêng)** | M | P1 | Tách rõ sức mạnh nội tại khỏi BTC |
| FR-ANA-05 | **Live 5m Anomaly Radar:** phát hiện `VOL_BREAKOUT`, `STEALTH_ACCUM`, `VOL_SPIKE` (Iceberg Absorption), `SELL_CLIMAX` so với `asset_baseline_7d` | S | P2 | Cảnh báo xuất hiện trên Postgres & Telegram trong < 15 giây sau khi nến 5m đóng |

### 5.5 Điều phối, Chất lượng, Quan sát & Phục vụ (FR-ORC / FR-DQ / FR-OPS / FR-SRV)

| ID | Yêu cầu | Ưu tiên | Phase | Tiêu chí chấp nhận |
|---|---|---|---|---|
| FR-ORC-01 | `batch_hourly` chạy 1 task fetch đa luồng + 1 task `dbt build -s tag:hourly` | M | P1 | 1 vòng `1h` hoàn tất dưới 30 giây (mục tiêu < 20s) |
| FR-ORC-02 | `batch_daily` chạy Cosmos `DbtTaskGroup` (`LoadMode.DBT_MANIFEST`, `pool=dbt_duckdb=1`) | M | P1 | Retry được từng model Gold khi có sự cố |
| FR-ORC-03 | `watchdog` (1h) và `maintenance` (đêm: compaction, `airflow db clean`, `pg_dump`) | M | P1 | Vận hành ổn định 4–6 tháng không đầy đĩa |
| FR-DQ-01 | Đối soát chéo: `sum(vol 24 nến 1h)` vs `vol 1d` (`< 1%`) và `close Binance` vs `close OKX` (`< 1%`) | M | P1 | Singular tests chạy mỗi ngày trong `batch_daily` |
| FR-DQ-02 | Cổng Write–Audit–Publish: dbt test `error` chặn publish sang Serving | M | P1 | Dashboard không bao giờ hiện dữ liệu hỏng |
| FR-DQ-03 | Kiểm thử Idempotency tự động trong CI (chạy 2 lần so checksum) | M | P1 | PR không đạt checksum bị chặn merge |
| FR-OPS-01 | `pipeline_run_log` (kèm `symbols_stale`), log JSON có `run_id`/`tick_id`/`symbol`, cảnh báo webhook P1/P2/P3 | M | P1 | Truy vết được 1 mã từ API tới Gold |
| FR-SRV-01 | Dashboard 4 tab: *Market & Sector Insights*, *Live 5m Radar (P2)*, *Quantamental Screener*, *Data Quality & Pipeline Ops* | M | P1–P2 | Đọc hoàn toàn từ Serving/Parquet/BigQuery; hiển thị `as_of` và độ phủ |

---

## 6. Yêu cầu phi chức năng (NFR)

| Nhóm | ID | Yêu cầu | Mục tiêu (đã hiệu chỉnh theo kết quả Stress-Test) |
|---|---|---|---|
| Độ tin cậy | NFR-REL-01 | Idempotency mọi bước | Chạy 2 lần trên fixtures cho số dòng và checksum giống hệt |
| Độ tin cậy | NFR-REL-02 | Cô lập lỗi & chống chết ngầm | 1 mã lỗi/delist không ảnh hưởng 49 mã còn lại; `stale` phát hiện trong < 2h |
| Hiệu năng | NFR-PERF-01 | Thời gian 1 vòng `batch_hourly` | **p95 < 30 giây** (fetch 50 mã ~7s + dbt 1 task ~5s + export ~2s) |
| Hiệu năng | NFR-PERF-02 | Thời gian `batch_daily` (kèm Cosmos) | p95 < 5 phút |
| Hiệu năng | NFR-PERF-03 | Không khóa file `.duckdb` | 0 lỗi `Database locked` do dashboard đọc riêng từ Serving/Parquet |
| Hiệu năng | NFR-PERF-04 | Truy vấn dashboard | p95 < 2 giây |
| Chi phí | NFR-COST-01 | Chi phí dữ liệu & hạ tầng 4–6 tháng | P1–P2: \$0; P3: Cloud Data \$0 (Free Tier R2/BigQuery/Neon) + Oracle Free (\$0) hoặc VPS nhẹ |
| Di chuyển | NFR-PORT-01 | Local → Cloud không sửa logic | Đổi `LAKE_URI`, target dbt, biến môi trường |
| Bảo mật | NFR-SEC-01 | Không lộ secret, bind `127.0.0.1`, dashboard chỉ đọc | Quét secret trong CI (`gitleaks`), role Postgres `SELECT`-only cho UI |
| Tuân thủ | NFR-LEG-01 | Hợp lệ public portfolio | Dữ liệu public không key (Binance Vision, OKX Public, DefiLlama), ghi rõ nguồn & disclaimer |
| Bảo trì | NFR-MNT-01 | CI trên mỗi PR | `ruff`, `pytest`, `DagBag`, `dbt build` (DuckDB fixtures offline), kiểm thử idempotency |

---

## 7. Nhật ký quyết định và các phương án đã cân nhắc

| # | Chủ đề | Quyết định (v2.0) | Lý do chính (có số liệu kiểm chứng) | Phương án khác đã loại |
|---|---|---|---|---|
| 1 | Domain dữ liệu | **Crypto + DeFi (`Binance` + `OKX` + `DefiLlama`)** | 100% free, 0 API key, public dashboard hợp lệ, có cả Batch `1h`/`1d` lẫn WebSocket `5m` thật | Chứng khoán VN (`vnstock` 404 PyPI, BYOK, BCTC 1 nguồn key 30 ngày, ToS cấm chia sẻ); US Stocks (`SEC EDGAR` rất tốt cho BCTC nhưng không có free 5m/streaming chuẩn và cần key giá riêng) |
| 2 | Universe | **Curated 50 mã phân ngành rõ** | Tránh nhiễu stablecoin ẩn, wrapped token, cổ phiếu mã hóa, ký tự đặc biệt (`牛来USDT`) đã gặp khi test top 50 volume | Tự động lấy top 50 volume 24h |
| 3 | Tần suất Batch | **`1h` (Giá/Orderflow) + `1d` (DefiLlama)** | Đủ sâu để học incremental/watermark/compaction & insight phiên Á–Âu–Mỹ; 6 tháng chỉ < 150 MB Parquet | `1m` (13 triệu dòng, quá nhiễu); Airflow `5m` (288 run/ngày nặng scheduler); chỉ `1d` (ít cơ hội tối ưu incremental) |
| 4 | Fetch 50 mã trên Airflow | **1 task Python (`ThreadPoolExecutor`)** | Test thật mất **6,7 giây**; giữ cô lập lỗi qua `ingestion_task_state` | Dynamic Task Mapping 50 task Airflow (tốn 2–4 phút overhead fork process) |
| 5 | Cosmos & dbt | **1 task `dbt build` cho `1h`; Cosmos tách model chỉ cho `1d`** | Tránh 15–20 task nối đuôi tốn ~2 phút khởi động CLI mỗi giờ do DuckDB 1 writer | Chạy full Cosmos mỗi giờ hoặc mỗi 5 phút |
| 6 | DefiLlama Ingestion | **3 bulk API hằng ngày; `/protocol/{slug}` chỉ backfill 1 lần (`concurrency=1`)** | Test thật `/protocol/curve-dex` nặng **80,75 MB**, 5/20 mã timeout >25s khi gọi song song | Gọi `/protocol/{slug}` từng mã mỗi ngày |
| 7 | Chống khóa DuckDB | **Dashboard chỉ đọc `gold_export/*.parquet` hoặc Postgres/BigQuery** | Triệt tiêu xung đột khóa file `.duckdb` khi `batch_hourly` đang chạy | Streamlit mở thẳng file `.duckdb` |
| 8 | Kafka / Streaming | **Tách riêng ở Phase 2 cho đúng 1 insight (`Live 5m Anomaly Radar`)** | Dùng Kafka/Redpanda đúng bản chất streaming (WS `:443` → Topic → Detector ghép `asset_baseline_7d`) | Dùng Kafka làm claim-check kéo batch 50 mã (gượng ép) |
| 9 | Spark | **Không dùng** | Dữ liệu 6 tháng < 150 MB; DuckDB + Polars nhanh hơn và không tốn 2–4 GB RAM JVM | Nhồi Spark vào stack nhỏ (over-engineering) |
| 10 | Hosting 4–6 tháng | **VPS Singapore/EU/VN + R2/GCS + BigQuery + Looker/Streamlit Cloud** | Tránh IP Mỹ/GitHub Actions bị Binance chặn `HTTP 451/403`; dữ liệu nằm toàn bộ trên Cloud Managed | Chạy fetcher trên GitHub Actions US runner |

---

## Phụ lục B. Các câu hỏi phân tích mà sản phẩm phải trả lời được

1. Nhóm ngành nào đang tạo nhiều **phí & doanh thu giao thức** nhất trong 30 ngày so với mức biến động giá (phát hiện phân kỳ *Value vs Price*)?
2. Giao thức nào có **hiệu suất vốn (`Fee / TVL`)** cao nhất trong cùng nhóm ngành `DeFi` hoặc `Layer1`?
3. Sau khi trừ ảnh hưởng **BTC-beta**, mã và ngành nào đang có **Alpha dương** thực sự? Mã nào có tương quan gần `0` với BTC để phòng thủ?
4. Dòng tiền mua chủ động (**Taker Buy Ratio**) và kích thước lệnh trung bình (**Avg Trade Size**) đang tập trung ở mã nào và vào phiên nào (**Á / Âu / Mỹ**)?
5. *(Phase 2)* Trong 3 giờ gần nhất, mã nào vừa có nến `5m` **nổ volume ≥ 3x baseline 7 ngày** hoặc **gom ngầm (`STEALTH_ACCUM` / `Iceberg Absorption`)**?
6. Mã nào đang bị `STALE`, thiếu dữ liệu on-chain (`PARTIAL` / `NOT_RANKABLE`), và tỷ lệ pass của các bài test đối soát chéo (`1h` vs `1d`, `Binance` vs `OKX`) hiện ra sao?
