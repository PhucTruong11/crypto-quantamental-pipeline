# Nghiệm thu ingestion 50 mã — 2026-12-05

**Kết luận: lớp ingestion local đạt bộ kiểm chứng của lượt này; chất lượng nguồn vẫn `review_required`.** Đủ 50 mã được xử lý, không đồng nghĩa đủ 350 metric hay lịch sử TVL. Đây là lượt dữ liệu mới, tách biệt archive khảo sát ngày 02/12 và mẫu 10 mã ngày 03/12.

## Phạm vi và môi trường

- Binance 1h: `[2026-11-28T02:00:00Z, 2026-12-05T02:00:00Z)`, 168 nến/mã.
- Binance/OKX 1d: `[2025-12-05T00:00:00Z, 2026-12-05T00:00:00Z)`, 365 ngày trước điều chỉnh listing.
- DefiLlama: snapshot nhận ngày 05/12 UTC, TVL + fees/revenue 24h/7d/30d. Không phải chuỗi TVL lịch sử 365 ngày.
- Grain nến `(symbol, venue, interval, bar_ts)`; snapshot `(symbol, snapshot_dt)`. UTC, chỉ nến đóng; OKX `1Dutc`, `confirm=1`.
- Chạy CLI bằng `quant`, RAM 1.073.741.824 byte / 1 CPU / 256 PID, memory+swap bằng RAM, read-only root. Không có container nghiệm thu bị OOM.
- State dùng `crypto_quant_owner` non-superuser, identity guard xác nhận `crypto_quant_dev`; không dùng admin. Prefix chính `p1a50_`, replay `p1areplay_`; fault dùng prefix/lake riêng.
- Shared scheduler giữ `Running=false` toàn bộ quá trình; chỉ bật warehouse cần thiết, không thay paused/lịch DAG project khác.

## Kết quả dữ liệu

| Dataset | Mã có dữ liệu | Dòng | Duplicate | Sai partition |
|---|---:|---:|---:|---:|
| `binance_ohlcv_1d` | 50 | 18,250 | 0 | 0 |
| `binance_ohlcv_1h` | 50 | 8,400 | 0 | 0 |
| `defillama_daily` | 50 | 50 | 0 | 0 |
| `okx_ohlcv_1d` | 47 | 16,948 | 0 | 0 |

Tổng **43.598 nến và 50 snapshot**. 147 dataset nến đạt; OKX CAKE/RUNE/FET ghi `not_configured`, không tự bịa giá hoặc đổi venue. TAO có **158/158** ngày khả dụng, tách **207** ngày trước niêm yết; ngày đầu giao dịch một phần giữ trong metadata listing. 0 gap bất thường sau listing, 0 dòng quarantine ở lượt full.

Binance giờ → ngày kiểm **300 ngày đầy đủ**, 0 mismatch quá sai số tuyệt đối `1e-8`. Đối chiếu liên sàn **16.948 cặp ngày**, 11 vượt ngưỡng **1%**. Đây là đối soát spot USDT cùng mốc UTC, không tự kết luận sàn nào sai.

## Tính nguyên vẹn, watermark và phục hồi

| Phép thử | Kết quả |
|---|---|
| Raw gốc | 203/203 body SHA-256 hợp lệ, gồm 200 HTTP 200 + 3 HTTP 429; retry phục hồi, 0 HTTP/parse failure cuối cùng |
| Receipt API full | `2026-12-05T02:56:48.545571+00:00` → `2026-12-05T02:57:09.021988+00:00`; 48,243,160 byte sau HTTP decoding |
| Decimal | Arrow/DuckDB `DECIMAL(38,18)`; DuckDB đọc độc lập đối chiếu đúng **331.836 ô số nến + 243 metric non-null** với trường nguồn/metric JSON |
| Initial | 197 task `ok`, 3 `not_configured`, 0 error; 197 watermark thực PostgreSQL |
| Rerun cùng cutoff | 153 HTTP response, cùng row count/key/business hash của 4 dataset; watermark không đổi |
| Replay vào lake rỗng | 0 HTTP, 203 Raw checksum, cùng 4 business hash và toàn bộ 197 watermark như initial |
| Replay Raw cũ về lake sau rerun | 0 HTTP, hash và watermark giữ nguyên; receipt cũ không ghi đè mới |
| Lỗi trước Bronze | BTC 4h, watermark vẫn NULL, 0 dòng bền vững; retry được 4 dòng/0 duplicate |
| Lỗi sau Bronze trước commit | BTC 4h, 4 dòng đã bền vững nhưng watermark vẫn NULL; retry giữ 4 dòng/0 duplicate và mới commit watermark |
| File replace thất bại | Unit test xác nhận file trước đó nguyên vẹn và temp được dọn |
| Test code | 50 test local đạt, Ruff và compile đạt; không dùng API live trong CI |
| Review test | Đảo điều kiện receipt cũ bị regression test bắt; code được khôi phục và suite lại đạt 50/50. Gitleaks trên file thay đổi không phát hiện secret |

Rerun chỉ kiểm cửa sổ lookback mới nhất; có 1 outlier trong 282 cặp của cửa sổ này **không có nghĩa 10 outlier cũ đã hết**. Kết luận full window vẫn 11/16.948.

Checksum dưới đây là **business hash**, loại metadata `_...`, không phải hash bytes Parquet. Fetch lại có thể refresh receipt/run metadata. Correction thật từ nguồn được phép đổi business value/hash; replay Raw cũ không được hoàn tác correction mới.

| Dataset | SHA-256 nghiệp vụ (initial = rerun = replay = old replay) |
|---|---|
| `binance_ohlcv_1d` | `a419c4e8f16c87e403f541c3c107530b3477c435f884974c036490aa0371c8e5` |
| `binance_ohlcv_1h` | `14e545e9a1e393830340ed18ceb5636aa2d8cda1a625a2367c464c0d2e08d804` |
| `defillama_daily` | `b54544681596dc0f7107e424bb0aa9ba74f07254698108aad2f803ac5d3f8f84` |
| `okx_ohlcv_1d` | `dd87f5808dc8cd0b1d62413023234be72e25732434ddbd9de101faf71266f7b5` |

## Nghiệm thu từng mã

`O`: ok, `P`: partial (total NULL, giữ subtotal và thành phần thiếu), `S`: source_unavailable, `U`: toàn bộ thành phần thiếu, `N`: not_configured. Fees/Rev hiển thị lần lượt 24h/7d/30d. Mỗi mã có 1 snapshot; nến đều 0 duplicate/invalid/partition sai. OKX hiển thị số thực / số kỳ khả dụng sau listing.

| Mã | Ngành | Binance 1h | Binance 1d | OKX 1d | TVL | Fees | Rev | Giá lệch >1% |
|---|---|---:|---:|---|---|---|---|---:|
| AAVE | DeFi | 168 | 365 | 365/365 | O | P/P/P | P/P/P | 0 |
| ADA | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| APT | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| AR | Infra | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| ARB | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| ATOM | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| AVAX | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| BNB | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| BTC | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| CAKE | DeFi | 168 | 365 | N | P | O/O/O | O/O/O | 0 |
| COMP | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| CRV | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| DOGE | Pay/Meme | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| DOT | Layer1 | 168 | 365 | 365/365 | S | O/O/O | O/O/O | 0 |
| DYDX | DeFi | 168 | 365 | 365/365 | O | P/P/P | P/P/P | 0 |
| ENA | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| ETH | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| FET | Infra | 168 | 365 | N | N | N/N/N | N/N/N | 0 |
| FIL | Infra | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| GMX | DeFi | 168 | 365 | 365/365 | P | P/P/P | P/P/P | 0 |
| GRT | Infra | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| HBAR | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| IMX | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| INJ | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| JUP | DeFi | 168 | 365 | 365/365 | P | P/O/O | P/O/O | 0 |
| LDO | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| LINK | Infra | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| LTC | Pay/Meme | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| METIS | Layer2 | 168 | 365 | 365/365 | O | O/O/O | S/S/S | 8 |
| NEAR | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| ONDO | DeFi | 168 | 365 | 365/365 | U | O/O/O | O/O/O | 0 |
| OP | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| PENDLE | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| PEPE | Pay/Meme | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| POL | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| RAY | DeFi | 168 | 365 | 365/365 | P | O/O/O | O/O/O | 0 |
| RENDER | Infra | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| RUNE | DeFi | 168 | 365 | N | O | O/O/O | O/O/O | 0 |
| SEI | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| SOL | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| STRK | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| STX | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| SUI | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| SUSHI | DeFi | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 0 |
| TAO | Infra | 168 | 365 | 158/158 | N | N/N/N | N/N/N | 0 |
| TRX | Layer1 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 2 |
| UNI | DeFi | 168 | 365 | 365/365 | P | O/O/O | O/O/O | 0 |
| WIF | Pay/Meme | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| XRP | Pay/Meme | 168 | 365 | 365/365 | N | N/N/N | N/N/N | 0 |
| ZK | Layer2 | 168 | 365 | 365/365 | O | O/O/O | O/O/O | 1 |

## Các case nguồn còn mở

350 metric gồm **243 ok / 25 partial / 4 source_unavailable / 1 unavailable / 77 not_configured**. So với baseline ngày 02/12, số ok tăng 241 → 243 và partial giảm 27 → 25, nhưng snapshot khác ngày nên không quy toàn bộ thay đổi cho code.

| Case | Hiện trạng và cách giữ dữ liệu |
|---|---|
| TAO | Đủ 158/158 ngày từ listing; 207 ngày trước listing không coi là lỗi. Không tạo nến giả cho thời gian trước giao dịch |
| DOT TVL | Không có hàng relay-chain exact trong snapshot; `source_unavailable`, không cộng parachain thay thế |
| METIS revenue | 3 kỳ không có hàng nguồn được map; giữ NULL/annotation, ưu tiên dữ liệu thật nếu API bổ sung |
| ONDO TVL | Các thành phần map toàn NULL; `unavailable`, không suy ra TVL=0 |
| AAVE, DYDX, GMX | Fees/revenue mỗi mã thiếu 6 metric tổng; GMX còn TVL partial |
| CAKE, UNI, RAY | TVL partial; subtotal không được dùng như total |
| JUP | TVL, fees 24h và revenue 24h partial; 7d/30d đầy đủ trong snapshot này |
| 11 mã không cấu hình fundamentals | AR, DOGE, FET, GRT, LINK, LTC, PEPE, RENDER, TAO, WIF, XRP: 77 metric `not_configured`; không xem là API outage |
| Market cap / flag | Giữ metadata mcap, wrongLiquidity/misrepresentedTokens nếu nguồn có; chưa có market cap asset-level đầy đủ hay policy tự loại dựa trên flag |

### 11 chênh giá ngày cần review

Giữ Binance primary và cả hai giá nguồn. Chênh lệch = `abs(Binance close - OKX close) / Binance close * 100`; chỉ làm tròn cột % để trình bày. Điều tra 02/12 từng tái hiện cùng 11 case bằng nến giờ; lượt này đo lại daily, chưa lặp lại điều tra nến giờ riêng cho cả 11.

| Mã | Ngày UTC | Binance close | OKX close | Chênh % |
|---|---|---:|---:|---:|
| METIS | 2026-01-06 | 5.67000000 | 5.753 | 1.4638 |
| METIS | 2026-07-05 | 2.84000000 | 2.883 | 1.5141 |
| METIS | 2026-07-09 | 2.73000000 | 2.758 | 1.0256 |
| METIS | 2026-08-30 | 2.64000000 | 2.672 | 1.2121 |
| METIS | 2026-09-06 | 3.60000000 | 3.647 | 1.3056 |
| METIS | 2026-09-07 | 3.11000000 | 3.153 | 1.3826 |
| METIS | 2026-09-11 | 2.88000000 | 2.848 | 1.1111 |
| METIS | 2026-11-29 | 2.11000000 | 2.075 | 1.6588 |
| TRX | 2026-10-29 | 0.35240000 | 0.3605 | 2.2985 |
| TRX | 2026-10-30 | 0.32720000 | 0.33619 | 2.7476 |
| ZK | 2026-02-01 | 0.03076000 | 0.02935 | 4.5839 |

## Evidence và cách kiểm lại

- Run full `20261205T025645-45d3cea6ac`, host lake `.local/phase1a/2026-12-05/lake/`; archive `.runs/20261205T025645-45d3cea6ac/` có context/manifest/source-report và response gốc.
- `lake/acceptance/{initial,rerun,old-replay}.json`, `replay/acceptance/replay.json`, `acceptance-summary.json`; raw payload/credentials không đưa vào Git.
- Hai lake `fault-before-bronze/`, `fault-before-commit/` giữ report failed và recovery, dùng các prefix state riêng.
- Image initial/rerun/replay: `sha256:56f838640c661960d96ef0a80aa759cc808cb3a43b62d45aca0ecf563fc72c25`. Image sau bổ sung guard stale, dùng old replay/fault/recovery: `sha256:a2f651a09b86bbd9ec6ef426e8d809818216a042370c053e5c7ed7134e0485ec`.
- Initial container chạy `02:56:44Z–02:58:12Z` (~89s), rerun ~54s, empty replay ~65s; tất cả 1 GiB/1 CPU và exit 0. Hai container fault chủ đích exit khác 0. Không có benchmark p95 hay đo peak RSS cho lượt này.
- [verify_phase1a.py](../../scripts/verify_phase1a.py) đối chiếu độc lập DuckDB + PostgreSQL. [Runbook](../docker-local.md#ingestion-phase-1a) có lệnh kiểm lại evidence.

## Ranh giới nghiệm thu

Đạt CLI ingestion nến/snapshot cho toàn danh mục trong cửa sổ trên, rerun/replay, watermark và hai điểm lỗi kiểm soát. Atomic từng partition + task/watermark; chưa phải transaction toàn lake hoặc hard power-loss/khôi phục từ backup. File `.lake-id` và state phải được lưu/khôi phục cùng nhau.

Chưa triển khai TVL history, Silver/Gold nghiệp vụ, Serving publish, DAG tự động, cloud writer hay xác minh kinh tế nguyên nhân lệch giá. Không dùng fundamentals thiếu/mcap rời rạc để tính screener đầy đủ. Docker hiện chỉ cần warehouse; scheduler chung tiếp tục tắt.
