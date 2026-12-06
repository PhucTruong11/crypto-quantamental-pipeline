# Khảo sát API và chất lượng dữ liệu — 02/12/2026

## Kết luận

**Binance đủ dữ liệu để bắt đầu viết ingestion trong cửa sổ đã thử.** Mẫu gồm 50 mã với 8.400 nến giờ và 18.250 nến ngày, đủ khóa kỳ vọng, không trùng và không vi phạm OHLC/volume. Cả 300 ngày có đủ 24 nến giờ đều đối soát khớp với nến ngày.

**Kết quả tổng thể là `review_required`.** OKX có lịch sử TAO ngắn hơn cửa sổ yêu cầu, 11 cặp giá đóng cửa vượt ngưỡng 1%, và DefiLlama có mapping/metric thiếu. Đây là kết quả khảo sát nguồn, chưa phải nghiệm thu Phase 1A về ghi Bronze, watermark và chạy lại không trùng dữ liệu.

## Phạm vi và bằng chứng

- Script [probe_market_apis.py](../../scripts/probe_market_apis.py) dùng HTTPX đã pin, Python local, xử lý tuần tự với khoảng nghỉ 150 ms giữa các request.
- Đọc danh mục 50 mã từ [seed](../../dbt/seeds/dim_asset_universe.csv) và số lượng giờ/ngày, retry, timeout, threshold từ [pipeline.yaml](../../config/pipeline.yaml).
- Mẫu 5 mã BTC, ETH, SOL, AAVE, UNI chạy trước, sau đó mở rộng 50 mã.
- Binance dùng spot USDT. OKX kiểm tra `instType=SPOT`, trạng thái `live`, base/quote khớp seed trước khi so sánh.
- Mốc chốt nến là `2026-12-02T09:00:00Z`. Cửa sổ là nửa mở `[start, end)`.
- Nến giờ từ `2026-11-25T09:00:00Z` đến trước `2026-12-02T09:00:00Z`, 168 giờ/mã.
- Nến ngày từ `2025-12-02T00:00:00Z` đến trước `2026-12-02T00:00:00Z`, 365 ngày/mã.
- Lượt 50 mã nhận response từ `2026-12-02T09:32:17Z` đến `09:33:14Z`, khoảng 57 giây, tương ứng khoảng 16:32–16:33 tại Việt Nam/Thái Lan.
- Script chạy bằng Python trên host, tất cả đầu ra nằm riêng dưới `.local/api-quality/`. Kiểm tra cuối phiên thấy Docker Desktop đang mở nhưng `docker ps` không có container chạy; scheduler Airflow ở trạng thái `created`, `Running=false`.

Các thư mục bằng chứng cục bộ, được `.gitignore` loại khỏi Git:

```text
.local/api-quality/
  discovery/                    # Bốn response DefiLlama dùng kiểm tra schema ban đầu
  2026-12-02-smoke/              # Lượt 5 mã
  2026-12-02-universe/           # Lượt 50 mã
    run.json                    # Danh mục, config, cutoff, SHA-256 seed
    manifest.jsonl              # URL public, HTTP status, received_at, dung lượng, latency, checksum
    raw/<request-id>.json.gz    # Body response trước parse JSON
    report.json                # Số liệu theo từng mã/dataset, khoảng thiếu và ví dụ lỗi
    report.md                  # Bảng tổng hợp dễ đọc
    report-replay.json          # Kết quả đánh giá lại từ mẫu đã lưu
    report-replay.md
```

Định dạng mẫu Raw của probe là `.json.gz` chứa đúng body JSON mà HTTPX đã giải nén ở tầng HTTP. SHA-256 tính trên chính các byte này, chưa parse hoặc serialize lại. `Content-Encoding: gzip` của response và gzip lưu trên đĩa là hai lớp riêng. Đây là kho bằng chứng khảo sát, khác định dạng JSONL envelope/partition của Raw nghiệp vụ đang thiết kế.

## Kết quả HTTP

| Nguồn | Request | HTTP 200 | Latency trung bình | Latency lớn nhất |
|---|---:|---:|---:|---:|
| Binance | 101 | 101 | 131,86 ms | 1.234,82 ms |
| OKX | 95 | 95 | 130,98 ms | 349,93 ms |
| DefiLlama | 4 | 4 | 371,70 ms | 823,76 ms |
| Tổng | 200 | 200 | — | — |

Tổng body sau giải nén HTTP là **48.960.203 byte**, kho `raw/` nén gzip là **7.324.686 byte**. Cả 200 checksum đã đối chiếu lại thành công. Header Binance `X-MBX-USED-WEIGHT-1M` lớn nhất ghi nhận là **176**. Những số này mô tả lượt 50 mã, chưa cộng lượt smoke và discovery.

DefiLlama gọi ba đường dẫn, tổng cộng bốn request: `/protocols`, `/v2/chains`, `/overview/fees?dataType=dailyFees` và `/overview/fees?dataType=dailyRevenue`. Hai request overview đều bật `excludeTotalDataChart=true` và `excludeTotalDataChartBreakdown=true`.

## Nến và độ phủ

Khóa đánh giá là `(venue, instrument, interval, open_time_utc)`. Nến Binance có 12 trường, giá/volume được đọc bằng `Decimal`, kiểm tra OHLC, volume không âm, số trade nguyên không âm, taker volume trong tổng volume và close time đúng kỳ. OKX dùng `1Dutc`, `confirm=1`, volume base và quote USDT được phân biệt.

| Dataset | Mã có cấu hình | Nến hợp lệ duy nhất | Nến thiếu | Khóa trùng | Dòng sai |
|---|---:|---:|---:|---:|---:|
| Binance 1h | 50 | 8.400 / 8.400 | 0 | 0 | 0 |
| Binance 1d | 50 | 18.250 / 18.250 | 0 | 0 | 0 |
| OKX 1d | 47 | 16.945 / 17.155 | 210 | 0 | 0 |

CAKE, RUNE và FET có `okx_inst_id` trống trong seed, được ghi `not_configured`. Probe không gọi Bybit thay thế. Trong 47 mã OKX đã cấu hình, 46 mã có đủ 365 ngày. Độ phủ hiện tại này cần được phân biệt với số 44/50 của đợt spike lịch sử trong tài liệu thiết kế.

TAO-USDT có 155 nến ngày, bắt đầu ngày **30/06/2026**, độ phủ 42,47% so với toàn cửa sổ 365 ngày. Metadata OKX ghi `listTime=2026-06-30T11:00:00Z`, giao dịch liên tục từ `12:00:00Z`. Khoảng 210 ngày trước đó phù hợp với thời điểm niêm yết, chưa có bằng chứng là outage. Ngày đầu niêm yết cũng chỉ có một phần thời gian giao dịch, cần gắn thông tin này khi so sánh volume ngày.

Đề xuất ingestion dùng `available_from/listed_at` để phân biệt `not_yet_listed` với khoảng thiếu sau niêm yết. Giữ coverage so với toàn cửa sổ và coverage sau niêm yết thành hai chỉ tiêu, không điền nến giả.

## Đối soát giá giữa hai sàn

Công thức là `abs(binance_close - okx_close) / binance_close * 100`. Chỉ so spot USDT cùng open time ngày UTC đã đóng, ngưỡng review lấy từ config là **1%**. So sánh giá không đòi hỏi volume hai sàn bằng nhau.

| Mã | Số cặp vượt 1% | Chênh lớn nhất | Ngày có chênh lớn nhất |
|---|---:|---:|---|
| TRX | 2 | 2,7476% | 30/10/2026 |
| ZK | 1 | 4,5839% | 01/02/2026 |
| METIS | 8 | 1,6588% | 29/11/2026 |
| Tổng | 11 / 16.945 | — | — |

Ví dụ ZK ngày 01/02/2026 có close Binance `0.03076000`, OKX `0.02935`. Các ví dụ còn lại và 5 mức chênh lớn nhất từng mã được giữ trong `report.json`.

Nguyên nhân của các mức chênh này chưa được xác định. Có thể khảo sát tiếp thanh khoản, giao dịch cuối ngày, lịch ngừng giao dịch và bản sửa lịch sử trước khi kết luận nguồn nào sai. Giữ cả hai giá và cờ đối soát. Đề xuất Binance vẫn là nguồn chính, OKX là bằng chứng đối chiếu có phạm vi niêm yết rõ ràng, tránh tự thay dữ liệu chỉ vì một cặp lệch ngưỡng.

Đối soát nội bộ Binance thực hiện trên **300 ngày đầy đủ** trong mẫu giờ: open đầu kỳ, high lớn nhất, low nhỏ nhất, close cuối kỳ, tổng base volume và quote volume. Không có ngày lệch quá sai số tuyệt đối `1e-8`. Hai ngày ở biên cửa sổ giờ chỉ có một phần nến nên không được dùng cho phép kiểm này.

## DefiLlama và dữ liệu thiếu

Bulk API trả snapshot tại lúc nhận dữ liệu, không cung cấp lịch sử fundamentals point-in-time cho toàn bộ 365 ngày nến. `received_at` là thời điểm quan sát, chưa chứng minh thời điểm cập nhật từng giao thức. TVL, phí và doanh thu được giữ riêng theo USD, không cộng TVL chain với TVL protocol.

Mapping dùng `chain_name` khớp tên chain không phân biệt hoa/thường, hoặc `tvl_slug`/`fees_slug` khớp `slug`. Khi chưa có hàng cha trực tiếp thì nhóm con theo `parentProtocol=parent#<slug>`. Nếu đã có hàng cha, dùng hàng đó để tránh cộng thêm con hai lần. Metric được giữ `null` nếu bất kỳ con đã chọn nào thiếu metric; số 0 có thật vẫn được giữ là 0.

| Metric | Hợp lệ | Thiếu mapping | Có mapping nhưng thiếu metric | Chưa cấu hình |
|---|---:|---:|---:|---:|
| TVL | 31 | 2 | 6 | 11 |
| Fees 24h | 34 | 1 | 4 | 11 |
| Revenue 24h | 33 | 2 | 4 | 11 |

Trong 350 tổ hợp mã/metric gồm TVL và fees/revenue 24h, 7d, 30d: **234 hợp lệ**, **11 thiếu mapping**, **28 thiếu metric**, **77 chưa cấu hình**. `not_configured` chỉ mô tả seed, chưa tự động có nghĩa là metric không áp dụng về mặt nghiệp vụ.

| Case ghi nhận | Hướng xử lý đề xuất trước ingestion |
|---|---|
| DOT, ATOM không khớp chain TVL theo seed hiện tại | Kiểm tra định danh và phạm vi ecosystem/chain. Lưu mapping được xác minh, tránh đổi tên theo phỏng đoán. |
| ATOM không khớp fees/revenue | Giữ thiếu cùng lý do, xác minh source coverage trước khi tính screener. |
| METIS có fees nhưng không khớp revenue | Phân biệt source không hỗ trợ với mapping sai, không suy revenue từ fees. |
| AAVE có `aave-arc` trả null trong fees/revenue | Quy định rõ sản phẩm được tổng hợp. Có thể lưu `observed_partial_sum`, số con đủ/thiếu và cờ partial, giữ total đầy đủ là null khi chưa chốt chính sách. |
| UNI có TVL null tại `uniswap-auctions`, `uniswap-aggregator` | Xác định metric có áp dụng cho các sản phẩm này không trước khi loại khỏi nhóm TVL. |
| JUP, RAY, CAKE, GMX, ONDO có con thiếu TVL; JUP, DYDX, GMX có kỳ fees/revenue thiếu | Cần mapping sản phẩm theo từng metric, hỗ trợ null/partial và giữ danh sách thành phần để audit. |

Một chain/protocol mới được thêm vào API có thể làm thay đổi tập thành phần của tổng cha. Production cần version mapping hoặc lưu thành phần mỗi snapshot để giải thích biến động do phạm vi dữ liệu. Các tỷ lệ Fee/TVL hoặc screener phải xét completeness của cả tử và mẫu.

## Kiểm thử đã thực hiện

- **16 test probe offline** kiểm tra precision coin giá nhỏ, số không hữu hạn, giá không dương, OHLC sai, gap/duplicate, nến mở, OKX chưa xác nhận, phân trang không tiến, lỗi nghiệp vụ HTTP 200, schema sai, Retry-After, giới hạn weight, gộp cha/con, null/zero, checksum và replay.
- Lỗi so sánh `Decimal` trong bộ nhớ với chuỗi Decimal đã ghi JSON được tái hiện bằng test end-to-end rồi sửa tại bước so sánh report. Dữ liệu và số liệu báo cáo JSON gốc không thay đổi.
- Replay cả lượt 5 và 50 mã chỉ dùng file đã lưu, so khớp toàn bộ nội dung JSON report. Test end-to-end chặn việc tạo HTTP client khi replay.
- Đã kiểm lại SHA-256 toàn bộ 200 body của lượt 50 mã.
- Toàn suite local **25 test đạt**, bao gồm dbt smoke với DuckDB tạm. Ruff và compile Python đạt. PostgreSQL/Airflow/Docker integration chưa chạy lại trong bước này.

Replay này chứng minh đánh giá lại cùng mẫu cho cùng kết quả. Phép thử merge Bronze, durability/writer lock, crash recovery và watermark không vượt gap vẫn thuộc các slice tiếp theo của Phase 1A. Lịch sử TVL một lần qua `/protocol/{slug}` cũng chưa được thu thập trong bước bulk discovery này.

## Chạy lại và đọc code

Từ root repo, dùng Python trong môi trường đã cài `requirements-ci.txt`. Có thể thay `python` bằng `.local/ci-venv/Scripts/python.exe` trên máy hiện tại.

```powershell
# Smoke set từ config, tự chọn cutoff nến đóng hiện tại và tạo thư mục run mới
python -m scripts.probe_market_apis

# Toàn bộ universe, dùng đúng cutoff của báo cáo này
python -m scripts.probe_market_apis --all --as-of 2026-12-02T09:00:00Z

# Tự chọn vài mã trong seed
python -m scripts.probe_market_apis --symbols BTC,ETH,SOL

# Đánh giá lại mẫu đã lưu, không cần mạng hay Docker
python -m scripts.probe_market_apis --replay .local/api-quality/2026-12-02-universe

python -m pytest tests/unit/test_api_probe.py -q
python -m ruff check .
```

`--output` cho phép chọn một thư mục run mới và từ chối ghi vào đường dẫn đã tồn tại. Exit code 2 thể hiện có lỗi HTTP/parse, code 0 thể hiện thu thập hoàn tất; cần đọc thêm `assessment` để biết chất lượng có yêu cầu review. Probe chưa được nối vào quality gate tự động.

Đọc script theo thứ tự `Capture.get` → `fetch_candles` → `candle_profile` → `fundamental_profile` → `probe` → `main`. Các hàm đầu là thu thập/lưu bằng chứng, các hàm profile chỉ đánh giá, `main` chọn phạm vi và xuất báo cáo.

## Nguồn tham chiếu

- [Binance Spot market data](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market) mô tả klines, open time và giới hạn 1.000 nến/request.
- [OKX API](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history) mô tả history candles, `after` lấy dữ liệu cũ hơn, `1Dutc`, tối đa 300 nến và `confirm`.
- [DefiLlama Free API](https://api-docs.defillama.com/llms-free.txt) mô tả các endpoint TVL và phí/doanh thu công khai.
- [HTTPX 0.28.1](https://github.com/encode/httpx/blob/0.28.1/docs/quickstart.md) giải thích `response.content` đã tự giải nén gzip/deflate ở tầng HTTP.

Các con số khảo sát trong báo cáo lấy từ artifact cục bộ ngày 02/12/2026. Tài liệu API giải thích hợp đồng và cách gọi, không phải nguồn của kết quả khảo sát.

## 2026-12-02 — Bổ sung kết quả xử lý ngoại lệ

[Báo cáo follow-up](data-quality-followup-2026-12-02.md) ghi kết quả sửa mapping, phân loại coverage/null và lấy dữ liệu lại. Báo cáo baseline này giữ số đo trước xử lý. Với code report version 2, dùng `--reassess` để áp dụng policy mới lên archive version 1 trong thư mục mới; dùng `--replay` cho report version 2 để kiểm tra tính lặp lại.
