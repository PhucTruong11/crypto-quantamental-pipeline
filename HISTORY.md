# HISTORY — Triển khai và chất lượng dữ liệu

Nhật ký triển khai Crypto & DeFi Quantamental Lakehouse, gồm thay đổi đã làm, phạm vi dữ liệu đã thử, kết quả đo và công việc còn mở. Các mục mới được thêm ở đầu phần lịch sử, giữ nguyên kết quả cũ để đối chiếu giữa các lần chạy.

Ngày ghi theo `YYYY-MM-DD`. Cửa sổ dữ liệu và timestamp API dùng UTC, khoảng thời gian theo quy ước `[start, end)`. Giờ làm việc local dùng UTC+07:00.

## Quy tắc ghi nhận

- Phân biệt **đã triển khai**, **đã kiểm chứng**, **cần review** và **chưa thực hiện**. HTTP 200 hoặc test hạ tầng đạt chưa đủ để kết luận dữ liệu nghiệp vụ đạt.
- Mỗi lần chạy ghi nguồn, danh mục, grain/key, cửa sổ, môi trường, số dòng/khóa, độ phủ, lỗi, kiểm thử và đường dẫn bằng chứng.
- Ghi kết quả trước/sau khi sửa lỗi hoặc chạy lại. Nếu sửa kết luận cũ, thêm mục đính chính có ngày và lý do.
- Chỉ ghi số đo thực tế. Kết quả lịch sử không đại diện cho trạng thái hiện tại của API, Docker hay scheduler.
- Giữ credentials và payload đầy đủ ngoài Git. Artifact dưới `.local/` chỉ có trên máy đã chạy; báo cáo diễn giải trong `docs/` có thể theo dõi bằng Git.

## 2026-12-04 — Dọn phạm vi và cấu trúc tài liệu

- Đổi ba file mang tên domain cũ thành `docs/architecture.md`, `docs/requirements.md`, `docs/deployment.md`; cập nhật mục lục và liên kết tương đối để đọc trên GitHub hoặc máy khác.
- Bỏ phần so sánh chứng khoán và lựa chọn công nghệ/dataset ngoài phạm vi hiện tại; giữ roadmap model quantamental, radar Phase 2 và cloud Phase 3 dưới trạng thái dự kiến.
- Thay template tự dựng Airflow/PostgreSQL riêng bằng tham chiếu tới runbook/config đang dùng. Maintenance Crypto chỉ xử lý dữ liệu project; quản trị metadata và service lifecycle vẫn thuộc shared platform.
- Giữ nguyên các báo cáo chất lượng, số đo lịch sử, tiêu chí dữ liệu chưa đạt và artifact ngoài Git. Lần dọn tài liệu không gọi API, chạy ingestion hoặc thay hạ tầng/lịch DAG.

## 2026-12-04 — Kiểm tra offline bộ mẫu 10 mã trước khi duyệt mở rộng

**Giữ kết luận `review_required`; chưa kéo 50 mã.** [Báo cáo chi tiết](docs/api-review-10-2026-12-04.md) đối chiếu với ingestion design, implementation plan và requirements. Kiểm tra ngày 04/12 trên archive nhận ngày 03/12, không phải snapshot API mới.

- Bật Docker Desktop; scheduler chung trước/sau là `created`, `Running=false`. Không bật shared services hay đổi trạng thái paused của DAG. Effective Compose và audit resource platform đạt; pool/SQL không được kiểm trực tiếp khi metadata/warehouse tắt.
- Chạy lại trong runtime Docker, network `none`, không cấp credentials warehouse, archive mount chỉ đọc; container kết thúc exit code 0. **46/46 checksum đúng**, replay khớp report gốc, **8 CSV** khớp trường nguồn/metric/provenance; **28 test liên quan đạt**.
- Xác nhận lại **8.771 nến**, 0 duplicate/invalid, TAO 156/156 ngày khả dụng và 60 ngày rollup Binance không mismatch. Replay report không chứng minh idempotency của Bronze/state.
- Còn 11 cặp ngày lệch giá >1%, AAVE fees/revenue partial 6 metric, UNI TVL partial, METIS revenue source unavailable 3 metric, TAO/PEPE chưa cấu hình 14 metric. Tổng vẫn 46 ok / 7 partial / 3 source unavailable / 14 not configured.
- Phát hiện cần chốt schema: OKX có giá scale 10 và volume scale 11; **117 ô OHLC** và **394 ô quote volume** có chữ số khác 0 vượt scale 9 trong implementation plan. Raw/CSV giữ nguyên; chưa sửa schema hoặc làm tròn.
- Chưa có market cap đầy đủ theo asset; metadata nguồn AAVE/UNI có flag cần xác minh ý nghĩa trước khi dùng vào policy. Yêu cầu coverage 100% và phần Stablecoins trong requirements cần đối chiếu lại phạm vi.
- Bằng chứng mới ở `.local/api-quality/2026-12-04-ten-review/`. Chưa thực hiện TVL history, Raw/Bronze nghiệp vụ, PostgreSQL watermark, merge lookback hoặc crash recovery; vẫn chờ duyệt trước mở rộng 50.
- Sau khi người dùng chấp nhận báo cáo, dọn cấu trúc test: gộp hai file follow-up `test_source_quality.py` và `test_price_investigation.py` vào `test_api_probe.py`, giữ nguyên mọi assertion; xóa placeholder `test_slice2_common.py` đang trống. Các kiểm tra regression vẫn chạy trong CI, không xóa chỉ vì từng đạt.

## 2026-12-03 — Lấy mẫu 10 mã trong Docker, chờ duyệt mở rộng

**Đã lấy dữ liệu thật đúng 10 mã; chưa có xác nhận chạy 50 mã cho lượt này.** Kết quả tổng thể `review_required` do các chênh giá và giới hạn fundamentals được giữ rõ trong báo cáo.

### Phạm vi được yêu cầu

- Danh mục: **BTC, ETH, ATOM, TRX, AAVE, UNI, ZK, METIS, TAO, PEPE**, phủ 5 ngành và các case chất lượng đã xử lý.
- Binance `1h`: `[2026-11-26T10:00:00Z, 2026-12-03T10:00:00Z)`, 168 giờ/mã.
- Binance/OKX `1d`: `[2025-12-03T00:00:00Z, 2026-12-03T00:00:00Z)`, 365 ngày/mã trước điều chỉnh ngày niêm yết.
- DefiLlama dùng bốn request bulk theo thiết kế. Raw giữ response bulk đầy đủ; phần tổng hợp và CSV review chỉ chọn thành phần của 10 mã nêu trên.
- Việc mở rộng sang 50 mã cần người dùng xem bộ mẫu và xác nhận trước, không tự suy từ kết quả test.

### Môi trường và dữ liệu thực

- Bật Docker Desktop, xác nhận scheduler chung `Running=false` trước khi chạy. Các shared service khác không được bật cho lượt API này.
- Container `crypto-quant-api-review-10-20261203`, image `sha256:135e5dd74d68c97b7bae2e7d0725b978dfeed38fb0f00b2511e65640f2ea1fa7`, chạy bằng user `quant`.
- Caps thực tế đã đối chiếu: RAM **1.073.741.824 byte**, memory+swap cùng giá trị, **1.000.000.000 nanoCPU**, **256 PID**, network `laplaptech-lab`.
- Trong image đã import và kiểm phiên bản Python 3.13.17, HTTPX 0.28.1, Pydantic 2.14.4, PyYAML 6.0.3, PyArrow 25.0.1, DuckDB 2.0.0, dbt-core 1.12.6.
- Thu thập API trong Docker; xuất CSV và replay offline bằng Python trên host. Code/config/seed được mount đọc, đầu ra có bind mount riêng; không cấp credentials warehouse cho container này.
- Nhận response từ **2026-12-03T10:27:49Z đến 10:28:07Z**. **46/46 HTTP 200**, tổng body sau giải nén HTTP **42.875.142 byte**, 0 lỗi HTTP/parse.

| Dataset | Dòng hợp lệ | Khóa trùng | Dòng sai | Khoảng thiếu |
|---|---:|---:|---:|---|
| Binance 1h | 1.680 | 0 | 0 | 0 |
| Binance 1d | 3.650 | 0 | 0 | 0 |
| OKX 1d | 3.441 | 0 | 0 | 209 ngày TAO trước niêm yết; 0 gap bất thường sau niêm yết |

Tổng **8.771 nến** của 30 dataset đạt kiểm tra. TAO có **156/156 nến từ ngày niêm yết**, coverage khả dụng **100%**. Đối soát Binance giờ/ngày trên **60 ngày đầy đủ** không có mismatch quá `1e-8`.

Có **11/3.441 cặp giá vượt 1%**: TRX 2, ZK 1, METIS 8. Giữ giá hai sàn và cờ review. 70 metric DefiLlama gồm **46 ok, 7 partial, 3 source unavailable, 14 not configured**; phần total thiếu được giữ null.

### Bộ mẫu để duyệt

Thư mục cục bộ `.local/api-quality/2026-12-03-ten-docker/capture/`, giữ ngoài Git, có `run.json`, `manifest.jsonl`, `raw/`, `report.*`, `report-replay.*` và `review/`.

| File CSV trong `review/` | Dòng | Thông tin giữ lại |
|---|---:|---|
| `binance_1h.csv` | 1.680 | Toàn bộ 12 trường nguồn, gồm trade count, taker buy base/quote, cùng UTC và provenance |
| `binance_1d.csv` | 3.650 | Toàn bộ 12 trường nguồn, cùng UTC và provenance |
| `okx_1d.csv` | 3.441 | Toàn bộ 9 trường nguồn, gồm vol/volCcy/volCcyQuote/confirm, cùng provenance |
| `defillama_metrics.csv` | 70 | Total, subtotal, trạng thái, completeness, thành phần thiếu và provenance |
| `defillama_protocols.csv` | 13 | Các thành phần TVL khớp selector, giữ mọi trường nguồn có trong response, gồm mcap/category/chains/parentProtocol |
| `defillama_chains.csv` | 6 | Hàng chain khớp selector, giữ mọi trường nguồn |
| `defillama_fees.csv` | 14 | Thành phần fees, các kỳ 24h/7d/30d và mọi trường nguồn |
| `defillama_revenue.csv` | 13 | Thành phần revenue, các kỳ 24h/7d/30d và mọi trường nguồn |

[export_api_review.py](scripts/export_api_review.py) đọc archive, xác minh SHA-256, lọc đúng danh mục/cửa sổ và xuất bảng để kiểm tra thủ công. Giá/volume giữ các chữ số từ response. Không cộng mcap các phiên bản thành market cap mới. Bảng review không thay thế Bronze hoặc Serving.

### Kiểm chứng

- **37 test local đạt**, Ruff và compile đạt. Hai test export bao phủ Decimal/orderflow, scope thành phần bulk, null/zero, provenance, checksum lỗi và từ chối ghi đè.
- **46/46 checksum hợp lệ**; replay offline khớp report gốc.
- Đọc lại ba CSV nến, xác minh tập mã đúng 10 mã, khóa nghiệp vụ không trùng và các cột trade count/taker buy có đầy đủ.
- Raw baseline cũ được giữ nguyên. Lượt này chưa kiểm chứng Bronze merge, PostgreSQL watermark, backfill TVL lịch sử hoặc crash recovery.

## 2026-12-02 — Xử lý TAO, lệch giá hai sàn và DefiLlama

**Đã triển khai và kiểm thử lại logic xử lý ngoại lệ. Dữ liệu tổng thể vẫn `review_required`.** [Báo cáo follow-up](docs/data-quality-followup-2026-12-02.md) giữ số đo trước/sau và hướng dẫn chạy lại.

### Thay đổi

- TAO dùng ngày niêm yết từ metadata OKX để tách 210 ngày trước niêm yết khỏi gap bất thường. Giữ coverage toàn cửa sổ 42,47%; bổ sung coverage sau niêm yết 155/155 nến, **100%**, không có gap bất thường.
- Sửa mapping ATOM sang `cosmoshub` cho chain TVL và fees/revenue, dựa trên identity hàng nguồn. Từ 0/7 lên **7/7 metric có tổng đầy đủ**.
- Metric DefiLlama có phần thiếu giữ total null, xuất `observed_partial_sum`, thành phần thiếu, coverage và `is_complete`. Toàn bộ con null giữ trạng thái `unavailable`.
- Ghi annotation có selector/ngày review cho DOT TVL và METIS revenue trong `config/source_quality.yaml`. Hàng nguồn xuất hiện trở lại có ưu tiên; lỗi HTTP/parse được phân biệt thành `source_error`.
- Thêm script kiểm tra lại 11 case giá bằng nến ngày và giờ của từng sàn. Giữ threshold 1%, Binance primary, giá hai sàn và cờ review; không tự chuyển nguồn vì giá chênh.
- Thêm `--reassess` tạo báo cáo mới từ Raw cũ bằng policy/seed hiện tại. Report cũ được giữ để đối chiếu.

### Phạm vi và kết quả mới

Giữ cùng cửa sổ baseline: 168 giờ từ `2026-11-25T09:00:00Z` đến trước `2026-12-02T09:00:00Z`; 365 ngày từ `2025-12-02T00:00:00Z` đến trước `2026-12-02T00:00:00Z`. Chạy Python trên host, lake khảo sát riêng. Kiểm tra cả trước và sau lượt chạy xác nhận scheduler chung ở trạng thái `created`, `Running=false`.

| Phép đo | Kết quả |
|---|---|
| Thu thập lại 50 mã | 200/200 HTTP 200, nhận response `09:56:52Z`–`09:57:48Z` |
| Binance 1h / 1d | Đủ 8.400 / 18.250 nến, 0 duplicate, 0 invalid |
| OKX 1d | 16.945 nến, 0 duplicate, 0 invalid, 0 gap bất thường sau niêm yết |
| Dataset nến | 147 đạt, 3 OKX chưa cấu hình |
| Audit 11 ngày lệch giá | 44/44 HTTP 200, nhận response `09:56:22Z`–`09:56:33Z` |
| Chênh giá tái hiện | 11/11; 0/22 giá close thay đổi so với baseline |
| Tổng hợp giờ → ngày của từng sàn | 22/22 khớp OHLC/base volume/quote volume trong sai số `1e-8` |
| Tổng hợp giờ → ngày Binance trong mẫu 168h | 300 ngày đầy đủ, 0 mismatch |
| Checksum | 200 body mới và 44 body audit hợp lệ |
| Kiểm thử | 35 test local đạt, Ruff/compile đạt, replay offline khớp report |

Trạng thái 350 metric DefiLlama từ **234 ok / 11 thiếu mapping / 28 thiếu metric / 77 chưa cấu hình** sang **241 ok / 4 source unavailable / 27 partial / 1 unavailable / 77 chưa cấu hình**. Không còn selector chưa được phân loại trong mẫu này, nhưng 32 metric có giới hạn nguồn/thiếu thành phần vẫn được giữ null ở trường total.

### Disposition các case

| ID | Kết quả xử lý | Phần tiếp tục theo dõi |
|---|---|---|
| DQ-001 | Đã xử lý coverage theo niêm yết TAO | Ngày giao dịch đầu là ngày một phần, cần giữ cờ khi phân tích volume |
| DQ-002 | Đã tái hiện và bổ sung policy giữ giá/cảnh báo | Nguyên nhân kinh tế của 11 chênh lệch chưa xác định; chưa kết luận sàn sai |
| DQ-003 | ATOM đã sửa mapping; DOT TVL vắng hàng nguồn đã được phân loại | Theo dõi khả năng cung cấp dữ liệu DOT, không cộng parachain thay thế |
| DQ-004 | METIS revenue được phân loại source unavailable có lý do | Tự ưu tiên hàng thật nếu API bổ sung |
| DQ-005 | Đã xử lý null/partial bằng metadata completeness và subtotal | Quyết định phạm vi kinh tế sản phẩm, metric chưa đủ vẫn null; ONDO TVL hiện toàn con null |
| DQ-006 | Giữ nguyên CAKE/RUNE/FET chưa cấu hình OKX | Chưa bổ sung instrument hoặc nguồn fallback trong lần này |

Artifact mới tại `.local/api-quality/2026-12-02-quality-v2/` và `.local/api-quality/2026-12-02-price-audit/`. Kiểm thử Bronze/watermark/commit recovery vẫn thuộc Phase 1A, chưa được phép suy từ replay report.

## 2026-12-02 — Thu thập mẫu API và đánh giá chất lượng

**Kết quả tổng thể: `review_required`.** Binance đủ nến trong cửa sổ thử; OKX và DefiLlama có ngoại lệ cần xử lý trước nghiệm thu ingestion.

### Đã triển khai

- Tạo [script probe API](scripts/probe_market_apis.py) lấy Binance spot OHLCV/orderflow `1h`, `1d`, OKX spot `1Dutc` và DefiLlama bulk TVL/fees/revenue.
- Đọc [config](config/pipeline.yaml) và [seed 50 mã](dbt/seeds/dim_asset_universe.csv), chạy smoke 5 mã BTC, ETH, SOL, AAVE, UNI trước khi mở rộng 50 mã.
- Lưu body API trước parse dưới `.json.gz`, metadata từng request và SHA-256 trên body đã giải nén ở tầng HTTP.
- Kiểm Decimal, OHLC, volume/trade count/taker volume, UTC, nến đóng, khóa trùng, khoảng thiếu và đối soát giá hai sàn.
- Thêm replay offline để đánh giá lại cùng bộ response, xuất báo cáo JSON/Markdown và [16 test probe](tests/unit/test_api_probe.py).

Đây là script khảo sát nguồn. Raw JSONL nghiệp vụ, Bronze Parquet và state PostgreSQL trong [kế hoạch Phase 1A](docs/phase-1a-implementation-plan.md) chưa được nghiệm thu bởi lần chạy này.

### Phạm vi đo

| Thuộc tính | Giá trị đã ghi nhận |
|---|---|
| Môi trường thực thi | Python trên host Windows, HTTPX 0.28.1, request tuần tự, nghỉ 150 ms giữa các request |
| Danh mục | 50 mã active trong seed; 47 mã có `okx_inst_id` |
| Khóa nến | `(venue, instrument, interval, open_time_utc)` |
| Nến giờ | `2026-11-25T09:00:00Z` → trước `2026-12-02T09:00:00Z`, 168 giờ/mã |
| Nến ngày | `2025-12-02T00:00:00Z` → trước `2026-12-02T00:00:00Z`, 365 ngày/mã |
| Thời điểm nhận response, lượt 50 mã | `2026-12-02T09:32:17Z` → `09:33:14Z`, khoảng 57 giây |
| Snapshot DefiLlama | Quan sát tại lúc thu thập; không phải lịch sử fundamentals point-in-time 365 ngày |
| SHA-256 seed | `08619ab688d448cb1072f4fe79a16c604c169aecab874f6fbc1efd25fe198675` |

Người dùng thông báo đã bật Docker lại ngày 2026-12-02 khi yêu cầu lập nhật ký. Đây là thông tin do người dùng cung cấp, chưa có kiểm tra container/scheduler mới trong lần tạo file này. Chính sách vận hành vẫn là giữ scheduler chung tắt khi thử ingestion để bảo vệ các project dùng chung.

### Đo HTTP và lưu trữ

| Nguồn | Request | HTTP 200 | Latency trung bình | Latency lớn nhất |
|---|---:|---:|---:|---:|
| Binance | 101 | 101 | 131,86 ms | 1.234,82 ms |
| OKX | 95 | 95 | 130,98 ms | 349,93 ms |
| DefiLlama | 4 | 4 | 371,70 ms | 823,76 ms |
| Tổng | 200 | 200 | — | — |

Tổng body sau giải nén HTTP **48.960.203 byte**, file Raw nén gzip **7.324.686 byte**, **200/200 checksum hợp lệ**. Binance used-weight lớn nhất quan sát được là **176**. Số đo chỉ tính lượt 50 mã, chưa cộng smoke và discovery.

### Đo chất lượng nến

| Dataset | Nến kỳ vọng trong phạm vi cấu hình | Nến hợp lệ duy nhất | Thiếu | Khóa trùng | Dòng sai |
|---|---:|---:|---:|---:|---:|
| Binance 1h — 50 mã | 8.400 | 8.400 | 0 | 0 | 0 |
| Binance 1d — 50 mã | 18.250 | 18.250 | 0 | 0 | 0 |
| OKX 1d — 47 mã | 17.155 | 16.945 | 210 | 0 | 0 |

- CAKE, RUNE, FET chưa cấu hình instrument OKX trong seed, được ghi `not_configured` và nằm ngoài mẫu 47 mã.
- TAO có 155/365 nến ngày, độ phủ **42,47%**. Ngày đầu có dữ liệu là 2026-06-30, cùng ngày niêm yết theo metadata OKX. Khoảng 210 ngày trước đó cần phân loại theo khả năng cung cấp lịch sử, chưa có bằng chứng là outage.
- Đối soát Binance 24 nến giờ với nến ngày trên **300 ngày đầy đủ** không có chênh OHLC/base volume/quote volume vượt sai số tuyệt đối `1e-8`.
- Khóa trùng bằng 0 là kết quả trên dữ liệu đầu vào của probe, chưa chứng minh merge Bronze hoặc rerun ingestion idempotent.

### Đối soát Binance–OKX

Chỉ so giá đóng cửa spot USDT cùng ngày UTC đã đóng. Chênh lệch tính bằng `abs(binance_close - okx_close) / binance_close * 100`, ngưỡng review **1%**.

| Mã | Số cặp vượt ngưỡng | Chênh lớn nhất | Ngày có chênh lớn nhất |
|---|---:|---:|---|
| TRX | 2 | 2,7476% | 2026-10-30 |
| ZK | 1 | 4,5839% | 2026-02-01 |
| METIS | 8 | 1,6588% | 2026-11-29 |
| Tổng | 11 / 16.945 cặp | — | — |

Nguyên nhân chưa xác định. Giữ giá từng sàn và cờ đối soát để khảo sát tiếp, chưa tự thay dữ liệu hoặc tăng ngưỡng để loại cảnh báo.

### Đo chất lượng fundamentals

| Metric | Hợp lệ | Thiếu mapping | Thiếu metric trong nhóm đã map | Chưa cấu hình |
|---|---:|---:|---:|---:|
| TVL | 31 | 2 | 6 | 11 |
| Fees 24h | 34 | 1 | 4 | 11 |
| Revenue 24h | 33 | 2 | 4 | 11 |

Tổng 350 tổ hợp mã/metric, gồm TVL và fees/revenue 24h, 7d, 30d: **234 `ok`**, **11 `missing_mapping`**, **28 `missing_metric`**, **77 `not_configured`**.

Giá trị thiếu được giữ `null`, số 0 thực tế được giữ là 0. Khi có tổng cha trực tiếp, probe ưu tiên hàng cha; nếu dùng các hàng con thì giữ danh sách nguồn và không đánh dấu tổng đầy đủ khi có con thiếu metric. `not_configured` chưa đồng nghĩa metric không áp dụng về mặt nghiệp vụ.

### Kiểm thử và sửa lỗi

- **16 test probe offline đạt**, gồm dữ liệu sai, phân trang, HTTP 200 chứa lỗi nghiệp vụ, schema drift, Retry-After, giới hạn weight, tổng cha/con, null/zero, checksum và replay.
- **Toàn suite local 25 test đạt**, gồm dbt smoke với DuckDB tạm. Ruff và compile Python đạt trong lượt triển khai script.
- Replay cả mẫu 5 và 50 mã cho report JSON giống bản gốc; test end-to-end chặn tạo HTTP client trong replay.
- Đã sửa lỗi so sánh `Decimal` trong bộ nhớ với chuỗi Decimal đã serialize trong report, có test tái hiện. Số liệu JSON gốc không đổi.
- Lần lập `HISTORY.md` đối chiếu lại artifact có sẵn; các kết quả test trên là bằng chứng của lượt triển khai script, không phải một lượt chạy mới.

### Vấn đề còn mở

| ID | Case | Hướng xử lý tiếp theo | Trạng thái |
|---|---|---|---|
| DQ-001 | TAO thiếu lịch sử trước niêm yết | Lưu `listed_at/available_from`, tách coverage toàn cửa sổ và sau niêm yết, nhận diện ngày đầu giao dịch một phần | Cần triển khai |
| DQ-002 | 11 cặp TRX/ZK/METIS lệch giá trên 1% | Kiểm tra thanh khoản, giao dịch cuối ngày, ngừng giao dịch hoặc sửa lịch sử trước khi kết luận nguồn sai | Cần điều tra |
| DQ-003 | DOT/ATOM thiếu mapping TVL; ATOM thiếu fees/revenue | Xác minh định danh chain/ecosystem và khả năng cung cấp dữ liệu của nguồn | Cần xác minh |
| DQ-004 | METIS chưa khớp revenue | Phân biệt mapping sai với metric không được nguồn hỗ trợ | Cần xác minh |
| DQ-005 | Nhóm con AAVE, UNI, JUP, RAY, CAKE, DYDX, GMX, ONDO có metric thiếu | Chốt phạm vi sản phẩm theo từng metric, lưu completeness/thành phần, cân nhắc tổng partial có nhãn | Cần chốt chính sách |
| DQ-006 | CAKE/RUNE/FET chưa cấu hình OKX | Ghi coverage dự kiến, xác minh instrument trước khi bổ sung mapping hay nguồn fallback | Theo dõi |

### Bằng chứng và bước tiếp theo

- [Báo cáo khảo sát chi tiết](docs/api-quality-2026-12-02.md) giải thích số đo, ngoại lệ và cách chạy script.
- Mẫu cục bộ tại `.local/api-quality/{discovery,2026-12-02-smoke,2026-12-02-universe}/`.
- Lượt 50 mã có `run.json`, `manifest.jsonl`, `raw/`, `report.json`, `report.md` và `report-replay.*`.
- Tiếp theo cần kiểm chứng Raw JSONL/Bronze, watermark sau ghi bền vững, gap/lookback, lỗi ghi/commit và rerun trên dữ liệu chồng lấn theo [kế hoạch nghiệm thu Phase 1A](docs/phase-1a-plan-2026-11-30.md).

## 2026-12-01 — Cấu hình Phase 1A và nền tảng repository

**Đã triển khai Slice 1**, theo commit `c802340` và [kế hoạch các slice](docs/phase-1a-implementation-plan.md).

- Pin dependencies, bổ sung `src/config/sql` vào Docker context và cấu hình import/test.
- Tạo `config/pipeline.yaml`, danh mục 50 mã thuộc 5 ngành và test kiểm tra cấu hình/seed.
- Thiết lập CI Python/dbt fixture, Docker runtime với PostgreSQL tạm và quét secret; kết quả GitHub được dẫn tại [README](README.md).
- Bổ sung cấu trúc thư mục, README và MIT License. Các thay đổi scaffold đã được merge, mốc main `2b9c390` xuất hiện trong lịch sử local.

Slice 1 xác nhận cấu hình và danh mục. Logic LakeWriter, validator, PostgreSQL state, adapters và runner nghiệp vụ thuộc các slice sau; probe ngày 2026-12-02 là bằng chứng khảo sát bổ sung.

## 2026-11-29 — Kiểm chứng tích hợp local

**Kết quả lịch sử lấy từ [runbook Docker](docs/docker-local.md), chưa chạy lại khi lập nhật ký.**

- DAG thủ công `crypto_quant_platform_check` thành công qua `BudgetDockerOperator`, khoảng 21 giây, giới hạn 1 GiB RAM / 1 CPU.
- Kiểm identity/quyền PostgreSQL, rollback dữ liệu thử, dbt/DuckDB fixture và đọc lại Parquet.
- Reader đọc Serving, quyền INSERT/UPDATE/DELETE bị từ chối. Streamlit/Airflow API trả HTTP 200.
- Redpanda qua kiểm tra gửi/nhận payload trên topic tạm.
- Scheduler chung tắt, DAG Crypto paused tại thời điểm kiểm chứng được ghi trong runbook.

Đây là bằng chứng hạ tầng local, chưa phải bằng chứng ingestion dữ liệu thị trường vào các lớp nghiệp vụ.

## Mẫu ghi cho lần triển khai hoặc đo tiếp theo

```markdown
## YYYY-MM-DD — Tên thay đổi hoặc phép đo

- Trạng thái và mục tiêu thực tế
- Commit/run ID, môi trường, target/lake/schema
- Nguồn, danh mục, grain/key, cửa sổ UTC, timestamp quan sát
- Thay đổi và lý do
- Số dòng kỳ vọng/thực tế, số khóa, duplicate, null/invalid, coverage, freshness
- Đối soát giá/volume/tổng và ngưỡng dùng để đánh giá
- Watermark trước/sau, gap/lookback, kết quả rerun/replay nếu đã thử
- Kiểm thử đã chạy, kết quả, phần chưa kiểm chứng
- Lỗi/ngoại lệ và hướng xử lý, liên kết bằng chứng
- Trạng thái scheduler/DAG nếu đã kiểm tra hoặc thay đổi hạ tầng
```
