# Xử lý ngoại lệ chất lượng dữ liệu — 02/12/2026

## Kết quả

Đã xử lý cách phân loại lịch sử niêm yết TAO, sửa mapping ATOM, bổ sung ngữ nghĩa null/partial DefiLlama và kiểm tra lại 11 ngày lệch giá Binance–OKX. **Kết quả dữ liệu tổng thể vẫn là `review_required`** vì chênh lệch giữa sàn và phần dữ liệu nguồn chưa cung cấp vẫn tồn tại.

Đây là xử lý tại lớp khảo sát API. Nghiệm thu Bronze, watermark, crash recovery và rerun ingestion vẫn thuộc Phase 1A.

## Phạm vi kiểm chứng lại

- Danh mục, giá spot USDT và cửa sổ nến giống [baseline](api-quality-2026-12-02.md): 50 mã, 168 giờ từ `2026-11-25T09:00:00Z` tới trước `2026-12-02T09:00:00Z`, 365 ngày từ `2025-12-02T00:00:00Z` tới trước `2026-12-02T00:00:00Z`.
- Kiểm tra riêng 11 ngày lệch giá bằng cách lấy lại nến ngày và 24 nến giờ của cả hai sàn.
- Khảo sát 50 mã nhận response từ `2026-12-02T09:56:52Z` đến `09:57:48Z`. Lượt kiểm tra giá chạy từ `09:56:22Z` đến `09:56:33Z`.
- Scheduler chung được kiểm tra tắt trước khi chạy. Các phép đo chạy bằng Python trên host, ghi vào lake khảo sát riêng dưới `.local/api-quality/`.

## TAO — tách giới hạn lịch sử khỏi gap sau niêm yết

Script dùng `listTime` của instrument OKX để xác định ngày UTC đầu có thể có nến. Ngày đầu vẫn được đánh dấu giao dịch một phần nếu thời điểm niêm yết nằm giữa ngày. Theo [hợp đồng instruments của OKX](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments), `listTime` có thể là lúc bắt đầu call auction/pre-open, còn `contTdSwTime` là lúc bắt đầu giao dịch liên tục.

| Chỉ tiêu TAO-USDT | Kết quả |
|---|---:|
| Nến kỳ vọng toàn cửa sổ | 365 |
| Nến nhận được | 155 |
| Số ngày trước ngày niêm yết | 210 |
| Độ phủ toàn cửa sổ | 42,47% |
| Nến kỳ vọng từ ngày niêm yết | 155 |
| Nến thiếu bất thường sau niêm yết | 0 |
| Độ phủ từ ngày niêm yết | 100% |

Các trường cũ `expected_bars`, `missing_bars`, `coverage_pct` được giữ để so sánh lịch sử. Các trường mới gồm `listed_at`, `partial_listing_day`, `pre_listing_bars`, `expected_available_bars`, `unexpected_missing_bars`, `bars_before_listing` và `available_coverage_pct`.

TAO không còn bị đánh dấu thiếu dữ liệu sau niêm yết. Khi thiếu metadata niêm yết, script không dùng giả định để xóa gap. Khi chưa niêm yết trong toàn cửa sổ, coverage khả dụng là null thay vì 100%.

## Giá Binance–OKX — giữ cảnh báo dựa trên bằng chứng

[investigate_price_discrepancies.py](../../scripts/investigate_price_discrepancies.py) dựng lại đủ 11 case từ Raw baseline, rồi gọi lại mỗi ngày với `1d` và `1h` ở cả hai sàn. Request ID logic chứa mã và ngày để replay nhiều ngày của cùng mã không ghi đè nhau. Số lượng nến/request được giới hạn theo cửa sổ cần kiểm tra.

| Kiểm tra | Kết quả |
|---|---:|
| Request mới | 44/44 HTTP 200 |
| Case tái hiện vượt ngưỡng 1% | 11/11 |
| Close thay đổi so với baseline | 0/22 giá sàn |
| Close nến giờ cuối ngày khớp close ngày | 22/22 lượt sàn/ngày |
| OHLC/base volume/quote volume tổng hợp giờ lệch ngày quá `1e-8` | 0/22 lượt |

Vẫn có TRX 2 case, ZK 1 case, METIS 8 case. Chênh lớn nhất lần lượt 2,7476%, 4,5839%, 1,6588%. Phép kiểm cho thấy chênh lệch có thể tái hiện qua hai timeframe của từng nguồn. **Chưa xác định nguyên nhân kinh tế hoặc sàn nào sai.**

Report giữ toàn bộ `outliers`, giá từng sàn, threshold 1% và `automatic_fallback_allowed=false`. Hành động ghi nhận là giữ Binance primary, lưu cờ review và yêu cầu đánh giá trước khi dùng nguồn thay thế. Script chưa thực hiện publish Serving hoặc thay đổi dữ liệu Bronze.

## DefiLlama — mapping, phần thiếu và số 0

### Mapping ATOM

Seed đổi `chain_name=cosmos` và `fees_slug=cosmos` thành **`cosmoshub`**, dựa trên hàng `name=CosmosHub`, token `ATOM` của `/v2/chains`, và `id=chain#cosmoshub`, `slug=cosmoshub` trong cả hai overview fees/revenue. Kết quả có đủ **7/7 metric ATOM**, so với 0/7 ở baseline.

### Phân biệt các trạng thái

| Trạng thái | Ý nghĩa | Giá trị tổng đầy đủ |
|---|---|---|
| `ok` | Các thành phần đã chọn đều có giá trị hữu hạn, không âm | Tổng Decimal, có thể bằng 0 |
| `partial` | Một số thành phần có số liệu, một số null | Null; subtotal nằm ở `observed_partial_sum` |
| `unavailable` | Các thành phần đã map đều null | Null, subtotal cũng null |
| `source_unavailable` | Selector đã review nhưng không có hàng tương ứng trong snapshot bulk | Null, kèm lý do và ngày review |
| `missing_mapping` | Selector chưa khớp và chưa có kết luận được review | Null, tiếp tục là case cần điều tra |
| `source_error` | Request cần thiết cho metric thất bại | Null, kèm lỗi; không coi là thiếu coverage đã review |
| `not_configured` | Seed chưa cấu hình selector | Null |

Các thành phần đã chọn có `sources`, `missing_sources`, `valid_source_rows`, `source_rows`, `coverage_pct` và `is_complete`. Độ đầy đủ này áp dụng cho tập hàng được chọn tại snapshot, chưa chứng minh phạm vi kinh tế của mọi sản phẩm giao thức. Tỷ lệ downstream cần cả hai metric đầy đủ và mẫu số dương.

Tổng cha trực tiếp tiếp tục có ưu tiên so với cộng các con. Không tự loại con null để biến một subtotal thành tổng đầy đủ. Không chuyển null thành 0. Không suy revenue từ fees.

[source_quality.yaml](../../config/source_quality.yaml) ghi hai giới hạn nguồn đã review, có selector và ngày kiểm tra:

- DOT TVL không có hàng Polkadot khớp trong `/v2/chains`. Không thay bằng tổng parachain vì phạm vi khác.
- METIS có `chain#metis` trong `dailyFees` nhưng không có hàng tương ứng ở `dailyRevenue` đã lấy.

Annotation chỉ áp dụng khi selector vẫn khớp và hàng thật vẫn thiếu. Nếu API bổ sung hàng, giá trị thực tự có ưu tiên. Nếu request lỗi, trạng thái là `source_error`.

### Số đo trước/sau

| Nhóm metric — 350 tổ hợp mã/metric | Baseline | Sau xử lý |
|---|---:|---:|
| Có tổng đầy đủ (`ok`) | 234 | 241 |
| Chưa khớp mapping (`missing_mapping`) | 11 | 0 |
| Hàng nguồn vắng đã review (`source_unavailable`) | Chưa tách | 4 |
| Tổng có phần thiếu (`partial`) | Chưa tách | 27 |
| Toàn bộ thành phần null (`unavailable`) | Chưa tách | 1 |
| Thiếu metric chung (`missing_metric`) | 28 | Đã tách thành 27 partial + 1 unavailable |
| Chưa cấu hình (`not_configured`) | 77 | 77 |

Việc giảm `missing_mapping` gồm 7 metric ATOM sửa mapping và 4 metric DOT/METIS chuyển sang trạng thái giới hạn nguồn có lý do. Đây không phải 11 metric mới có giá trị. ONDO TVL hiện là trường hợp tất cả thành phần được chọn đều null.

TVL có 32 tổng đầy đủ, 5 partial, 1 unavailable, 1 source unavailable và 11 chưa cấu hình. Fees 24h có 35 tổng đầy đủ, 4 partial và 11 chưa cấu hình. Revenue 24h có 34 tổng đầy đủ, 4 partial, 1 source unavailable và 11 chưa cấu hình.

## Đo lại toàn bộ và kiểm thử

| Chỉ tiêu | Kết quả mới |
|---|---:|
| Request khảo sát 50 mã | 200/200 HTTP 200 |
| Binance 1h / 1d | 8.400 / 18.250 nến, đủ khóa, 0 duplicate, 0 invalid |
| OKX 1d | 16.945 nến, 0 duplicate, 0 invalid, 0 gap bất thường sau niêm yết |
| Dataset nến đạt kiểm tra | 147, cộng 3 OKX chưa cấu hình |
| Cặp giá so sánh / vượt 1% | 16.945 / 11 |
| Ngày Binance đủ 24 nến giờ được đối soát | 300, 0 mismatch |
| Body decoded của lượt 50 mã | 47.791.509 byte |
| Used-weight Binance cao nhất của lượt 50 mã | 172 |
| Test local | 35 đạt, gồm 26 test probe/quality/investigation và 9 test nền tảng |

Ruff và compile Python đạt. Replay offline của lượt 50 mã và audit 11 ngày khớp report. SHA-256 của 200 body mới và 44 body audit đã được đối chiếu.

Raw baseline được giữ nguyên. `--reassess` áp dụng seed/policy hiện tại lên archive cũ và tạo một report mới trong thư mục khác. `--replay` dùng input/policy đã lưu để kiểm tra report version 2. Report version 1 yêu cầu reassess khi chạy bằng code mới.

```powershell
python -m scripts.probe_market_apis --reassess .local/api-quality/2026-12-02-universe --output .local/api-quality/reassessment-new
python -m scripts.probe_market_apis --all --as-of 2026-12-02T09:00:00Z
python -m scripts.probe_market_apis --replay .local/api-quality/2026-12-02-quality-v2
python -m scripts.investigate_price_discrepancies --source .local/api-quality/2026-12-02-universe
python -m scripts.investigate_price_discrepancies --replay .local/api-quality/2026-12-02-price-audit
python -m pytest -q
```

Artifact đầy đủ nằm tại `.local/api-quality/2026-12-02-quality-v2/` và `.local/api-quality/2026-12-02-price-audit/`, giữ ngoài Git. [DefiLlama Free API](https://api-docs.defillama.com/llms-free.txt) mô tả các endpoint nguồn; số đo trong tài liệu lấy từ các artifact local nêu trên.
