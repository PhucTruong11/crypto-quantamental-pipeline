# Thiết kế dữ liệu · Từ nến đến chỉ số phân tích

[Mục lục](README.md) · [Bài thực hành dbt, Jinja và YAML](dbt/README.md) · [Bản thảo Gold và freshness](dbt/gold-plan.md)

**Bắt đầu từ câu hỏi.** Nếu cần biết lực mua của BTC theo giờ, một dòng phải là một nến tại một sàn. Nếu cần biết lực mua toàn ngành trong ngày, đầu ra đã đổi cả thời gian lẫn đối tượng. Viết rõ ý nghĩa của một dòng (*grain*) trước khi chọn cột, khóa, phép nối và cách lưu.

## Bản đồ model đang có

Python ghi [Parquet](ingestion_design.md). [Bronze](../dbt/models/bronze/) đặt view lên file. [Silver](../dbt/models/silver/) lưu nến hoặc snapshot đã chuẩn hóa và cung cấp hai dimension dùng chung. Cùng tên Bronze nhưng chỉ Python sửa file lake.

| Dataset ở lake | View Bronze | Model Silver | Grain và nội dung |
|---|---|---|---|
| `binance_ohlcv_1h` | `brz_ohlcv_1h` | `stg_ohlcv_1h` | Một nến Binance mỗi giờ, có dữ liệu bên mua chủ động |
| `binance_ohlcv_1d` | `brz_ohlcv_1d` | `stg_ohlcv_1d` | Một nến ngày Binance, dùng đối soát với nến giờ |
| `okx_ohlcv_1d` | `brz_okx_ohlcv_1d` | `stg_okx_ohlcv_1d` | Một nến ngày OKX. Giữ trường thiếu để phân biệt hai nguồn |
| `defillama_daily` | `brz_defillama_daily` | `stg_protocol_fundamental` | Một mã mỗi ngày nhận snapshot, bảy giá trị và trạng thái tương ứng |

Khóa nến gồm `symbol, venue, interval, bar_ts`. Khóa DeFi gồm `symbol, snapshot_dt`. Nếu hợp nhất hai sàn bằng `union all` rồi join theo mã và ngày, một dòng DeFi có thể lặp hai lần. Chọn sàn theo chính sách đã định hoặc giữ sàn trong grain đầu ra. Kiểm số khóa trước và sau join.

## Dim, fact, staging và mart

| Khái niệm | Một dòng trả lời gì? | Ví dụ |
|---|---|---|
| Staging (`stg_`) | Dữ liệu nguồn có dạng thống nhất thế nào? | `stg_ohlcv_1h` giữ giá, dấu vết Raw, thêm ngày UTC và tỷ lệ mua |
| Dimension (`dim_`) | Sự kiện liên quan đối tượng nào, thời gian nào? | `dim_asset` chứa phiên bản tài sản, `dim_time_spine_1h` chứa từng giờ |
| Fact (`fact_`) | Tại grain đã chọn đo được bao nhiêu? | Dự kiến `fact_price_daily` chọn giá theo mã/ngày và chỉ rõ nguồn |
| Feature | Từ nhiều quan sát suy ra chỉ số nào? | Dự kiến tính mức bất thường bằng khối lượng hiện tại và nền lịch sử |
| Mart | Người dùng sẽ tra cứu quyết định nào? | Dự kiến screener xếp hạng mã, báo cáo ngành theo ngày |

Một dimension có thể là view hoặc table. Một fact có thể lưu incremental. Hãy quyết định **đo gì** trước, rồi đo thời gian đọc, ghi và chi phí dựng lại để chọn [cách vật lý hóa](dbt/README.md#5-view-table-hay-incremental).

### Danh mục thay đổi và SCD loại 2

[Seed CSV](../dbt/seeds/dim_asset_universe.csv) → [kiểu cột](../dbt/seeds/schema.yml) → [snapshot](../dbt/snapshots/snap_dim_asset.sql) → [dim_asset](../dbt/models/silver/dim_asset.sql). Snapshot so các `check_cols` theo `symbol`. Khi phát hiện thay đổi, đóng phiên bản trước và mở phiên bản mới. Nếu mã biến mất khỏi seed, `invalidate_hard_deletes=True` đóng bản đang mở khi snapshot quan sát thay đổi đó.

| Ví dụ mã X | Ngành | `valid_from` | `valid_to` | `is_current` | `is_active` |
|---|---|---|---|---|---|
| Bản một | Infra | 01/12 | 06/12 | false | true |
| Bản hai | DeFi | 06/12 | 09/12 | false | true |
| Bản ba | DeFi | 09/12 | NULL | true | false |

X vẫn có dòng hiện hành nhưng đã bị đánh dấu ngừng theo dõi. Nếu chỉ hỏi ngành hiện tại, chọn `is_current`. Nếu cần danh sách đang theo dõi, kiểm thêm `is_active`. Nếu cần phân tích tại thời điểm đã biết, dùng khoảng nửa mở để mốc 06/12 chỉ trúng bản hai.

```sql
-- Ví dụ chọn thông tin đã được dbt quan sát lúc nhận nến
select c.symbol, c.bar_ts, c._ingested_at, a.sector
from {{ ref('stg_ohlcv_1h') }} c
left join {{ ref('dim_asset') }} a
  on a.symbol = c.symbol
 and c._ingested_at >= a.valid_from
 and (c._ingested_at < a.valid_to or a.valid_to is null)
```

Kiểm số lần khớp mỗi khóa. Không khớp có thể do ingest trước snapshot đầu tiên, khớp hai lần gợi ý khoảng hiệu lực chồng nhau. Với nến backfill, thời điểm nhận có thể muộn hơn sự kiện nhiều tháng. Muốn biết mapping **thật sự dùng khi fetch**, truy `_run_id` và [universe version](ingestion_design.md#version-danh-mục). Muốn mô phỏng quyết định ở quá khứ, cần dữ liệu đã có sẵn tại thời điểm quyết định. Snapshot mới tạo không tự dựng lại các lần đổi ngành trước đó.

### Phát hiện giờ thiếu

[dim_time_spine_1h](../dbt/models/silver/dim_time_spine_1h.sql) tạo một hàng mỗi giờ từ min đến max toàn bảng, gồm cả hai đầu. [Macro phân phiên](../dbt/macros/utc_session_bucket.sql) chia UTC thành Asia 00–07, Europe 08–15 và US 16–23 theo quy ước dự án.

Giả sử BTC có 07h và 09h nhưng thiếu 08h. Dùng spine làm bảng trái để giờ thiếu vẫn xuất hiện. Đặt điều kiện BTC trong `on`. Nếu lọc BTC trong `where` sau join, các dòng thiếu có symbol NULL sẽ bị loại.

```sql
select h.bar_ts
from {{ ref('dim_time_spine_1h') }} h
left join {{ ref('stg_ohlcv_1h') }} c
  on c.bar_ts = h.bar_ts and c.symbol = 'BTC'
 and c.venue = 'binance' and c.interval = '1h'
where c.bar_ts is null
order by h.bar_ts
limit 24
```

Khi kiểm đủ danh mục, giới hạn theo thời gian niêm yết, phạm vi yêu cầu và khoảng hiệu lực từng mã. Spine nội bộ không phát hiện việc **tất cả** mã cùng thiếu các giờ sau max. So thêm với giờ vừa đóng theo cutoff bên ngoài.

## Tư duy thiết kế Gold

[Thư mục Gold](../dbt/models/gold/) hiện có khung file. [Phụ lục](dbt/gold-plan.md) chứa SQL đề xuất. Ví dụ thiết kế chỉ số lực mua ngày cho BTC từ nến giờ như sau.

1. **Chọn nguồn và grain.** Dùng Binance 1h đã đóng. Đầu ra một mã, một sàn, một ngày UTC. Nếu tham chiếu nến ngày Binance thì đối soát trước khi sử dụng.
2. **Xác định hàng đủ điều kiện.** Với ngày giao dịch đầy đủ, kiểm 24 mốc giờ phân biệt, tính duy nhất, tổng quote dương và tử số có đủ. Phân biệt ngày hiện tại, ngày mới niêm yết và ngày bị thiếu.
3. **Chọn phép tổng hợp.** Open đầu ngày, close cuối ngày, high lớn nhất, low nhỏ nhất, cộng volume cùng đơn vị. Tỷ lệ ngày là tổng mua chia tổng giao dịch trên cùng tập hàng. Hai giờ 600/1.000 và 100/100 cho 700/1.100 ≈ 63,64%. Trung bình 60% và 100% ra 80%, vì mỗi giờ được tính trọng số bằng nhau.
4. **Kiểm thời điểm.** Với snapshot DeFi, giới hạn cả ngày quan sát và thời điểm dữ liệu tới so với thời điểm quyết định. Nếu chỉ lưu bản mới nhất trong ngày, có thể không còn bản đủ sớm cho backtest. Không điền dữ liệu tương lai. TVL là giá trị tại thời điểm đo, không cộng TVL qua các giờ.
5. **Tính lại đúng phạm vi.** Một sửa đổi ở ngày D có thể ảnh hưởng cửa sổ trượt những ngày sau. Ví dụ trung bình bảy ngày bao gồm ngày hiện tại cần xét D đến D+6. Xác định rõ cách xử lý ngày thiếu trước khi dùng `rows between 6 preceding and current row` vì bảy dòng có thể kéo dài hơn bảy ngày.

## Ví dụ thiết kế một fact có thể kiểm chứng

**Câu hỏi** — Tỷ trọng mua chủ động theo ngày của một mã tăng thật hay thay đổi vì mất giờ? Bắt đầu với bốn hàng giả lập thay cho hai ngày đầy đủ. Trong bài tập, mỗi ngày chỉ kỳ vọng hai giờ. Ngày thứ hai có đủ hai mốc nhưng thiếu một tử số. Truy vấn chạy độc lập trong DuckDB, không cần dbt.

```sql
with candles(day_id, hour_id, buy_quote, total_quote) as (
  values (1, 8, 600, 1000), (1, 9, 100, 100),
         (2, 8, 600, 1000), (2, 9, null, 100)
),
daily as (
  select day_id,
         count(*) as rows_seen,
         count(distinct hour_id) as hours_seen,
         count(buy_quote) as hours_with_buy,
         count(total_quote) as hours_with_total,
         sum(buy_quote) as buy_sum,
         sum(total_quote) as total_sum
  from candles
  group by day_id
)
select day_id, hours_seen, hours_with_buy,
       case when rows_seen = 2 and hours_seen = 2
              and hours_with_buy = 2 and hours_with_total = 2
              and total_sum > 0
            then round(100.0 * buy_sum / total_sum, 2)
       end as buy_pct
from daily order by day_id
```

| Ngày | Giờ phân biệt | Có dữ liệu mua | `buy_pct` |
|---|---:|---:|---:|
| 1 | 2 | 2 | 63,64 |
| 2 | 2 | 1 | NULL |

Nếu chỉ dùng `sum(buy_quote) / sum(total_quote)`, ngày 2 vẫn có thể hiện 54,55%. SQL bỏ qua NULL ở tử số, trong khi mẫu số vẫn bao gồm cả hai giờ. `safe_ratio` chặn phép chia sai, nhưng tổng đầu vào đã mất thông tin về giờ thiếu. Cần kiểm cả **độ phủ** trước khi chia. Trong Silver tỷ lệ lưu từ 0 đến 1. Ví dụ này nhân 100 tại đầu ra nên cột mang hậu tố `_pct`.

**Chuyển thành model thực.** Thay `values` bằng `ref('stg_ohlcv_1h')`, bổ sung symbol và venue vào khóa nhóm, dùng `bar_date` theo UTC. Lập tập mốc từ spine kết hợp lịch niêm yết. Đối chiếu từng mốc kỳ vọng, vì hai giờ bất kỳ chưa chắc là đúng hai giờ yêu cầu. Nếu muốn báo cáo cả mã không có hàng, bắt đầu từ danh sách kỳ vọng rồi left join dữ liệu thật.

### Khi nào phải tính lại nhiều hơn một hàng?

Giả sử giá đóng ba giờ liên tiếp là 100, 110 và 121. Lợi suất đơn `close_t / close_trước - 1` ban đầu là 10% ở cả 09h và 10h. Sàn sửa giá 09h thành 100. Silver chỉ cần thay nến 09h nhưng Gold phải tính lại **09h thành 0% và 10h thành 21%**.

| Phép biến đổi | Đầu vào thay ở t | Phạm vi kết quả cần kiểm |
|---|---|---|
| Tỷ lệ mua của chính nến | Tử số hoặc mẫu số | t |
| Lợi suất so với nến giờ trước | Close | t và t+1h. Nếu cách nhau hai giờ, giữ NULL cho lợi suất 1h |
| Trung bình bảy ngày gồm ngày t | Chỉ một ngày sửa | t đến t+6 ngày, cần đọc thêm sáu ngày trước để tính cửa sổ đầu |
| Xếp hạng theo ngày giữa các mã | Một điểm số hoặc tập thành viên đổi | Cả nhóm được xếp hạng hôm đó, dù các mã khác không đổi |

Đây là **phạm vi phụ thuộc của công thức**. Lookback của Python chỉ quyết định khoảng lấy lại từ API. Nó không xác định các hàng Gold phải tính lại. Một phép thử hữu ích là thay duy nhất giá 09h trên fixture, chạy incremental rồi so với bản dựng từ đầu ở database khác.

## Thiết kế công bố một phiên bản

Đây là phương án cho Serving sau Silver. Hiện chưa có quy trình chuyển phiên bản này trong runtime. Hãy hình dung hai bảng cùng xuất hiện trên một màn hình, giá ngày và xếp hạng ngành. Nếu một bảng chuyển sang ngày mới trước bảng kia, từng bảng có thể đúng riêng lẻ nhưng kết luận của màn hình lại sai.

```mermaid
stateDiagram-v2
    [*] --> Candidate
    Candidate --> Rejected: Thiếu khóa hoặc sai độ phủ
    Candidate --> Verified: Đối soát đạt
    Verified --> Published: Chuyển phiên bản
    Published --> Superseded: Có bản mới hơn
    Superseded --> Published: Khôi phục bản đã kiểm
    Rejected --> [*]
```

1. **Ghi riêng.** Gắn cùng mã phiên bản cho tất cả bảng ứng viên. Lưu danh sách input run, khoảng UTC, version danh mục, phiên bản code và số khóa kỳ vọng.
2. **Kiểm.** Xác nhận đầy đủ bảng, đúng grain, freshness theo mã, số giờ thiếu và lý do loại. Lưu ngoại lệ như một phần kết quả kiểm. Không chọn bản theo thời điểm file được tạo.
3. **Chuyển.** Nếu triển khai trên PostgreSQL, một phương án là ghi đủ bảng theo version rồi cập nhật một bản ghi chỉ phiên bản hiện hành trong transaction. Mỗi lần tải trang chốt một version và dùng lại cho mọi truy vấn. Reader chỉ thấy phạm vi Serving được cấp.
4. **Khôi phục.** Nếu bước ghi hoặc kiểm lỗi, giữ nguyên version đang đọc. Nếu phát hiện lỗi sau khi công bố, chọn lại bản trước đã kiểm và xác minh mọi bảng trên trang cùng version. Giữ Raw và bằng chứng để điều tra. Không lùi watermark nguồn chỉ vì một công thức Gold sai.

**Bài kiểm thử cần có** — Giả lập lỗi ngay sau khi ghi bảng giá nhưng trước khi ghi bảng xếp hạng. Người đọc vẫn phải thấy cả hai bảng của phiên bản cũ. Sau khi retry thành công, cả hai chuyển cùng phiên bản và không tăng số khóa trùng.

## Độ mới của screener và cảnh báo

Screener chọn ngày nến đã đóng gần nhất trước ngày UTC của `reference_utc()`. Dòng tiền của ngày D dùng 7 ngày UTC từ D−6 đến hết D. `asset_baseline_7d` vẫn chạy theo giờ cho Radar. Snapshot phải có cả ngày quan sát và ngày nhận không muộn hơn D. Đây là kiểm soát thời điểm của snapshot và cửa sổ dòng tiền, chưa phải mô phỏng toàn bộ lịch sử dữ liệu đến muộn.

| `fundamental_freshness` | Ảnh hưởng |
|---|---|
| `FRESH` | Tuổi tối đa 1 ngày theo mặc định. Chỉ số còn thiếu vẫn giữ NULL. |
| `STALE` | Giữ ngày, tuổi và tier nguồn. Loại metric DeFi khỏi điểm và tổng ngành. |
| `MISSING` | Chưa có snapshot phù hợp tại ngày chốt. |
| `NOT_APPLICABLE` | Ngoài phạm vi DeFi hoặc chưa cấu hình ánh xạ. |

Biến dbt `fundamental_max_age_days` là số ngày cho phép, đặt 0 nếu chỉ dùng đúng ngày D. Điểm có trọng số dùng các nhân tố còn hợp lệ. `RANKED` cần đủ 6 nhân tố, `PARTIAL` cần tối thiểu 3 nhân tố thị trường, còn lại là `NOT_RANKABLE`.

Hai test cảnh báo lưu kết quả trong schema audit. `assert_defillama_snapshot_gaps` liệt kê khoảng trống toàn nguồn từ snapshot đầu tiên đến hết hôm qua UTC, không đếm từng mã. `assert_binance_okx_close_diff` giữ toàn bộ cặp lệch trên 1%, ghi sàn có giá cao hơn và phân nhóm `RECENT` cho 5 ngày cuối của bảng giá. Lọc nhóm này để kiểm tra trước, không thay giá Binance bằng OKX.

## Test kiểm được gì?

| Test đang có | Phát hiện | Giới hạn cần nhớ |
|---|---|---|
| [Candle domain](../dbt/tests/assert_silver_candle_domain.sql) | Sai sàn, interval, biên OHLC, ngày UTC, lượng mua vượt tổng | Cần kết hợp test bắt buộc có giá trị trong YAML |
| [Metric status](../dbt/tests/assert_silver_metric_status.sql) | Trạng thái ngoài danh sách, số âm, `ok` thiếu số hoặc trạng thái khác vẫn có tổng | Trạng thái hợp lệ chưa xác nhận mapping đúng giao thức |
| [Preserves Bronze](../dbt/tests/assert_silver_preserves_bronze.sql) | Thiếu hoặc thừa khóa và sai khác các cột được so qua full outer join | Chỉ bảo vệ cột có trong phép so. Kiểm riêng công thức mới |
| [No unclosed candles](../dbt/tests/assert_no_unclosed_candles.sql) | Close time sau receipt hoặc sau [mốc tham chiếu UTC](../dbt/macros/reference_utc.sql) | `as_of_utc` giúp cố định mốc kiểm. Nó không đổi lịch sử snapshot hay lọc toàn lake |
| [1h so với 1d](../dbt/tests/assert_1h_reconciles_1d.sql) | Lệch OHLC hoặc tổng volume vượt 1e-8 trên ngày có 24 hàng và khớp ngày Binance | `warn` và lưu dòng lỗi. Inner join bỏ qua ngày thiếu một phía. Cần kiểm độ phủ riêng |

**Độ mới** cần đo theo cả dataset và từng mã. Nếu ETH cập nhật còn BTC đứng yên, max timestamp chung vẫn mới. Với replay cũ, so theo cutoff của lượt gốc để đánh giá tái lập và so riêng với hiện tại để đánh giá khả năng phục vụ.

**Write → Audit → Publish** là thiết kế tiếp theo. Ghi bảng ứng viên theo run, kiểm khóa, độ phủ, độ mới, độ lệch và hợp đồng cột rồi mới chuyển phiên bản reader nhìn thấy. Nếu lỗi, giữ bản công bố trước và lưu lý do. Một lượt dbt build có thể đã cập nhật một số bảng trước khi test khác lỗi. Cần cơ chế chuyển phiên bản Serving riêng để người đọc thấy dữ liệu nhất quán.
