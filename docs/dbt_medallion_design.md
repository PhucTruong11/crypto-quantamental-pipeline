# Thiết kế dữ liệu · Từ nến đến chỉ số phân tích

[Mục lục](README.md) · [Bài thực hành dbt, Jinja và YAML](dbt/README.md) · [Bản thảo Gold và freshness](dbt/gold-plan.md)

[P2 · thực thi trong Airflow](airflow_orchestration_design.md#đọc-graph-cosmos-và-xử-lý-tranh-chấp-duckdb) giữ nguyên đồ thị ref và selector kiểm thử. Silver, Gold và Ops thuộc phạm vi đã chọn được chạy chung sau Bronze. Hourly làm mới Ops riêng. Khi chọn [P3 Compact](compact.md), Bronze chuyển vào cùng lệnh run, Cosmos vẫn dựng seed và snapshot.

**Bắt đầu từ câu hỏi.** Nếu cần biết lực mua của BTC theo giờ, một dòng phải là một nến tại một sàn. Nếu cần biết lực mua toàn ngành trong ngày, đầu ra đã đổi cả thời gian lẫn đối tượng. Viết rõ ý nghĩa của một dòng (*grain*) trước khi chọn cột, khóa, phép nối và cách lưu.

[Ví dụ chạy thật](batch-runtime-20261228.md) minh họa ba kết quả có thể đồng thời xuất hiện. Freshness nguồn đạt, một số chuỗi theo mã ở mức WARN và bản Serving vẫn được công bố. Cần đọc mốc UTC, ngưỡng và khóa của từng phép kiểm.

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
| Fact (`fact_`) | Đo được bao nhiêu tại mỗi khóa? | `fact_price_daily` dùng giá Binance và kèm giá OKX cùng ngày UTC để so sánh |
| Feature | Chỉ số nào được suy ra từ nhiều quan sát? | `feature_orderflow_1h` tính dòng tiền ròng và z-score khối lượng |
| Mart | Người dùng cần tra gì? | `screener_score` xếp hạng từng mã và `insight_sector` tổng hợp theo ngành ở ngày chốt |

Một bảng có thể đổi grain qua từng bước. Đối chiếu số dòng chỉ có ý nghĩa khi hai bên cùng khóa. Với phép tổng hợp, kiểm số quan sát đầu vào và công thức của từng nhóm.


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

## Từ Gold đến 14 view nghiệp vụ

[Danh sách bảng và khóa](../src/load/tables.py) chia dữ liệu thành bốn nhóm công bố độc lập. Ngoài 14 view bên dưới, `serving.serving_releases` cho biết phiên bản đang được đọc. Tên view trong bảng đã bỏ tiền tố `serving.`.

| Nhóm | View | Một dòng đại diện cho |
|---|---|---|
| Hourly | `fact_price_1h`, `feature_orderflow_1h` | Mã và giờ UTC. Bảng đặc trưng dùng trục giờ kể từ nến đầu tiên của mã và cờ `is_missing` |
| Hourly | `asset_baseline_7d` | Một mã tại giờ đánh giá, kèm số giờ quan sát được trong 7 ngày |
| Daily | `fact_price_daily`, `feature_technical_daily` | Mã và ngày nến. Giá, lợi suất, độ biến động và dữ liệu đối chiếu |
| Daily | `fact_protocol_fundamental` | Mã và ngày nhận snapshot. Đây là đầu vào cơ bản của screener |
| Daily | `fact_sector_correlation` | Mã và ngày chốt, gồm beta và tương quan với BTC trong cửa sổ 30 ngày |
| Daily | `fact_sector_corr_matrix` | Cặp ngành tại ngày chốt, kèm số ngày có cặp quan sát |
| Daily | `screener_score`, `insight_sector` | Lần lượt là mã và ngành tại ngày chốt |
| Daily | `feature_orderflow_daily` | Mã và ngày. Publisher nhóm từ Gold giờ, tạo 24 ô theo giờ UTC và chỉ cộng từng chỉ tiêu khi đủ 24 giờ hợp lệ |
| History | `fact_defillama_history` | Mã và ngày của chỉ số hồi cứu, tách riêng với ngày tải |
| Ops | `pipeline_health` | Một nguồn và một mã. Ghép `ops_symbol_freshness` với watermark của ingestion |
| Ops | `ops_quality_summary` | Một dòng tổng hợp tại mốc đánh giá |

[Gold](../dbt/models/gold/) có 11 model SQL, gồm model lịch sử chỉ bật khi truyền `defillama_history_end`. Bảng `feature_orderflow_daily` là truy vấn lúc xuất. Hai view Ops dùng [hai model riêng](../dbt/models/ops/). Vì vậy số model Gold, số task Cosmos và số view Serving khác nhau.

## Thiết kế công bố một phiên bản

Từ v0.0.5.2 local, nến được phục hồi đi qua chuỗi dbt và WAP hiện có theo đúng kỳ. [Bằng chứng phục hồi](ingestion_design.md#gap-repair) gắn với release chứa khóa trên Serving. Lượt xuất lại cùng release cũng kiểm các gap đã bù đang đợi xác nhận.

[Write–Audit–Publish](../src/load/wap.py) tách việc ghi dữ liệu khỏi thời điểm người đọc thấy dữ liệu mới. Ví dụ, nếu ghi được bảng giá nhưng chưa ghi xong screener, các view Daily vẫn cùng trỏ vào bản trước.

```mermaid
flowchart LR
  D["DuckDB · đọc dưới khóa"] --> P{"Kiểm ID, mốc UTC và checksum"}
  P -->|Bản hiện hành trùng| N["already_published"]
  P -->|Mốc lùi hoặc ID xung đột| X["Từ chối"]
  P -->|Bản mới| W["Ghi theo release_id"]
  W --> A{"Audit đạt?"}
  A -->|Không| F["FAILED · giữ con trỏ cũ"]
  A -->|Có| T["Giao dịch chuyển con trỏ"]
  T --> V["View Serving"]
```

1. **Chọn phạm vi.** Publisher giữ advisory lock PostgreSQL. Hourly mặc định xuất 14 ngày gần nhất của hai bảng giờ. Daily ghi `source_hourly_release_id` từ bản giờ cùng lượt hoặc bản đang dùng nếu có. Đây là tham chiếu phiên bản, không bảo đảm hai lịch chạy cùng thời điểm.
2. **Kiểm trước khi ghi.** ID mặc định gắn với nhóm, mốc và checksum. Cùng mốc vẫn có thể có bản mới khi nội dung thay đổi. Một ID đã công bố không được tái sử dụng cho dữ liệu khác. Bản đã bị thay thế không tự trở lại khi retry.
3. **Ghi và đối soát.** Theo từng hợp đồng, kiểm khóa, số dòng, tổng kiểm soát và mốc thời gian. Với Daily, kiểm thêm ngày chốt của các bảng, snapshot tương lai và độ dài hồ sơ 24 giờ. Hợp đồng loader cho phép thiếu một số bảng tùy chọn trên catalog cũ. Daily xuất 8 bảng. History xuất riêng `fact_defillama_history`, tính cửa sổ theo `metric_date` mới nhất. `--scope all` chỉ kèm History khi bảng tồn tại và có dòng.
4. **Công bố.** Các nhóm mới của cùng lần gọi đổi con trỏ `state.serving_active_release` trong một giao dịch. Khi chạy Hourly, Daily hoặc all và có cả hai bảng Ops, publisher mặc định xét thêm Ops theo mốc đánh giá riêng. Bỏ qua Ops đi kèm khi cũ hơn bản đang dùng. Hai lần gọi Hourly và Daily là hai giao dịch khác nhau.
5. **Phục hồi.** Lỗi ghi hoặc audit giữ nguyên bản đang đọc. Sau khi sửa nguyên nhân, có thể tạo lại dữ liệu ứng viên cho lần thử lỗi. Khi cần quay về bản đã công bố, `rollback_scope` kiểm bản đích rồi chuyển con trỏ của nhóm được chọn. Thao tác này không hoàn tác Raw, Bronze, DuckDB hoặc watermark.

**Kiểm giá và dòng tiền Hourly.** Từ bản thử v0.0.6, mỗi nến giá tìm dòng order flow trong staging theo đúng `(release_id, symbol, bar_ts)`. Khóa chính bảo đảm tối đa một dòng. Thiếu dòng hoặc lệch `quote_asset_volume` khi có dữ liệu đều chặn công bố, kể cả khi tổng vẫn khớp. Dòng có cờ `is_missing` phải qua kiểm tra trường trống riêng. [Kết quả đo và giới hạn](reports/hourly-publish.md).

Xem [DDL và quyền đọc](../sql/serving/), [kiểm thử cô lập PostgreSQL](../tests/integration/test_serving_wap_postgres.py) và [cách kiểm phiên bản bằng reader](docker-local.md#kiểm-tra-bản-đã-công-bố).


## Độ mới của screener và cảnh báo

Screener chọn ngày nến đã đóng gần nhất trước ngày UTC của `reference_utc()`. Dòng tiền của ngày D dùng 7 ngày UTC từ D−6 đến hết D. `asset_baseline_7d` vẫn chạy theo giờ cho Radar. Snapshot phải có cả ngày quan sát và ngày nhận không muộn hơn D. Đây là kiểm soát thời điểm của snapshot và cửa sổ dòng tiền, chưa phải mô phỏng toàn bộ lịch sử dữ liệu đến muộn.

| `fundamental_freshness` | Ảnh hưởng |
|---|---|
| `FRESH` | Tuổi tối đa 1 ngày theo mặc định. Chỉ số còn thiếu vẫn giữ NULL. |
| `STALE` | Giữ ngày, tuổi và tier nguồn. Loại metric DeFi khỏi điểm và tổng ngành. |
| `MISSING` | Chưa có snapshot phù hợp tại ngày chốt. |
| `NOT_APPLICABLE` | Ngoài phạm vi DeFi hoặc chưa cấu hình ánh xạ. |

Biến dbt `fundamental_max_age_days` là số ngày cho phép, đặt 0 nếu chỉ dùng đúng ngày D. Điểm có trọng số dùng các nhân tố còn hợp lệ. `RANKED` cần đủ 6 nhân tố, `PARTIAL` cần tối thiểu 3 nhân tố thị trường, còn lại là `NOT_RANKABLE`.

**Ví dụ tính [điểm screener](../dbt/models/gold/screener_score.sql).** Động lượng và lực mua chủ động có trọng số 20 mỗi nhân tố. Thanh khoản, biến động thấp, phí và tỷ lệ phí/TVL có trọng số 15 mỗi nhân tố. Giả sử bốn hạng thị trường lần lượt là 0,8, 0,6, 0,4 và 1,0. Nếu thiếu cả hai hạng DeFi, tổng trọng số còn 70. Khi đó `composite_score_weighted` bằng `(16 + 12 + 6 + 15) / 70 = 0,70`, trạng thái là `PARTIAL` và `strict_fundamental_score` vẫn là NULL. Khi so sánh hai mã cùng điểm, hãy kiểm tra cả trạng thái và số nhân tố có dữ liệu.

Hai test cảnh báo lưu kết quả trong schema audit. `assert_defillama_snapshot_gaps` liệt kê khoảng trống toàn nguồn từ snapshot đầu tiên đến hết hôm qua UTC, không đếm từng mã. `assert_binance_okx_close_diff` giữ toàn bộ cặp lệch trên 1%, ghi sàn có giá cao hơn và phân nhóm `RECENT` cho 5 ngày cuối của bảng giá. Lọc nhóm này để kiểm tra trước, không thay giá Binance bằng OKX.

## Test kiểm được gì?

| Test đang có | Phát hiện | Giới hạn cần nhớ |
|---|---|---|
| [Cột bắt buộc Bronze](../dbt/tests/generic/test_required_columns.sql) | Mỗi view quét Parquet một lần để kiểm tra 9 cột trong [schema](../dbt/models/bronze/schema.yml). Cờ `true` chỉ cột thiếu trên dòng lỗi. | dbt đếm dòng lỗi theo view. Một dòng có nhiều cột NULL vẫn tính một lần. Các metric DeFi tùy chọn được phép NULL. |
| [Candle domain](../dbt/tests/assert_silver_candle_domain.sql) | Sai sàn, interval, biên OHLC, ngày UTC, lượng mua vượt tổng | Cần kết hợp test bắt buộc có giá trị trong YAML |
| [Metric status](../dbt/tests/assert_silver_metric_status.sql) | Trạng thái ngoài danh sách, số âm, `ok` thiếu số hoặc trạng thái khác vẫn có tổng | Trạng thái hợp lệ chưa xác nhận mapping đúng giao thức |
| [Preserves Bronze](../dbt/tests/assert_silver_preserves_bronze.sql) | Thiếu hoặc thừa khóa và sai khác các cột được so qua full outer join | Chỉ bảo vệ cột có trong phép so. Kiểm riêng công thức mới |
| [No unclosed candles](../dbt/tests/assert_no_unclosed_candles.sql) | Close time sau receipt hoặc sau [mốc tham chiếu UTC](../dbt/macros/reference_utc.sql) | `as_of_utc` giúp cố định mốc kiểm. Nó không đổi lịch sử snapshot hay lọc toàn lake |
| [1h so với 1d](../dbt/tests/assert_1h_reconciles_1d.sql) | Lệch OHLC hoặc tổng volume vượt 1e-8 trên ngày có 24 hàng và khớp ngày Binance | `warn` và lưu dòng lỗi. Inner join bỏ qua ngày thiếu một phía. Cần kiểm độ phủ riêng |

## Hai lớp kiểm tra độ mới

| Nguồn | Lớp 1 · thời gian nạp, cảnh báo / lỗi | Lớp 2 · tuổi dữ liệu theo mã, WARN / STALE |
|---|---|---|
| Binance 1h | 2 / 4 giờ | 2 / 4 giờ |
| Binance 1d và OKX 1d | 26 / 36 giờ | 30 / 48 giờ |
| DefiLlama bulk | 26 / 48 giờ | 30 / 48 giờ |

- **Lớp 1** · [dbt source freshness](../dbt/models/bronze/sources.yml) xét giá trị lớn nhất của `_ingested_at` từng nguồn. Hourly chỉ chọn Binance 1h. Daily kiểm cả bốn nguồn. Một phản hồi mới có thể chứa dữ liệu sự kiện cũ.
- **Lớp 2** · [ops_symbol_freshness](../dbt/models/ops/ops_symbol_freshness.sql) chỉ xét nến đã đóng. `latest_ts` vẫn là giờ mở. Với Binance và OKX 1d, `lag_hours` tính từ **00:00 UTC hôm sau**, khi kỳ đã kết thúc. Binance 1h vẫn tính từ giờ mở và DefiLlama từ 00:00 UTC ngày nhận snapshot. Số giờ nguyên phải vượt ngưỡng mới đổi mức. Có cấu hình nhưng thiếu mốc là `STALE`, không có cấu hình là `NOT_CONFIGURED`.
- **Đọc kết quả** · [ops_quality_summary](../dbt/models/ops/ops_quality_summary.sql) trả `HEALTHY` khi không có chuỗi stale. Vẫn có thể có WARN, giá hai sàn lệch nhau hoặc khoảng trống lịch sử. Watchdog kiểm thêm tuổi lần đánh giá và bản công bố. Lịch sử hồi cứu không làm mới mốc snapshot.

**Nến ngày** · Lúc 10:00 UTC ngày 28/12, nến 27/12 đã đóng 10 giờ nên là `FRESH`. Nếu nến gần nhất là 26/12 thì độ trễ là 34 giờ (`WARN`), còn 25/12 là 58 giờ (`STALE`). Nạp lại cùng nến cũ không làm giảm độ trễ. Khi thiếu đúng một kỳ, hệ thống vẫn cho phép chờ đến hết giờ thứ 30 sau lần đóng gần nhất.

**Nến giờ** · Lúc 09:00 UTC, ETH đã có nến 08:00, BTC dừng ở 05:00. Nếu nguồn vừa được nạp, lớp 1 có thể đạt. BTC có độ trễ 4 giờ nên vẫn là WARN. Nếu đến 10:00 không có thêm nến BTC thì độ trễ là 5 giờ và trạng thái đổi thành STALE.
