# Crypto & DeFi · từ một nến đóng đến quyết định công bố báo cáo

**Giá tăng mà phí của giao thức lại giảm. Có nên đưa tài sản này vào danh sách cần nghiên cứu?** Trước khi tính điểm, hãy kiểm tra hai con số có cùng phạm vi, cùng kỳ và đã được biết tại thời điểm lập báo cáo chưa. Nếu nguồn chỉ trả phí của một phần giao thức, việc cần làm đầu tiên là xác minh độ phủ.

Thư mục local mang tên `Stock_Prediction`. [Dự án](../../README.md) đang xây dựng kho dữ liệu crypto và DeFi cho 50 tài sản thuộc 5 nhóm. Case này theo [phiên bản 3c2691c](https://github.com/PhucTruong11/crypto-quantamental-pipeline/tree/3c2691cef325082e836fb0e190a2894925fb0ee4). Liên kết tương đối mở file ở nhánh đang đọc. **Đây là nghiên cứu theo mốc lịch sử.** Silver đã được triển khai sau mốc này. Đối chiếu [kiến trúc hiện tại](../architecture.md) trước khi dùng hướng dẫn vận hành.

```mermaid
flowchart TD
  A["01 · Tài sản, sàn, giao thức"] --> B["02 · Báo cáo nào có thể công bố?"]
  B --> C["03 · Khóa, cửa sổ và mẫu số"]
  C --> D["04 · Chọn công cụ theo tải"]
  D --> E["05 · API → Raw → Parquet → dbt Bronze"]
  E --> F["06 · Xử lý nến và snapshot"]
  F --> G{"07 · Đủ bằng chứng?"}
  G -->|Thiếu| H["Khoanh vùng và khôi phục"]
  G -.->|Đề xuất| I["Silver → Gold → báo cáo có độ phủ"]
  H --> F
  I --> J["08 · Đo chi phí và độ trễ trước khi mở rộng"]
```

## Chương

| Chương | Quyết định cần đưa ra |
| --- | --- |
| [01 · Domain](#01--một-mã-tài-sản-có-thể-chỉ-nhiều-đối-tượng-khác-nhau) | Token nào đại diện cho chain hoặc protocol nào? |
| [02 · Business question và insight](#02--từ-một-biến-động-trên-biểu-đồ-đến-quyết-định-điều-tra) | Tách biến động thật khỏi thay đổi phạm vi đo như thế nào? |
| [03 · Grain và metric](#03--chọn-grain-trước-khi-ghép-giá-với-dữ-liệu-giao-thức) | Ghép hai sàn và tính tỷ trọng mua chủ động ra sao? Có SQL mẫu. |
| [04 · Tech stack](#04--chọn-stack-cho-50-mã-và-một-máy-ghi) | Phần nào cần PostgreSQL, phần nào đọc file là đủ? |
| [05 · System architecture](#05--ai-giữ-dữ-liệu-ai-giữ-trạng-thái) | Tại sao có thể thấy file mới khi watermark còn cũ? |
| [06 · Ingestion và modeling](#06--theo-một-nến-btc-từ-api-đến-bảng-phân-tích) | Lần theo BTC từ API đến view và thiết kế bảng phân tích. |
| [07 · Chất lượng và phục hồi](#07--kiểm-tra-độ-đủ-đối-soát-và-khôi-phục) | Đọc báo cáo 50 mã, phân loại lỗi và kiểm tra replay. |
| [08 · Khi nào thay đổi](#08--khi-nào-cần-thay-đổi-kiến-trúc) | Khi nào nên cần đến orchestration, bảng giao dịch, streaming hay ML? |

## Đọc đúng mức độ hoàn thiện

- **Có mã tại mốc trên** gồm [ingestion](../../src/ingestion/batch_runner.py), [ghi lake](../../src/common/lake_writer.py), [state](../../sql/state/) và [4 view Bronze](../../dbt/models/bronze/). Xem [runbook](../ingestion_design.md) để đối chiếu cách vận hành.
- **Đã đo trong quá khứ** gồm [nghiệm thu ngày 05/12/2026](../reports/phase-1a-acceptance-2026-12-05.md) và thử nghiệm hiệu năng riêng trong runbook. Đây là kết quả của những cửa sổ cụ thể. Không suy ra độ mới của dữ liệu hôm nay.
- **Thiết kế tiếp theo** gồm [4 file Silver](../../dbt/models/silver/) và [9 file Gold](../../dbt/models/gold/) còn trống ở mốc này. Kiểm tra [kế hoạch test](../dbt/gold-plan.md) trước khi xây tiếp. Các ví dụ về báo cáo, xếp hạng và ML dưới đây là đề xuất, chưa có kết quả dự báo.

Nếu chỉ đang xử lý sự cố, mở chương 07 trước. Nếu đang cân nhắc thay stack, đọc số đo ở chương 04 rồi đối chiếu tiêu chí ở chương 08.


## 01 · Một mã tài sản có thể chỉ nhiều đối tượng khác nhau

Người đọc báo cáo muốn hiểu hoạt động của một hệ sinh thái có thay đổi cùng giá token hay không. Người phụ trách dữ liệu cần biết trước **giá của cặp nào, trên sàn nào, so với hoạt động của thực thể nào**. Sai một trong ba điều này vẫn có thể cho ra một biểu đồ rất đẹp.

```mermaid
flowchart LR
  U["Danh mục theo symbol"] --> B["binance_symbol"]
  U --> O["okx_inst_id nếu có"]
  U --> M["chain_name, tvl_slug, fees_slug"]
  B --> P["Giá và khối lượng spot USDT"]
  O --> R["Đối chiếu giá đóng ngày UTC"]
  M --> S{"Khớp đúng đối tượng?"}
  S -->|Có| F["TVL, fees, revenue theo trạng thái"]
  S -->|Thiếu hoặc mơ hồ| X["Giữ nguyên lý do thiếu"]
  P --> C["Báo cáo nghiên cứu dự kiến"]
  F --> C
  R --> C
  X --> C
```

### Ba loại thông tin cần giữ riêng

| Lớp | Ví dụ cụ thể | Hậu quả nếu bỏ mất ngữ cảnh |
| --- | --- | --- |
| Tài sản theo dõi | BTC trong [danh mục](../../dbt/seeds/dim_asset_universe.csv), kèm sector và trạng thái hoạt động | Dùng danh mục hôm nay để mô tả quá khứ có thể loại mất mã từng được theo dõi. Kiểm tra [lịch sử danh mục](../../sql/state/002_universe_history.sql). |
| Thị trường giao dịch | `BTCUSDT` ở Binance, `BTC-USDT` ở OKX. Nến 1 giờ và 1 ngày có cùng giờ mở lúc 00:00 UTC. | Join theo BTC và giờ mở sẽ nhân dòng nếu quên sàn hoặc khung nến. Giữ Binance làm chuỗi chính, OKX để kiểm tra. |
| Hoạt động kinh tế | TVL là giá trị tại một thời điểm. Fees và revenue là số tiền trong một khoảng, với hai định nghĩa riêng của nguồn. | Cộng TVL qua nhiều ngày hoặc cộng cửa sổ 24 giờ với 7 ngày làm đếm lặp. Tỷ lệ phí trên TVL cần cùng phạm vi thực thể. |

### Ba trường hợp có cùng ô trống trên dashboard

- **DOT** có thể có giá hợp lệ nhưng phản hồi danh sách chain đã rà soát thiếu dòng chính xác cho Polkadot relay chain. Không cộng các parachain thay cho relay chain.
- **METIS** xuất hiện ở nguồn phí nhưng thiếu ở nguồn revenue trong lần rà soát. Giữ phí nếu đạt điều kiện riêng. Đánh dấu từng cửa sổ revenue thiếu.
- **Một mã chưa cấu hình DefiLlama** vẫn có thể nằm trong báo cáo giá. Nếu người đọc yêu cầu báo cáo phí toàn danh mục, cần nêu cả số mã không được hỗ trợ.

Hai trường hợp đầu được ghi trong [chính sách nguồn](../../config/source_quality.yaml). Khi nguồn có lại bản ghi đúng, cần xét phản hồi mới. Đừng biến ghi chú của một ngày thành quy tắc loại mã vĩnh viễn.

### Thống nhất phạm vi trước khi dựng bảng

Với một báo cáo ngày D, nhóm nghiên cứu chọn mốc chốt UTC, danh sách tài sản có hiệu lực, thị trường spot USDT và hai kỳ so sánh. Nhóm dữ liệu trả kèm số tài sản đủ điều kiện cho từng chỉ số, thời điểm nhận và nguồn gốc. Khi đổi mapping từ chain sang protocol, đánh dấu điểm gãy trong chuỗi rồi so lại trên một phạm vi ổn định. Có thể tra cách chọn nguồn trong [provider](../../src/providers/market.py).

[Trở về mục lục chương](#chương)


## 02 · Từ một biến động trên biểu đồ đến quyết định điều tra

**Câu hỏi trọng tâm** — Với dữ liệu đã nhận trước giờ chốt T, tài sản nào có thay đổi giá 7 ngày khác hướng với phí 7 ngày so với tuần trước và đủ dữ kiện để chuyển cho người phân tích?

Đây là cách thiết kế báo cáo đề xuất. Với một snapshot DefiLlama duy nhất, ta mới kiểm tra được độ phủ của kỳ hiện tại. Muốn tính chênh lệch cần có thêm lần quan sát tương ứng của tuần trước.

```mermaid
flowchart TD
  A["Chọn tài sản, hai kỳ và giờ chốt T"] --> B{"Có hai nến ngày đóng đúng kỳ?"}
  B -->|Thiếu| X["Ghi lý do thiếu giá"]
  B -->|Đủ| C{"Phí hai kỳ đầy đủ, cùng đối tượng?"}
  C -->|Không| Y["Giữ báo cáo giá, loại khỏi so sánh phí"]
  C -->|Có| D{"Mẫu số dương và biết trước T?"}
  D -->|Không| Z["Gắn cờ và giải thích"]
  D -->|Có| E["So chiều thay đổi và kiểm tra nhóm ngành"]
  E --> F["Chuyển bằng chứng cho người phân tích"]
```

### Đặt câu hỏi theo người dùng

| Người sử dụng giả định | Câu hỏi có thể kiểm tra | Phản ứng khi có tín hiệu |
| --- | --- | --- |
| Phân tích ngành | Tăng trưởng phí của nhóm đến từ nhiều giao thức hay một giao thức lớn? | So tổng trên tập mã cố định với trung vị tăng trưởng từng mã. Báo cả số mã tham gia. |
| Người đọc báo cáo giá | Cú tăng có xuất hiện trên cả hai sàn ở cùng ngày UTC? | Xem chênh lệch đóng cửa, ngày listing và số cặp thiếu trước khi dẫn chứng. |
| Vận hành dữ liệu | Hôm nay tỷ lệ ô thiếu tăng vì đổi danh mục, nguồn thiếu thành phần hay lỗi parse? | So theo nguồn, trạng thái và phiên bản mapping. Chuyển cho đúng người phụ trách. |

### Ví dụ dựng riêng · cùng thay đổi giá, hai kết luận

Giả sử giá đóng tăng từ 100 lên 112 USDT. Cửa sổ phí 7 ngày trước là 1.000 USD. Cửa sổ mới trả về 600 USD.

1. Nếu cả hai kỳ đủ cùng thành phần, giá tăng 12% và phí giảm 40%. Đưa mã vào danh sách **cần giải thích**. Đối chiếu nhóm ngành, thay đổi biểu phí và sự kiện đặc biệt. Hai biến động trái chiều chưa chứng minh nguyên nhân.
2. Nếu 600 chỉ là `observed_partial_sum`, tổng kỳ mới là `NULL`. Một thành phần thiếu có thể đóng góp 500 USD và làm tổng thực tăng lên 1.100 USD. Tạm ẩn phần trăm thay đổi phí, giữ giá và chuyển sang kiểm tra nguồn.
3. Nếu kỳ trước có phí hợp lệ bằng 0, báo chênh lệch tuyệt đối và ghi tỷ lệ không xác định. Tránh chia cho một hằng số nhỏ tự đặt.

Chốt hai khoảng phí liền kề, không chồng lấn. Xác minh cách nguồn xác định cuối kỳ. Hai lần gọi cách nhau bảy ngày nhưng lệch giờ cập nhật có thể chưa tạo hai tuần khớp nhau.

### Insight có thể rút ra từ lần nghiệm thu 05/12/2026

Theo [báo cáo từng mã](../reports/phase-1a-acceptance-2026-12-05.md), **243 + 25 + 4 + 1 + 77 = 350** ô, lần lượt là `ok`, `partial`, `source_unavailable`, `unavailable` và `not_configured`.

| Phép đo | Kết quả | Dùng để quyết định |
| --- | --- | --- |
| Độ phủ trên toàn bộ 50 × 7 ô | 243/350 = 69,43% | Công bố phạm vi thực tế cho người đọc |
| Độ phủ trên các ô có cấu hình | 243/(350 − 77) = 89,01% | Điều tra 30 ô đã cấu hình mà chưa hoàn chỉnh |
| Độ phủ của riêng phép so hai kỳ | Cần giao của các mã có đủ cả hai kỳ, giá và mapping | Chưa thể suy ra từ hai tỷ lệ trên |

Nếu ưu tiên mở rộng danh mục, kiểm tra khả năng hỗ trợ 11 mã chưa cấu hình. Nếu ưu tiên cải thiện báo cáo hiện hữu, xem 25 ô partial trước. Lọc **đúng metric và kỳ** — trong mẫu, AAVE có TVL nhưng phí thiếu thành phần. Không loại toàn bộ mã khỏi mọi báo cáo.

[Trở về mục lục chương](#chương)


## 03 · Chọn grain trước khi ghép giá với dữ liệu giao thức

Tại 00:00 UTC có thể có đồng thời một dòng Binance 1h, một dòng Binance 1d và một dòng OKX 1d cho BTC. Nếu nối cả ba với một snapshot ngày, tổng phí có thể tăng gấp ba. Xác định một dòng đại diện cho điều gì trước khi chọn khóa.

```mermaid
flowchart LR
  A["Binance 1h"] --> B["24 giờ đủ → OHLCV ngày"]
  B -->|So cùng sàn| C["Binance 1d"]
  D["OKX 1Dutc"] -->|So cặp ngày| C
  C --> E["Một giá chính mỗi mã và ngày"]
  F["Snapshot DefiLlama"] --> G["Lọc trạng thái và thời điểm nhận"]
  E --> H["Đề xuất · bảng phân tích ngày"]
  G --> H
```

| Dữ liệu | Khóa hoặc phạm vi | Kiểm tra bắt buộc |
| --- | --- | --- |
| Nến | `symbol, venue, interval, bar_ts` với `bar_ts` là giờ mở UTC | Đóng nến rồi mới dùng. Giữ đơn vị tài sản gốc ở `volume` và USDT ở `quote_asset_volume`. |
| Snapshot | `symbol, snapshot_dt` | Một dòng rộng chứa 7 metric. Giữ `metrics_json` và `tvl_source_kind`. Khi chuyển thành dòng dọc cần thêm tên metric gồm kỳ. |
| Trạng thái nạp | `symbol, dataset` trong phạm vi lake và cấu hình state | Kiểm tra từng mã. Mốc mới nhất của BTC không đại diện cho ETH. |
| Kết quả báo cáo đề xuất | `symbol, report_date, as_of, version` | Chỉ một giá chính và tối đa một snapshot hợp lệ cho một lần công bố. Ghi riêng thời điểm hiệu lực và thời điểm nhận. |

#### Tỷ trọng mua chủ động cần trọng số nào?

Tính trên Binance theo khối lượng định giá USDT. Hai giờ minh họa có 9/10 và 90/900. Trung bình hai tỷ lệ là 50%, còn tỷ trọng trên toàn bộ giao dịch là **99/910 ≈ 10,88%**. Giờ có khối lượng lớn quyết định hầu hết kết quả. Nếu mẫu số là 0, giữ NULL. Nếu thiếu đầu vào, công bố độ phủ cùng quy tắc xử lý.

```sql
WITH hourly(symbol, buy_quote, total_quote) AS (
  VALUES ('A', 9, 10), ('A', 90, 900), ('B', 0, 0),
         ('C', NULL, 100), ('C', 5, 10)
)
SELECT symbol, count(*) AS bars, count(buy_quote) AS observed,
       CASE WHEN count(buy_quote) = count(*) AND count(total_quote) = count(*)
            THEN round(100.0 * sum(buy_quote) / nullif(sum(total_quote), 0), 2)
       END AS buy_pct
FROM hourly GROUP BY symbol ORDER BY symbol
```

DuckDB trả A = 10,88%, B và C = NULL vì hai lý do khác nhau. Truy vấn giả định đã kiểm tra đủ mốc giờ trước đó. Một giờ mất cả dòng sẽ không được `count(*)` nhìn thấy. Trên OKX, giữ trống các trường taker không được nguồn cung cấp.

#### So khớp giá và đo độ phủ là hai phép kiểm tra

[Hàm reconcile](../../src/providers/market.py) so phần giao hai tập thời gian của từng mã. SQL minh họa dưới đây bổ sung các dòng một phía để người đọc thấy rõ mẫu số. Giả định hai đầu vào đều là giá đóng spot USDT dương, duy nhất theo mã và ngày UTC.

```sql
WITH bn(symbol, d, px) AS (
  VALUES ('A', DATE '2026-12-01', 100), ('B', DATE '2026-12-01', 100),
         ('C', DATE '2026-12-01', 100)
), okx(symbol, d, px) AS (
  VALUES ('A', DATE '2026-12-01', 101), ('B', DATE '2026-12-01', 98),
         ('D', DATE '2026-12-01', 102)
)
SELECT symbol, d, 100.0 * abs(bn.px - okx.px) / nullif(bn.px, 0) AS diff_pct,
       CASE WHEN bn.px IS NULL THEN 'missing_primary'
            WHEN okx.px IS NULL THEN 'missing_check'
            WHEN 100 * abs(bn.px - okx.px) > bn.px THEN 'review'
            ELSE 'within_threshold' END AS decision
FROM bn FULL OUTER JOIN okx USING (symbol, d)
ORDER BY symbol
```

A đúng 1% nên nằm trong ngưỡng. B lệch 2% cần xem xét. C và D thiếu một phía. Tỷ lệ vượt ngưỡng là **1/2 cặp đã khớp**. Muốn bắt cả ngày vắng hai sàn, tạo lịch kỳ vọng theo listing và mapping rồi nối trái vào hai nguồn.

Đối chiếu [schema](../../src/ingestion/schemas.py), [view giá giờ](../../dbt/models/bronze/brz_ohlcv_1h.sql), [view snapshot](../../dbt/models/bronze/brz_defillama_daily.sql) và [ngưỡng cấu hình](../../config/pipeline.yaml).

[Trở về mục lục chương](#chương)


## 04 · Chọn stack cho 50 mã và một máy ghi

Bài toán hiện tại có hai kiểu tải khác nhau. Phiên nạp đầu đọc lịch sử dài, còn những lượt sau thường sửa một vài ngày gần đây. Chi phí của việc cập nhật một phân vùng, kiểm chứng và phát lại quan trọng hơn số dòng tổng cộng.

```mermaid
flowchart LR
  A["API phân trang, định dạng khác nhau"] --> B["Python và HTTPX"]
  B --> C["Raw · JSONL.gz"]
  B --> D["PyArrow · Decimal và Parquet"]
  D --> E["DuckDB và dbt · SQL kiểm tra"]
  F["PostgreSQL · khóa và watermark"] --> B
  D -->|Audit trước khi ghi nhận| F
```

### Mỗi công nghệ giải quyết ràng buộc nào?

| Quyết định hiện tại | Vì sao hợp với trường hợp này | Giá phải trả và phương án thay thế |
| --- | --- | --- |
| [Python và HTTPX](../../src/providers/market.py) | Hai sàn có hướng phân trang và quy ước đóng nến khác nhau. Cần ghi cả phản hồi bị giới hạn tốc độ. | Phải tự quản retry và tiến độ cursor. Nếu dùng connector có sẵn, kiểm tra khả năng giữ receipt gốc và phát lại lỗi trước. |
| Raw nén và checksum | Điều tra lỗi parser sau khi API đã thay đổi. Replay dùng lại chính phản hồi ban đầu. | Mất thêm dung lượng. Chọn thời hạn lưu theo cửa sổ cần tái hiện. Chỉ giữ bảng cuối sẽ mất dấu dữ liệu đã sửa. |
| [PyArrow và Parquet](../../src/common/lake_writer.py) | Ghi có kiểu, giữ độ chính xác số và đọc theo cột, tách theo ngày UTC. Nhiều mã cùng ngày dùng chung file. | Sửa một mã có thể phải ghi lại file của cả ngày. Đo byte ghi lại trên mỗi dòng thay đổi. |
| [DuckDB và dbt](../../dbt/dbt_project.yml) | SQL đọc file ngay trên máy. View Bronze công bố tên cột cố định cho bước sau và test khóa. | View đọc lại file có thể tốn chi phí khi nhiều truy vấn lặp. Đo thời gian đọc và số phiên đồng thời trước khi vật hóa. |
| [PostgreSQL](../../src/ingestion/state_store.py) | Cần trạng thái bền vững theo task, khóa phối hợp và lịch sử để phục hồi. | Có thêm dịch vụ phải vận hành. Với bản chạy một lần trên dữ liệu bất biến, manifest đơn giản có thể đủ. |

Kiểm tra [phụ thuộc](../../requirements.txt) khi tái hiện. Một package có mặt trong danh sách cài đặt chưa chứng minh hệ thống đã dùng nó để phục vụ người đọc.

### Đọc benchmark theo tải

[Runbook ngày 13/12/2026](../ingestion_design.md) so hai phiên bản trên BTC, ETH, SOL, AAVE và UNI trong môi trường riêng, runtime 1 CPU và 1 GiB RAM, PostgreSQL 17 giới hạn 384 MiB. Thời gian đo từ `run()` gồm cả HTTP, xử lý, file, audit và state.

| Luồng | Trước → sau | Cách dùng kết quả |
| --- | --- | --- |
| Nạp ban đầu | 30,529 → 33,697 giây | Chậm hơn 10,4%. Kiểm tra chi phí khởi tạo nếu thường xây lại lake. |
| Nạp thêm 3 giờ | 9,942 → 7,980 giây | Nhanh hơn 19,7%. Đây là luồng nên đo lặp nếu chạy mỗi giờ. |
| Backfill, trung vị 3 ngày thử riêng | 9,824 → 7,659 giây | Giảm 22%. Giữ kiểm tra watermark sau khi ghi dữ liệu cũ. |
| Replay lần cuối | 5,965 → 4,090 giây | Giảm 31,4%. Quan trọng hơn, state bản sửa ghi nhận đúng 0 dòng ghi mới. |

Hai bản cùng đạt 4.870 dòng cuối, 37.095 giá trị số khớp nguồn và 20 watermark sau kiểm tra. Mỗi cửa sổ chỉ đo một lượt mỗi bản, mạng có ảnh hưởng. Chưa có p95 của 50 mã hoặc thời gian toàn DAG. Khi quyết định tăng tài nguyên, đo tách thời gian HTTP, chờ khóa, ghi lại file, audit và SQL trên cùng tập Raw.

[Trở về mục lục chương](#chương)


## 05 · Ai giữ dữ liệu, ai giữ trạng thái?

**Một file đã xuất hiện trong Bronze có đủ để cập nhật dashboard?** Writer thay file riêng lẻ, audit kiểm tra tập dữ liệu và PostgreSQL ghi nhận tiến độ theo task. Ba mốc đó có thể khác nhau khi xảy ra lỗi.

```mermaid
flowchart TB
  subgraph Source["Nguồn"]
    B["Binance · giờ và ngày"]
    K["OKX · ngày UTC"]
    D["DefiLlama · bốn phản hồi bulk"]
  end
  subgraph Job["Batch Python"]
    J["Chọn job, universe và cutoff"]
    P["Fetch hoặc replay"]
    V["Parse, kiểm tra khóa và thời gian"]
    W["Gộp theo dataset và ngày"]
    A["Audit và đối chiếu"]
  end
  subgraph Lake["Lake local"]
    R["Raw và manifest"]
    Q["Quarantine"]
    L["Bronze Parquet"]
  end
  S[("PostgreSQL · run, task, watermark")]
  B --> P
  K --> P
  D --> P
  S -->|Đọc tiến độ| J --> P
  P -->|Lưu trước khi parse| R
  R -->|Replay| P
  P --> V --> W --> L
  V -->|Dòng vi phạm| Q
  L --> A -->|Ghi trạng thái từng task| S
  L --> T["DuckDB · 4 view dbt Bronze"]
  T -.-> N["Đề xuất · Silver, Gold và phiên công bố"]
```

### Lần theo đường đọc và ghi

1. [Batch runner](../../src/ingestion/batch_runner.py) chọn khoảng dữ liệu riêng cho mỗi cặp mã và dataset. Nhiều yêu cầu mạng có thể chạy song song. [Cấu hình](../../config/pipeline.yaml) đặt tối đa 6 worker cho provider.
2. Writer phối hợp khóa file với khóa advisory theo phiên PostgreSQL và kiểm tra định danh lake. Mục tiêu là một writer cho phạm vi được bảo vệ. Hai tiến trình tự ghi Parquet bên ngoài cơ chế này có thể làm mất cập nhật của nhau.
3. [Lake writer](../../src/common/lake_writer.py) gộp dữ liệu cùng `dataset × ngày UTC`, ghi file tạm, đồng bộ rồi thay `bronze/<dataset>/dt=YYYY-MM-DD/part-0.parquet`. Từng lần thay chỉ bảo vệ một file trên filesystem tương ứng.
4. Sau audit, [state store](../../src/ingestion/state_store.py) ghi nhận task và tiến độ. Đọc [DDL](../../sql/state/001_ingestion_state.sql) để hiểu vì sao ngày chốt job, thời điểm nhận và watermark có vai trò khác nhau.
5. [Macro đọc lake](../../dbt/macros/read_lake_parquet.sql) giới hạn dataset và đọc phân vùng Hive. Bốn view chiếu cột rõ ràng. Reader truy cập trực tiếp có thể thấy file đã thay trước khi toàn bộ run kết thúc.

### Phân biệt lịch dự kiến với lịch đã triển khai

`hourly` lấy Binance 1h. `daily` lấy hai bộ nến ngày và snapshot. `all` kết hợp cả hai. `backfill` có phạm vi một dataset nến được chọn. Cấu hình ghi phút 05 mỗi giờ và 00:15 UTC hằng ngày. [DAG kiểm tra nền tảng](../../infra/dags/crypto_quant_platform_check.py) đặt `schedule=None`. Chưa có bằng chứng ở phiên bản này về một DAG nạp tự động theo hai lịch trên.

### Nếu phải phục vụ báo cáo nhất quán

**Đề xuất** ghi vào đường dẫn có phiên bản bất biến, lưu manifest liệt kê chính xác các file, mapping, cutoff và kết quả kiểm tra. Sau khi đạt điều kiện của từng báo cáo, đổi một con trỏ phiên công bố trong giao dịch. Reader lấy mã phiên một lần và dùng xuyên suốt truy vấn. Giữ phiên trước để quay lại khi phát hiện sai.

Chỉ lưu `run_id` bên cạnh một đường dẫn luôn bị ghi đè sẽ không tái tạo được bản cũ. Với một nhà phân tích đọc sau khi batch hoàn thành, có thể bắt đầu bằng cách tách thời gian đọc và ghi, ghi rõ giới hạn này trong quy trình.

[Trở về mục lục chương](#chương)


## 06 · Theo một nến BTC từ API đến bảng phân tích

### Bắt đầu bằng bốn mốc thời gian

Giả sử job hourly chốt lúc **11:00 UTC ngày 13/12/2026**, watermark Binance 1h của BTC là 07:00. Mốc này lưu **giờ mở** của nến cuối đã ghi nhận thành công. [Cấu hình](../../config/pipeline.yaml) cho lookback 3 giờ. Khi không chỉ định đầu cửa sổ, [make_context](../../src/ingestion/batch_runner.py) lấy giá trị nhỏ hơn giữa `watermark − lookback` và `end − step`.

```mermaid
flowchart LR
  A["04, 05, 06, 07 · đọc lại"] --> B["08, 09, 10 · ba nến mới"]
  B --> C["11:00 · biên phải loại trừ"]
  C --> D["11:05 · ví dụ thời điểm nhận"]
  D --> E{"Kiểm tra và audit đạt?"}
  E -->|Có| F["Watermark 10:00"]
  E -->|Không| G["Giữ mốc cũ để kiểm tra"]
```

Cửa sổ `[04:00, 11:00)` có bảy mốc, trong đó bốn mốc được đọc lại vì gồm chính 07:00. Thu đủ ở cả 5 mã sẽ có 15 nến mới và 20 nến cũ cần so. Lần khởi tạo dùng 168 giờ hoặc 365 ngày. Nến ngày có lookback 5 ngày. Nếu nguồn sửa nến 02:00, lần này sẽ bỏ qua. Cần đối soát sâu hơn và backfill giới hạn theo khoảng bị ảnh hưởng.

### Từ phản hồi đến dòng có kiểu

| Bước | Hợp đồng cần giữ | Lỗi dễ lọt |
| --- | --- | --- |
| Phân trang | Binance tiến theo bước nến, biên cuối yêu cầu đến `end − 1 ms`. OKX đi lùi theo mốc nhỏ nhất. Kiểm cursor có tiến và giới hạn số trang. | Lặp trang nhưng vẫn nhận HTTP 200. |
| Raw | Lưu envelope JSONL.gz gồm body mã hóa base64, SHA-256 của byte sau giải mã HTTP, trước parse và metadata lần nhận. | Ghi lại JSON sau khi parse có thể đổi biểu diễn số. Bỏ HTTP 429 làm mất dấu retry. |
| Giờ đóng | Binance 12 trường, timestamp đóng bằng giờ mở cộng bước trừ 1 ms. Receipt phải muộn hơn mốc đóng. OKX 9 trường, `1Dutc`, `confirm=1`, receipt từ biên kết thúc trở đi. | Dùng ngày theo múi giờ khác hoặc lấy nến đang hình thành. |
| Giá và lượng | OHLC dương, `low ≤ min(open, close) ≤ max(open, close) ≤ high`. Lượng hữu hạn, không âm. So lượng taker với tổng cùng đơn vị. Lưu Decimal(38,18). | Ép float trước Decimal hoặc so BTC với USDT. Quá 20 chữ số phần nguyên cần xử lý riêng. |
| Truy vết | Giữ `_ingested_at` theo receipt gốc, `_run_id`, `_raw_file`, `_body_sha256`. | Gán giờ replay làm receipt mới có thể khiến dữ liệu cũ thắng bản điều chỉnh. |

Xem [Raw](../ingestion_design.md#xem-raw-btc), [provider](../../src/providers/market.py), [validator](../../src/ingestion/validator.py) và [schema](../../src/ingestion/schemas.py). Nếu nhà cung cấp hoán đổi vị trí hai trường số, cả hai vẫn có thể hợp lệ về kiểu. Cần giữ fixture theo phiên bản payload, thử bất biến chéo và đối chiếu rollup trước khi đổi parser.

### Xử lý trùng và sửa dữ liệu đến muộn

Trong **cùng batch**, ba bản A, A, B có cùng khóa nhưng B khác giá khiến khóa bị xung đột. Cách an toàn là đưa cả nhóm vào quarantine. Khi thiếu mốc giờ hoặc có dòng bị loại, các dòng hợp lệ vẫn có thể xuống Bronze nhưng task lỗi không tiến watermark. Nếu mốc cuối mà nguồn trả về trễ hơn kỳ đóng kỳ vọng quá 3 giờ theo cấu hình, validator gắn trạng thái `stale` và không trả dòng để ghi.

Giữa **hai lần nhận**, [merge](../../src/common/lake_writer.py) xét thứ tự receipt.

| Dòng đến so với dòng đã lưu | Hành vi |
| --- | --- |
| Receipt cũ hơn | Bỏ qua, kể cả khi replay chạy hôm nay |
| Cùng receipt và cùng nội dung | Giữ nguyên |
| Cùng receipt nhưng giá khác nhau | Báo xung đột vì không xác định được phiên bản thắng |
| Receipt mới hơn, nghiệp vụ giữ nguyên | Làm mới metadata, phân biệt với thêm nến |
| Receipt mới hơn, nghiệp vụ thay đổi | Thay bản hiện hành, xác định các báo cáo sử dụng kỳ bị sửa |

**Ví dụ đề xuất cho downstream** — Nếu giá đóng ngày D được điều chỉnh, lợi suất một ngày của D và D+1 có thể cùng đổi. Cửa sổ 7 ngày kéo theo các ngày kế tiếp tùy công thức. Xây lại theo phạm vi phụ thuộc của metric, tránh chỉ sửa đúng partition nguồn.

### Nhánh DefiLlama và đường đi tiếp theo

Snapshot lấy ngày UTC theo lần nhận muộn nhất của nhóm phản hồi protocols, chains, fees, revenue. Nếu ba phản hồi đến trước nửa đêm và một đến sau, giữ chi tiết nguồn để nhận ra độ lệch. Với JUP trong [lượt nghiệm thu](../reports/phase-1a-acceptance-2026-12-05.md), phí 24h partial nhưng 7d và 30d đủ. Không suy ra phí một ngày bằng cách chia phí tuần cho bảy.

| Lớp | Đầu vào → đầu ra | Điều kiện chuyển tiếp |
| --- | --- | --- |
| [Bronze hiện có](../../dbt/models/bronze/) | Parquet → `brz_ohlcv_1h`, `brz_ohlcv_1d`, `brz_okx_ohlcv_1d`, `brz_defillama_daily` | Kiểm schema, ngày partition và khóa. View đọc từ macro. |
| [Silver đề xuất](../../dbt/models/silver/) | `ref('brz_ohlcv_1d')` → `stg_ohlcv_1d` và nhánh riêng cho OKX, 1h, fundamental | Chuẩn hóa thời gian, đơn vị, trạng thái từng metric. Giữ cờ thiếu và cờ so sàn. |
| [Gold đề xuất](../../dbt/models/gold/) | `fact_price_daily`, `fact_protocol_fundamental`, `feature_orderflow_1h` → phân tích theo kỳ | Tránh nhân dòng, kiểm phiên bản mapping, lọc theo thời điểm đã biết dữ liệu, công bố kèm độ phủ. |

Bronze hiện giữ bản thắng theo khóa. Muốn tái tạo báo cáo như lúc 11:05 sau khi đã nhận correction 12:00, cần các phiên đã lưu hoặc dựng lại từ Raw đúng receipt. Lọc bản hiện hành theo `_ingested_at <= cutoff` có thể làm biến mất cả dòng cũ.

[Trở về mục lục chương](#chương)


## 07 · Kiểm tra độ đủ, đối soát và khôi phục

### Đọc kết quả nghiệm thu theo đúng cửa sổ

[Báo cáo ngày 05/12/2026](../reports/phase-1a-acceptance-2026-12-05.md) lấy giờ từ 28/11/2026 02:00 đến trước 05/12/2026 02:00 UTC. Nến ngày từ 05/12/2025 đến trước 05/12/2026 theo UTC. Snapshot nhận ngày 05/12/2026.

| Dataset | Phép tính độc lập | Dòng |
| --- | --- | ---: |
| Binance 1h | 50 × 168 | 8.400 |
| Binance 1d | 50 × 365 | 18.250 |
| OKX 1d | 46 × 365 + 158 ngày TAO | 16.948 |
| DefiLlama | 50 × 1 snapshot | 50 |
| Tổng | 43.598 nến và 50 snapshot | 43.648 |

OKX chưa cấu hình CAKE, RUNE, FET. Với TAO có 207 ngày trước listing. Việc coi `50 × 365` là số dòng bắt buộc cho OKX sẽ tạo 1.302 cảnh báo thiếu sai. Ngày niêm yết đầu tiên có thể chỉ có một phần thời gian giao dịch.

```mermaid
flowchart TD
  A["200 task dự kiến"] --> B["3 chưa cấu hình"]
  A --> C["197 OK và 197 watermark"]
  C --> D["Audit file, khóa và ngày partition"]
  D --> E["300 ngày đủ 24 giờ · 0 lệch"]
  D --> F["16.948 cặp liên sàn · 11 vượt ngưỡng"]
  D --> G["350 ô metric · 243 đầy đủ"]
  F --> H["Nguồn còn cần review"]
  G --> H
```

### Đọc riêng ba loại trạng thái

1. **Tiến độ nạp** — [Runner](../../src/ingestion/batch_runner.py) tính `100 × (ok + empty) / (expected − not_configured)`. Trong lần này 197/197 đạt. Ngưỡng cấu hình 90%. Lỗi, task ngoài nhóm hợp lệ hoặc thiếu ngưỡng vẫn có thể khiến run `partial`. Chỉ task `ok` có mốc hợp lệ mới tiến watermark. Khi không có task cấu hình, nhánh mặc định trả 100%, cần hiển thị cả số task.
2. **Tính nhất quán dữ liệu** — [Rollup](../../src/providers/market.py) chỉ kiểm ngày có đủ 24 giờ và nến ngày tương ứng. Lấy open đầu, high lớn nhất, low nhỏ nhất, close cuối, cộng riêng volume gốc và quote. Lệch tuyệt đối trên `1e-8` mới tính mismatch. Cửa sổ bắt đầu 02:00 nên chỉ có 6 ngày trọn vẹn × 50 mã. Ngày thiếu giờ không được tính là đạt.
3. **Khả năng dùng cho phân tích** — 11/16.948 cặp vượt 1% cần xem xét. Rerun chỉ so 282 cặp và có 1 cặp vượt ngưỡng. Muốn kết luận 10 cặp đã hết lệch phải kiểm lại đúng khóa cũ. Giữ giá Binance, kiểm tra hai nguồn trước khi kết luận. Xét riêng [độ phủ từng metric](#02--từ-một-biến-động-trên-biểu-đồ-đến-quyết-định-điều-tra).

### Điều tra theo dấu hiệu

| Dấu hiệu | Kiểm tra đầu tiên | Điều kiện đóng sự cố |
| --- | --- | --- |
| File mới nhưng state cũ | Xác minh lake, run, phân vùng và task. Có thể job dừng giữa replace và commit. | Retry cùng cửa sổ có đúng tập khóa, không trùng, audit đạt rồi mới xác nhận mốc. |
| Có giá mới nhất nhưng thiếu giờ giữa chuỗi | Dựng lưới giờ kỳ vọng sau listing. Kiểm cursor, quarantine và Raw. | Đối chiếu lại đúng khoảng, gồm hai biên. MAX timestamp một mình không chứng minh chuỗi đầy đủ. |
| Nến cũ hoặc thiếu snapshot | Đối chiếu [freshness](../../src/ingestion/audit.py) với kỳ đã đóng và ngày UTC, xem cấu hình lag 3 giờ. | Nguồn đã đủ đúng kỳ và task phản ánh đúng trạng thái. Lần chạy lại hôm nay không làm nến cũ thành mới. |
| Hash file đổi khi chạy lại | So khóa, số và hash nghiệp vụ loại metadata. Phân biệt correction với refresh receipt. | Có thể giải thích từng sai khác và truy ngược được phản hồi. |
| Một metric partial | Mở thành phần thiếu và mapping trong snapshot. | Giữ NULL ở tổng, chỉ phục hồi metric sau khi đủ bằng chứng. |

**Thử lỗi đã ghi nhận** — Với BTC 4 giờ, sự cố sau ghi Bronze để lại 4 dòng bền vững và watermark NULL. Retry vẫn có 4 dòng, 0 trùng, sau đó mới xác nhận watermark. Với replay vào lake rỗng, 203 body qua checksum, gồm 3 phản hồi HTTP 429 trong lịch sử. Replay gọi 0 HTTP, khớp cả 4 hash nghiệp vụ và 197 watermark.

Ba test SQL bổ sung kiểm tra [khóa nến](../../dbt/tests/assert_brz_candle_keys.sql), [khóa snapshot](../../dbt/tests/assert_brz_snapshot_keys.sql) và [ngày phân vùng](../../dbt/tests/assert_brz_partition_dates.sql). Khi đưa báo cáo vào sử dụng, nên kiểm thêm độ phủ riêng của báo cáo trước khi đổi phiên đọc.

[Trở về mục lục chương](#chương)


## 08 · Khi nào cần thay đổi kiến trúc?

Bước có giá trị gần nhất là hoàn thiện một đường đọc từ nến Binance và đối chiếu OKX đến báo cáo ngày có độ phủ. Với câu hỏi phân kỳ giá và phí, cần thêm lịch sử snapshot đúng thời điểm. Thêm tài nguyên tính toán không thể tạo lại một giá trị nguồn chưa từng được thu.

```mermaid
flowchart TD
  A["Báo cáo không đáp ứng yêu cầu"] --> B{"Vướng ở đâu?"}
  B -->|Thiếu bằng chứng| C["Sửa mapping, hợp đồng và lịch sử"]
  B -->|Nạp chậm| D["Tách thời gian mạng, ghi, audit"]
  B -->|Đọc chậm| E["Đo truy vấn và số phiên"]
  B -->|Đọc lẫn phiên| F["Công bố bản bất biến"]
  D --> G{"Tải vẫn vượt ngân sách?"}
  E --> G
  F --> G
  G -->|Có| H["Thử phương án thay thế trên cùng Raw"]
  G -->|Không| I["Giữ stack, theo dõi lại"]
```

### Bảng ra quyết định đề xuất

| Tín hiệu đã đo hoặc yêu cầu mới | Thử nhỏ trước | Chỉ mở rộng khi nào? |
| --- | --- | --- |
| Người đọc cần báo cáo đúng giờ, nhiều bước phụ thuộc | Ghi thời điểm nguồn sẵn sàng, thời điểm hoàn tất từng dataset và thời điểm báo cáo đọc được. | Cân nhắc DAG Airflow khi cần quản lý lịch, retry, backfill và phụ thuộc nhiều job. Giữ khóa writer, kiểm tra lại khả năng chạy lặp và chi phí dịch vụ. |
| HTTP 429 tăng khi mở rộng danh mục | Đo số request thành công trên từng endpoint, giảm đồng thời, dùng bulk và lưu lại Raw. | Đánh giá nguồn dữ liệu khác nếu hạn mức vẫn thấp hơn nhu cầu. Đối chiếu đơn vị, thời gian, quyền dùng và lịch sử trước khi chuyển. |
| Ghi lại file quá nhiều hoặc nhiều writer đụng cùng ngày | Gộp một lần cho mỗi ngày, đo thời gian chờ khóa, byte ghi lại và sự cố đọc lẫn phiên. | Thử Iceberg với catalog như Lakekeeper nếu cần nhiều writer hoặc lịch sử snapshot bảng. Vẫn cần quy tắc công bố nhất quán giữa nhiều bảng. |
| Phân tích ngày chậm | Đo scan theo ngày và cột, tạo bảng tổng hợp cho truy vấn lặp. | Thử ClickHouse cho tải đọc đồng thời. Thử Spark nếu phép biến đổi lớn vượt RAM hoặc thời hạn của một máy sau tối ưu. So cả chi phí vận hành. |
| Cần phát hiện bất thường trong vài giây | Xác minh nguồn có giao dịch theo sự kiện. Định nghĩa ID, thời gian sự kiện, độ trễ chấp nhận và cách sửa cảnh báo. | Thử Kafka hoặc Redpanda khi cần replay cho nhiều consumer. Đánh giá Flink khi cửa sổ có trạng thái và dữ liệu đến muộn vượt khả năng consumer hiện tại. |
| Muốn đưa feature vào ML | Lưu thời điểm thông tin khả dụng, phiên bản mapping, tập mã theo ngày và lịch sử correction. | Thử feature store khi nhiều mô hình cần chung định nghĩa offline và online. Chỉ đưa vào sử dụng sau khi kiểm tra cùng entity và mốc thời gian cho ra cùng feature. |

Các nhánh trên là tiêu chí thiết kế. Đối chiếu [kế hoạch Airflow](../airflow_orchestration_design.md), [thiết kế streaming](../kafka_streaming_design.md) và [hướng dẫn Silver](../dbt_medallion_design.md) khi chọn phạm vi.

### Một phép thử trước khi thay stack

Giả sử người đọc cần phiên báo cáo trước **00:30 UTC**. Nếu job ngày bắt đầu 00:15 thì còn 15 phút cho cả thu thập, kiểm tra, tạo bảng và công bố. Đây là mục tiêu minh họa do người sử dụng cần chốt.

1. Đo theo nhiều ngày trên cùng danh mục, tách lần nạp đầu, incremental và backfill. Ghi p50, p95, tỷ lệ đúng hạn, RAM đỉnh và số phút cần can thiệp thủ công. Đánh dấu riêng ngày nguồn sẵn sàng muộn.
2. Phát cùng Raw qua hai thiết kế trong môi trường riêng để đo phần xử lý. Đo độ trễ thật của nguồn riêng vì replay không có mạng.
3. So tập khóa hai chiều, OHLCV, trạng thái metric, số ngày đủ điều kiện, cờ lệch sàn và watermark. Thử dừng sau thay file và trước ghi state. Giữ phiên cũ nếu lệch nghiệp vụ không giải thích được.
4. Với ML dự kiến, giả sử feature chốt 00:30 nhưng snapshot tới 00:40. Chỉ dùng phiên đã biết trước 00:30 và còn trong giới hạn tuổi dữ liệu, hoặc báo thiếu. Khi đánh giá theo thời gian, loại các mẫu train có cửa sổ nhãn chồng sang kỳ kiểm thử.

**Thứ tự thực hiện đề xuất** — Hoàn thành Silver 1d và kiểm tra grain, thêm bảng đối soát và báo cáo độ phủ, thu đủ hai kỳ phí, sau đó mới đánh giá tự động hóa và mô hình. Mỗi bước trả lời thêm một câu hỏi cụ thể cho người đọc.

[Trở về mục lục chương](#chương)
