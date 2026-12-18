# 01 · Một mã tài sản có thể chỉ nhiều đối tượng khác nhau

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

## Ba loại thông tin cần giữ riêng

| Lớp | Ví dụ cụ thể | Hậu quả nếu bỏ mất ngữ cảnh |
| --- | --- | --- |
| Tài sản theo dõi | BTC trong [danh mục](../../../dbt/seeds/dim_asset_universe.csv), kèm sector và trạng thái hoạt động | Dùng danh mục hôm nay để mô tả quá khứ có thể loại mất mã từng được theo dõi. Kiểm tra [lịch sử danh mục](../../../sql/state/002_universe_history.sql). |
| Thị trường giao dịch | `BTCUSDT` ở Binance, `BTC-USDT` ở OKX. Nến 1 giờ và 1 ngày có cùng giờ mở lúc 00:00 UTC. | Join theo BTC và giờ mở sẽ nhân dòng nếu quên sàn hoặc khung nến. Giữ Binance làm chuỗi chính, OKX để kiểm tra. |
| Hoạt động kinh tế | TVL là giá trị tại một thời điểm. Fees và revenue là số tiền trong một khoảng, với hai định nghĩa riêng của nguồn. | Cộng TVL qua nhiều ngày hoặc cộng cửa sổ 24 giờ với 7 ngày làm đếm lặp. Tỷ lệ phí trên TVL cần cùng phạm vi thực thể. |

## Ba trường hợp có cùng ô trống trên dashboard

- **DOT** có thể có giá hợp lệ nhưng phản hồi danh sách chain đã rà soát thiếu dòng chính xác cho Polkadot relay chain. Không cộng các parachain thay cho relay chain.
- **METIS** xuất hiện ở nguồn phí nhưng thiếu ở nguồn revenue trong lần rà soát. Giữ phí nếu đạt điều kiện riêng. Đánh dấu từng cửa sổ revenue thiếu.
- **Một mã chưa cấu hình DefiLlama** vẫn có thể nằm trong báo cáo giá. Nếu người đọc yêu cầu báo cáo phí toàn danh mục, cần nêu cả số mã không được hỗ trợ.

Hai trường hợp đầu được ghi trong [chính sách nguồn](../../../config/source_quality.yaml). Khi nguồn có lại bản ghi đúng, cần xét phản hồi mới. Đừng biến ghi chú của một ngày thành quy tắc loại mã vĩnh viễn.

## Thống nhất phạm vi trước khi dựng bảng

Với một báo cáo ngày D, nhóm nghiên cứu chọn mốc chốt UTC, danh sách tài sản có hiệu lực, thị trường spot USDT và hai kỳ so sánh. Nhóm dữ liệu trả kèm số tài sản đủ điều kiện cho từng chỉ số, thời điểm nhận và nguồn gốc. Khi đổi mapping từ chain sang protocol, đánh dấu điểm gãy trong chuỗi rồi so lại trên một phạm vi ổn định. Có thể tra cách chọn nguồn trong [provider](../../../src/providers/market.py).

[Toàn bộ case study](../README.md) · [Tiếp theo → Câu hỏi và insight](../02_Business_Questions_And_Insights/README.md)
