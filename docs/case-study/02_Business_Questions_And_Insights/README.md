# 02 · Từ một biến động trên biểu đồ đến quyết định điều tra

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

## Đặt câu hỏi theo người dùng

| Người sử dụng giả định | Câu hỏi có thể kiểm tra | Phản ứng khi có tín hiệu |
| --- | --- | --- |
| Phân tích ngành | Tăng trưởng phí của nhóm đến từ nhiều giao thức hay một giao thức lớn? | So tổng trên tập mã cố định với trung vị tăng trưởng từng mã. Báo cả số mã tham gia. |
| Người đọc báo cáo giá | Cú tăng có xuất hiện trên cả hai sàn ở cùng ngày UTC? | Xem chênh lệch đóng cửa, ngày listing và số cặp thiếu trước khi dẫn chứng. |
| Vận hành dữ liệu | Hôm nay tỷ lệ ô thiếu tăng vì đổi danh mục, nguồn thiếu thành phần hay lỗi parse? | So theo nguồn, trạng thái và phiên bản mapping. Chuyển cho đúng người phụ trách. |

## Ví dụ dựng riêng · cùng thay đổi giá, hai kết luận

Giả sử giá đóng tăng từ 100 lên 112 USDT. Cửa sổ phí 7 ngày trước là 1.000 USD. Cửa sổ mới trả về 600 USD.

1. Nếu cả hai kỳ đủ cùng thành phần, giá tăng 12% và phí giảm 40%. Đưa mã vào danh sách **cần giải thích**. Đối chiếu nhóm ngành, thay đổi biểu phí và sự kiện đặc biệt. Hai biến động trái chiều chưa chứng minh nguyên nhân.
2. Nếu 600 chỉ là `observed_partial_sum`, tổng kỳ mới là `NULL`. Một thành phần thiếu có thể đóng góp 500 USD và làm tổng thực tăng lên 1.100 USD. Tạm ẩn phần trăm thay đổi phí, giữ giá và chuyển sang kiểm tra nguồn.
3. Nếu kỳ trước có phí hợp lệ bằng 0, báo chênh lệch tuyệt đối và ghi tỷ lệ không xác định. Tránh chia cho một hằng số nhỏ tự đặt.

Chốt hai khoảng phí liền kề, không chồng lấn. Xác minh cách nguồn xác định cuối kỳ. Hai lần gọi cách nhau bảy ngày nhưng lệch giờ cập nhật có thể chưa tạo hai tuần khớp nhau.

## Insight có thể rút ra từ lần nghiệm thu 05/12/2026

Theo [báo cáo từng mã](../../reports/phase-1a-acceptance-2026-12-05.md), **243 + 25 + 4 + 1 + 77 = 350** ô, lần lượt là `ok`, `partial`, `source_unavailable`, `unavailable` và `not_configured`.

| Phép đo | Kết quả | Dùng để quyết định |
| --- | --- | --- |
| Độ phủ trên toàn bộ 50 × 7 ô | 243/350 = 69,43% | Công bố phạm vi thực tế cho người đọc |
| Độ phủ trên các ô có cấu hình | 243/(350 − 77) = 89,01% | Điều tra 30 ô đã cấu hình mà chưa hoàn chỉnh |
| Độ phủ của riêng phép so hai kỳ | Cần giao của các mã có đủ cả hai kỳ, giá và mapping | Chưa thể suy ra từ hai tỷ lệ trên |

Nếu ưu tiên mở rộng danh mục, kiểm tra khả năng hỗ trợ 11 mã chưa cấu hình. Nếu ưu tiên cải thiện báo cáo hiện hữu, xem 25 ô partial trước. Lọc **đúng metric và kỳ** — trong mẫu, AAVE có TVL nhưng phí thiếu thành phần. Không loại toàn bộ mã khỏi mọi báo cáo.

[Toàn bộ case study](../README.md) · [Tiếp theo → Grain và metric](../03_Grain_And_Metrics/README.md)
