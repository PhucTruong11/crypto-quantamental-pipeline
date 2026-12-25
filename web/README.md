# QuantVision · Crypto & DeFi

Dashboard thứ hai của dự án, chạy độc lập với [Streamlit](../dashboard/README.md). Web chỉ đọc dữ liệu. Mở [Tổng quan](http://127.0.0.1:3000) sau khi khởi động.

## Chạy bản xem thử trên Windows

Chạy từ gốc repo với Node.js 24 và Python 3.13. Trước tiên cần có tệp `.local/dashboard-preview/current` và thư mục Parquet nó trỏ đến. Nếu máy chưa có dữ liệu, xem [cách tạo bản sao từ Gold](../dashboard/README.md). Web không tự chạy ingestion, dbt, API sàn hay Airflow.

Cài đặt lần đầu trong môi trường riêng và build lại khi đổi giao diện.

```powershell
python -m venv .local/quantvision
.\.local\quantvision\Scripts\python.exe -m pip install -r web/backend/requirements.txt
npm --prefix web/frontend ci
npm --prefix web/frontend run build
```

Mỗi lần mở lại chỉ cần chạy hai dòng sau. Dùng Ctrl+C tại cửa sổ đó để dừng.

```powershell
$env:DASHBOARD_SOURCE = "preview"
.\.local\quantvision\Scripts\python.exe -m uvicorn web.backend.main:app --host 127.0.0.1 --port 3000
```

Khi phát triển, chạy Uvicorn ở cổng 8000 thay cho 3000. Từ terminal khác dùng `npm --prefix web/frontend run dev` và mở [Vite](http://127.0.0.1:5173). Vite chuyển tiếp đường dẫn `/api` tới cổng 8000.

### Docker độc lập

Dùng khi cổng 3000 đang trống và Docker đã chạy. Từ gốc repo, chạy `docker compose -f web/compose.yaml up --build -d --wait web`. Dừng bằng `docker compose -f web/compose.yaml stop web`. Compose này chỉ gắn thư mục preview dạng chỉ đọc, giới hạn 384 MiB và 0,5 CPU. Nó dùng project riêng `crypto-quant-web`, chưa đăng ký với platform dùng chung.

## Đọc dashboard

- **Tổng quan** dùng ngày chốt giá UTC, trung bình không trọng số trên các mã có dữ liệu. Biểu đồ nhỏ của danh sách theo dõi tính theo 14 ngày, cột cuối là thay đổi 1 ngày. Màu bản đồ theo lợi suất, diện tích ô không biểu thị vốn hóa.
- **Thị trường** có [biểu đồ giá](http://127.0.0.1:3000/#terminal), [hồ sơ tài sản](http://127.0.0.1:3000/#asset) và [bộ lọc](http://127.0.0.1:3000/#screener). Đặt tiêu điểm vào biểu đồ rồi dùng ← và → xem từng nến. Ctrl+K tìm mã. Bấm sao để lưu danh sách theo dõi trên trình duyệt. Điểm hiển thị theo thang 100, xếp hạng trong ngành. `PARTIAL` nghĩa là mới có một phần yếu tố.
- **Phân tích** có ma trận tương quan giữa ngành, DeFi, so sánh tối đa 5 mã và dòng tiền theo giờ. Lợi suất tích lũy dùng giá đóng cửa đầu kỳ của từng mã. Kỳ 30 ngày cần 31 giá. Ngày thiếu giá chung sẽ ngắt đường. Chỉ số DeFi có ngày quan sát riêng và có thể khác ngày dùng chấm điểm. Dấu — biểu thị thiếu dữ liệu, số 0 là giá trị thật.
- **Quyền chọn** dùng ảnh chụp Deribit theo BTC hoặc ETH và ngày đáo hạn. OI trễ 8 giờ theo hợp đồng dữ liệu hiện tại. IV là phần trăm. Nếu bản sao thiếu quyền chọn, web hiện trạng thái thiếu nguồn.
- **Radar** chỉ hiển thị tín hiệu 5 phút từ bảng cảnh báo của Serving. Đủ 168 giờ cho đường cơ sở chưa chứng minh có nguồn cảnh báo.

## Hệ thống

Trên máy tính, rê chuột lên **Hệ thống** ở thanh điều hướng hoặc dùng phím mũi tên xuống khi tab được chọn. Trên điện thoại, chạm menu góc trái. Cả ba trang dùng chung thanh chuyển mục ngay dưới tiêu đề.

- [Chất lượng dữ liệu](http://127.0.0.1:3000/#health) so sánh độ mới theo UTC, độ phủ từng mã và chênh lệch giá theo ngày. Tổng số nến đối soát dùng toàn lịch sử, có thể lớn hơn số dòng trên sơ đồ.
- [Hệ thống vận hành](http://127.0.0.1:3000/#operations) hiển thị thời điểm web đọc dữ liệu thành công, số dòng từng đầu ra và mức sẵn sàng của baseline. **Kiểm tra API** đo thời gian phản hồi của `/api/health` từ trình duyệt. Nút này không truy vấn Airflow hay Docker. Nếu Serving cung cấp `pipeline_health`, có thể lọc trạng thái, watermark và thời điểm công bố theo dataset. Gold preview không có bảng này.
- [Luồng dữ liệu](http://127.0.0.1:3000/#pipeline) cho chọn Binance ngày hoặc giờ, OKX ngày và DefiLlama. Dùng thanh tám bước để đi đến một tầng. Thẻ giữa hiển thị bảng đang xem, các thẻ hai bên là đầu vào và đầu ra trực tiếp. Thử đi từ `fact_price_daily` qua `feature_technical_daily` đến `screener_score` để xem giá, dòng tiền và DeFi hội tụ ở đâu.

Hai chế độ **Nạp từ API** và **Phát lại Raw** chỉ minh họa đường đi, không gửi lệnh chạy. Số dòng và mốc UTC phía dưới thuộc nguồn được chọn trong cửa sổ dashboard. Nhấn tạm dừng để giữ sơ đồ đứng yên. Khi thiết bị yêu cầu giảm chuyển động, hiệu ứng tự tắt.

## Giao diện và Quant

Mở **Cài đặt** ở góc phải để chuyển giữa **Tiếng Việt** và **English**. Giao diện mặc định là **Glass**. Có thể đổi sang **Obsidian Gold**, **Amethyst** hoặc **Jade**, rồi chọn màu nhấn, mật độ bảng và nền tiêu đề. **Đặt lại giao diện** giữ nguyên ngôn ngữ và danh sách theo dõi. Trình duyệt lưu tùy chọn riêng cho từng địa chỉ web. Mã tài sản, đơn vị, mốc UTC và mã trạng thái nguồn được giữ nguyên khi đổi ngôn ngữ.

- **Chất liệu** thay đổi độ trong và mờ của thẻ. **Phản chiếu** tạo viền sáng và ánh sáng theo con trỏ. **Shader** có Mesh Drift và Kính sọc. Trình duyệt thiếu WebGL dùng nền CSS. Chế độ giảm chuyển động giữ nền tĩnh.
- **Bố cục** được lưu theo từng trang. Kéo tay nắm sáu chấm ở mép trên của thẻ tới thẻ khác trong cùng nhóm. Có thể chạm tay nắm để đổi thứ tự hoặc đặt lại bố cục. Khi tay nắm đang được chọn, dùng các phím mũi tên để di chuyển. Để kéo ngang bảng rộng, giữ chuột trên ô dữ liệu hoặc vuốt ngang. Thanh cuộn mặc định ẩn, có thể bật lại trong Cài đặt.

### Phân tích Quant

Kỳ 30 ngày cần 31 giá đóng cửa ngày UTC. Nếu thiếu giá, web bỏ các lợi suất ngày bị ảnh hưởng và ẩn mức sụt giảm tối đa của chuỗi đó.

- [Độ rộng và sức mạnh ngành](http://127.0.0.1:3000/#breadth) đo số mã tăng, trung bình, trung vị và hiệu suất sau khi loại mã dẫn đầu trong 7, 30, 60 hoặc 90 ngày. Chỉ dùng mã hiện tại đủ giá cả kỳ. Chỉ số vượt mốc loại mã tham chiếu khỏi mẫu. Biểu đồ loại mã dẫn đầu là phân tích hồi cứu.
- [Nhịp dòng tiền](http://127.0.0.1:3000/#sessions) nhóm tối đa 168 nến giờ Binance Spot theo giờ mở UTC hoặc UTC+7. Mỗi thanh là trung bình mua trừ bán chủ động theo USDT, tối đa 7 lần quan sát. Ô thiếu không được thay bằng 0. Bảng xếp theo độ lớn tuyệt đối.
- [Độ nhạy thị trường](http://127.0.0.1:3000/#exposure) hồi quy lợi suất ngày của mã đang xem theo mã tham chiếu. Beta là hệ số góc, R² là tỷ lệ phương sai được giải thích. Cần ít nhất 80% cặp ngày hợp lệ. Không tính beta nếu mã tham chiếu không biến động. Hệ số chặn là ước lượng trong mẫu, chưa điều chỉnh lãi suất phi rủi ro.
- [Động lượng](http://127.0.0.1:3000/#momentum) xếp hạng các mã đủ dữ liệu theo lợi suất. Lọc theo ngành rồi chọn một điểm trên biểu đồ để xem mã tương ứng.
- [Rủi ro](http://127.0.0.1:3000/#risk) đo mức giảm từ đỉnh trước đó và độ lệch chuẩn mẫu của lợi suất ngày. Biến động năm hóa bằng biến động ngày nhân √365.
- [Tương quan](http://127.0.0.1:3000/#correlation) so sánh tối đa 8 mã. Chọn một ô để xem hệ số Pearson trượt 14 ngày. Mỗi cặp cần ít nhất 80% số ngày có lợi suất hợp lệ ở cả hai mã và mỗi chuỗi phải có biến thiên.
- [Mô phỏng danh mục](http://127.0.0.1:3000/#portfolio) mua và giữ tối đa 8 mã với tổng tỷ trọng ban đầu 100%. So sánh với mã tham chiếu trên cùng kỳ. Mô phỏng dùng danh sách mã hiện có, không tái cân bằng và chưa tính phí hay trượt giá.

### Câu hỏi nên kiểm chứng tiếp

Đây là đề xuất mở rộng [các câu hỏi nghiệp vụ](../docs/requirements.md), chưa phải chỉ số có sẵn trên web.

| Câu hỏi | Cách kiểm chứng |
| --- | --- |
| Điểm xếp hạng có đáng tin khi thiếu DeFi? | Hiện số yếu tố thực dùng, ngày quan sát và lý do thiếu cạnh điểm. Tách dữ liệu quá cũ khỏi chỉ số không áp dụng. |
| Nhóm đứng đầu ngành có còn dẫn đầu sau 7 và 30 ngày? | Lưu danh sách mã, điểm và dữ liệu đã biết tại từng lần công bố. So sánh lợi suất sau đó với nhóm cùng ngành và BTC, kể cả mã rời danh sách. Báo riêng các kỳ thiếu giá. |

## Nguồn và giới hạn

[FastAPI](backend/main.py) dùng [hợp đồng đọc có sẵn](../dashboard/data.py). `GET /api/health` kiểm tra tiến trình. `GET /api/dashboard` trả một bản dữ liệu đã kiểm khóa và ngày chốt, kèm `preview` và `release`. Lỗi nguồn trả 503. Nếu làm mới thất bại, trình duyệt giữ lần đọc thành công và hiện cảnh báo.

- `DASHBOARD_SOURCE=preview` đọc con trỏ `current` mỗi yêu cầu. Có thể chỉ định thư mục chứa con trỏ bằng `DASHBOARD_PREVIEW_DIR`. Sau khi tạo bản sao mới, bấm làm mới. Bản xem thử chưa qua bước công bố.
- `DASHBOARD_SOURCE=serving` là mặc định. Chỉ dùng khi đã có bảng Serving và cấu hình kết nối reader do dự án cấp. Cung cấp `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`, `PGPASSWORD` cho tiến trình FastAPI theo [runbook](../docs/docker-local.md). Không chuyển qua owner hoặc tự hạ về preview. Trình duyệt truy vấn lại mỗi phút khi tab hoạt động. API lưu bản đọc tối đa 60 giây.
- Chỉ chạy nội bộ trên loopback. Web chưa có đăng nhập. Không đưa biến kết nối vào Vite, Git hoặc thư mục tĩnh. Khi triển khai, cần kèm `dashboard/data.py` và `infra/runtime/db.py`.

## Kiểm tra

```powershell
.\.local\quantvision\Scripts\python.exe -m pip install pytest==8.4.2 httpx==0.28.1
.\.local\quantvision\Scripts\python.exe -m pytest -q web/backend/tests
npm --prefix web/frontend test
npm --prefix web/frontend run build
```

[CI](../.github/workflows/web.yml) kiểm tra API bằng dữ liệu giả lập, kiểm tra giao diện bằng Vitest, build TypeScript và kiểm cấu hình Compose. Chạy riêng `npm --prefix web/frontend run e2e` khi đã bật web ở cổng 3000 với bản xem thử đủ BTC, ETH, SOL, dòng tiền, nhiều ngày DeFi và quyền chọn BTC/ETH. Playwright dùng Chrome trên Windows và Chromium trên Linux. Đặt `WEB_SHOTS=1` nếu cần ảnh kiểm tra trong `web/frontend/test-results/`.
