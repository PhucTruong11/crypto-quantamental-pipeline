# QuantVision · Crypto & DeFi

**[QuantVision v0.0.1](https://quantvision.duckdns.org/)** chạy trên [AWS Lightsail](../docs/deployment.md#aws-live). HTTPS đi qua Caddy tới FastAPI và React. Web đọc PostgreSQL Serving. Đối chiếu `cutoffs` của từng scope tại `/api/dashboard`. `/api/health` chỉ cho biết dịch vụ phản hồi. Các cổng và chế độ preview bên dưới dành cho local.

QuantVision là giao diện React dùng FastAPI, đọc dữ liệu qua [hợp đồng đọc](../dashboard/data.py). Chọn nguồn trước khi kiểm số liệu.

## Đọc bản đã công bố

P8.9 giữ `/api/dashboard` đầy đủ cho client cũ, CSV, lịch sử dài và trang cần nhiều nguồn. Thêm `?view=overview` cho tổng quan và biểu đồ ngắn, `options` cho quyền chọn, `orderflow` cho Radar và dòng tiền, `history` cho DeFi. Mỗi view nhận một JSON tự đủ, có ETag riêng và cùng cơ chế xác nhận revision. Không ghép dữ liệu giữa hai response. Overview giữ 120 ngày gần nhất cho 90 phiên và SMA30, mốc giá đầu tiên và giờ thị trường. Chọn kỳ dài sẽ tải bản đầy đủ. [Benchmark](../docs/reports/p87-p810.md).

**Serving** dùng dữ liệu PostgreSQL mà pipeline đã kiểm và công bố. Cần Docker, mạng `laplaptech-lab`, warehouse đang hoạt động, file reader riêng đã cấu hình và các view có dữ liệu. Khi có đủ tài nguyên theo [runbook](../docs/docker-local.md), chạy từ gốc repo để mở riêng dịch vụ web.

```powershell
docker compose -f web/compose.yaml --profile serving up -d --build --no-deps --wait web-serving
docker compose -f web/compose.yaml --profile serving port web-serving 8000
```

Cổng mặc định là [3001](http://127.0.0.1:3001), có thể đổi bằng `CRYPTO_WEB_SERVING_PORT`. Các ví dụ cổng 3000 bên dưới dành cho preview. Khi cần dừng riêng dịch vụ, dùng `docker compose -f web/compose.yaml --profile serving stop web-serving`.

| Cần kiểm | Mở trên Serving | Dữ liệu thực sự đọc |
|---|---|---|
| Ngày mới nhất và thiếu dữ liệu | [Chất lượng dữ liệu](http://127.0.0.1:3001/#health) | Ngày tiêu đề là ngày giá cuối. Số nến và số chênh lệch tính trên bảng giá. Đồ thị giá lấy tối đa 730 ngày |
| DeFi | [Chỉ số DeFi](http://127.0.0.1:3001/#defi) | **Bản chụp** lấy tối đa 31 ngày quan sát gần nhất. **Lịch sử DeFi** lấy 90 ngày đến ngày giá cuối. Đổi nguồn rồi chọn ngày UTC |
| Dòng tiền | [Nhịp dòng tiền](http://127.0.0.1:3001/#sessions) | `flow` lấy 168 giờ gần nhất. `hourly_days` dùng hồ sơ 24 ô mỗi ngày từ bản Daily |
| Phiên bản dữ liệu | [API dashboard](http://127.0.0.1:3001/api/dashboard) | `preview=false` xác nhận Serving. `release` là ngày giá cuối. Để phân biệt hai bản cùng ngày, [đọc release_id](../docs/docker-local.md#kiểm-tra-bản-đã-công-bố) |

Ví dụ, sau khi bổ sung ngày cuối của lịch sử DeFi, ngày giá trên tiêu đề có thể vẫn giữ nguyên. Kiểm tra ngày trong bộ chọn **Lịch sử DeFi** và số mã có dữ liệu trên từng thẻ. Nếu vẫn thấy bản cũ, kiểm tra nguồn và cache trước khi yêu cầu chạy lại pipeline.

## Chạy bản xem thử trên Windows

Chạy từ gốc repo với Node.js 24 và Python 3.13. Trước tiên cần có tệp `.local/dashboard-preview/current` và thư mục Parquet nó trỏ đến. Nếu máy chưa có dữ liệu, xuất bản sao từ DuckDB Gold bằng `python -m dashboard.preview --duckdb .local/duckdb/crypto_quant_gold.duckdb --out .local/dashboard-preview` ([preview.py](../dashboard/preview.py)). Web không tự chạy ingestion, dbt, API sàn hay Airflow.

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

Dùng khi cổng 3000 đang trống và Docker đã chạy. Từ gốc repo, chạy `docker compose -f web/compose.yaml up --build -d --wait web`. Dừng bằng `docker compose -f web/compose.yaml stop web`. Dịch vụ `web` này chỉ gắn thư mục preview dạng chỉ đọc, giới hạn 384 MiB và 0,5 CPU. Nó dùng project riêng `crypto-quant-web`, chưa đăng ký với platform dùng chung.

## Đọc dashboard

Dùng **Ctrl+K** hoặc **⌘+K** để tìm mã, tên tài sản hoặc trang. Gõ `du lieu`, dùng ↑ ↓ chọn trang rồi nhấn Enter. Bấm sao để theo dõi mã. Trên điện thoại, thanh dưới mở nhanh Tổng quan, Biểu đồ, Bộ lọc, Quant và Hệ thống.

Hàng tab dưới tiêu đề chuyển giữa các trang cùng nhóm. Trên màn hình hẹp, vuốt ngang hoặc dùng mũi tên. Trong **Quyền chọn**, đổi tab vẫn giữ mã và ngày đáo hạn. Chọn **Tất cả** để trở về bố cục đầy đủ của Quyền chọn.

- **Biểu đồ giá** ở Tổng quan và Biểu đồ có thêm **4H** và **1D** khi có dữ liệu giá giờ. Mỗi điểm là một nến Binance Spot 1H đã đóng. Hai cửa sổ lần lượt gồm 4 và 24 giờ gần nhất theo mốc UTC chung, có thể đi qua nửa đêm. Lợi suất tính từ giá mở đầu kỳ đến giá đóng cuối kỳ. Thiếu nến thì giữ khoảng trống và ẩn tổng kỳ. SMA 7 và 30 tính theo số nến giờ, dùng tối đa 29 giờ trước cửa sổ. Bản preview cũ chỉ có nến ngày vẫn dùng được các mốc ngày.
- **Tổng quan** dùng ngày chốt giá UTC. Nhấn một thẻ chỉ số để xem phân tích liên quan. Danh sách theo dõi có biểu đồ 14 ngày và cột thay đổi 1 ngày.
- **Bản đồ thị trường** tô màu theo lợi suất 1, 7 hoặc 30 ngày. Diện tích ô không biểu thị vốn hóa. Tỷ lệ cạnh tên ngành cho biết số mã có lợi suất trên tổng số mã. Chuyển sang **Xếp hạng** để so sánh trung bình không trọng số, số mã tăng trên số mã có dữ liệu và mã dẫn đầu. Nhấn mã để mở hồ sơ.
- **[Biểu đồ giá](http://127.0.0.1:3000/#terminal)** ghi thay đổi 1 ngày cạnh giá và lợi suất kỳ đã chọn ở bên phải hàng SMA. Ngoài 7, 30 và 90 ngày, có thêm 180, 365 ngày và MAX khi dữ liệu đủ dài. Lợi suất kỳ dùng giá đóng cửa đầu và cuối kỳ. SMA 7 và SMA 30 cần đủ 7 hoặc 30 giá đóng cửa liên tiếp, kể cả trước đoạn đang xem. Thiếu nến thì đường SMA ngắt. Dùng ← → để xem từng nến.
- **[Bộ lọc](http://127.0.0.1:3000/#screener)** lưu theo tên trên trình duyệt, gồm từ khóa, ngành, trạng thái xếp hạng, tùy chọn chỉ xem mã theo dõi và thứ tự sắp xếp. Danh sách theo dõi luôn lấy theo lựa chọn hiện tại. **[Hồ sơ tài sản](http://127.0.0.1:3000/#asset)** hiển thị điểm theo thang 100 và thứ hạng trong ngành. `PARTIAL` nghĩa là mới có một phần yếu tố.
- **Phân tích** có ma trận tương quan giữa ngành, DeFi, so sánh tối đa 5 mã và dòng tiền theo giờ. Lợi suất tích lũy dùng giá đóng cửa đầu kỳ của từng mã. Kỳ 30 ngày cần 31 giá. Ngày thiếu giá chung sẽ ngắt đường. Chỉ số DeFi có ngày quan sát riêng và có thể khác ngày dùng chấm điểm. Dấu — biểu thị thiếu dữ liệu, số 0 là giá trị thật.
- **Quyền chọn** dùng ảnh chụp Deribit theo BTC hoặc ETH và ngày đáo hạn. [Task Deribit](../docs/ingestion_design.md#quyền-chọn-deribit-theo-giờ) chụp mỗi giờ. Web cảnh báo khi bản Serving cũ hơn 2 giờ. Tách độ trễ bản chụp với độ trễ OI 8 giờ do nguồn. IV tính theo phần trăm. Put/Call dùng OI cùng kỳ hạn. Max Pain là strike làm tổng giá trị nội tại theo OI nhỏ nhất quy đổi USD, chọn strike thấp hơn nếu hòa. Thiếu cặp Call/Put, thiếu OI hoặc tổng OI bằng 0 thì hiển thị dấu gạch. Nếu bản sao thiếu quyền chọn, web hiện trạng thái thiếu nguồn.
- **Radar theo giờ** đọc `asset_baseline_7d` từ Serving hoặc preview. READY cần 120/168 giờ có nến. Liên kết cũ `#pulse` mở trang Radar. Radar và Dòng tiền cho chọn 4 giờ, 1 ngày, 72 giờ hoặc 7 ngày. Số giờ kỳ vọng của mỗi phiên UTC chỉ tính phần nằm trong cửa sổ. Tỷ trọng mua so với trung bình 7 ngày và dòng tiền ròng USDT lấy từ `feature_orderflow_1h`. Sáu mã lệch nhiều nhất được xếp theo trị tuyệt đối của chênh lệch điểm phần trăm. Chỉ so các mã READY cùng giờ cuối, có nến và khối lượng dương. Chọn một mã để đổi biểu đồ.

## Hệ thống

Trên máy tính, rê chuột lên **Hệ thống** ở thanh điều hướng hoặc dùng phím mũi tên xuống khi tab được chọn. Trên điện thoại, chạm menu góc trái. Cả ba trang dùng chung thanh chuyển mục ngay dưới tiêu đề.

- [Chất lượng dữ liệu](http://127.0.0.1:3000/#health) so sánh độ mới theo UTC, độ phủ từng mã và chênh lệch giá theo ngày. Tổng số nến đối soát dùng toàn lịch sử, có thể lớn hơn số dòng trên sơ đồ.
- [Hệ thống vận hành](http://127.0.0.1:3000/#operations) cho chọn từng nguồn để xem tệp hoặc bảng, khoảng UTC, cách đếm và trang sử dụng dữ liệu. **Kiểm tra API** đo thời gian phản hồi của `/api/health` từ trình duyệt. Nút này không truy vấn Airflow hay Docker. Nếu Serving cung cấp `pipeline_health`, bộ lọc dataset cập nhật số dòng có watermark và số dòng có thời điểm công bố. Gold preview không có bảng này.
- [Luồng dữ liệu](http://127.0.0.1:3000/#pipeline) mở bằng **Bản đồ hệ thống**. Chọn từng nút để xem phản hồi gốc ở Raw, tệp Parquet và view ở Bronze, bảng chuẩn hóa ở Silver. Danh mục CSV đi qua `snap_dim_asset` đến `dim_asset` ở Silver.
- Rê chuột hoặc dùng Tab để tô sáng một tuyến. Lăn chuột tại điểm cần xem hoặc dùng **− / +** để thu phóng. Kéo, vuốt hoặc dùng mũi tên trên màn hình nhỏ để di chuyển. **Vừa khung** hiện đủ bảy cột. Nhấn **↑ Bản đồ hệ thống** để quay lại nút vừa chọn.
- Chọn **Xếp hạng & ngành** để xem các đầu vào của `screener_score`. Từ thẻ bên trái, chọn `feature_orderflow_1h` rồi lần về `stg_ohlcv_1h`. Thẻ giữa giải thích bước đang xem, hai bên là các phụ thuộc trực tiếp. Với luồng nạp, thanh tám bước cho phép chuyển tầng.
- Các nhánh phụ tách riêng đối soát sau ghi, dữ liệu lỗi, dbt Ops và nguồn tùy chọn. `ops_quality_summary` là tổng hợp nội bộ của dbt. Trang Chất lượng đọc số liệu đối soát từ `fact_price_daily`. Quyền chọn trong preview có đường xuất riêng từ Deribit. Trạng thái nạp chỉ đọc từ Serving.

Trong **Từ Raw đến Bronze**, chuyển Batch ↔ P5 để xem outbox, topic, kiểm tra checksum và khi nào consumer xác nhận offset. **Xem số đo P5** dẫn tới biểu đồ Hourly/Daily. Đây là [trung vị replay ngày 28/12](../docs/batch-runtime-20261228.md), chỉ đo Raw đến Bronze. CPU cộng worker và broker theo từng lượt trước khi lấy trung vị. RAM broker hiển thị riêng.

Hai chế độ **Nạp từ API** và **Phát lại Raw** chỉ minh họa đường đi, không gửi lệnh chạy. Số dòng và mốc UTC thuộc cửa sổ dashboard. Sơ đồ mô tả quan hệ giữa các bước, không báo tiến độ chạy. Nút tạm dừng áp dụng cho cả bản đồ và nhánh chi tiết. Khi thiết bị yêu cầu giảm chuyển động, hiệu ứng tự tắt.

## Giao diện và Quant

- **Riêng từng tab** — Tab mới bắt đầu với **Noir**, tiếng Việt và cài đặt mặc định. Khi tải lại hoặc chuyển trang trong tab, web giữ giao diện, ngôn ngữ, vị trí thanh công cụ, bố cục, mã đang xem, kỳ giá, SMA, kiểu nến hoặc đường và màu biểu đồ. Đóng tab kết thúc phiên.
- **Lưu lâu dài** — Danh sách theo dõi, ghi chú và bộ lọc đã đặt tên được giữ trên cùng trình duyệt và địa chỉ web. Đổi hoặc đặt lại giao diện không sửa các dữ liệu này. Khi bạn chỉnh danh sách theo dõi, các tab đang mở cũng nhận thay đổi.
- **Màu biểu đồ** mở từ biểu tượng bảng màu cạnh nút nến hoặc từ Cài đặt. Chọn Classic, Arctic, Neon hoặc chỉnh riêng thân nến tăng và giảm, viền và râu, đường giá, SMA 7 và SMA 30. Viền và râu dùng chung màu cho mỗi chiều. Cột khối lượng theo màu thân nến. **Dùng màu giao diện** xóa tùy chỉnh màu trên cả Tổng quan và Biểu đồ giá.
- **Thanh công cụ** nằm bên phải. Chọn **Xếp ngang** để chuyển xuống dưới. Trên điện thoại, nhấn **+** để mở. **Quy đổi nhanh** dùng giá đóng cửa Binance của ngày UTC hiển thị. Nhập số coin hoặc USDT để tính chiều còn lại. **Chế độ tập trung** thu gọn tiêu đề và ẩn nền động trong tab hiện tại. Quản lý danh sách theo dõi và giao diện ở thanh điều hướng trên cùng.
- **Xuất CSV** chọn sẵn các mã đang theo dõi có trong danh mục và sáu cột của ngày chốt. Có thể tìm mã, chọn lại cột và lấy 1, 7, 30, 90, 180, 365 ngày hoặc MAX trước khi bấm **Tải CSV**. Mỗi cặp mã và ngày UTC có một dòng. Ô thiếu để trống, giá và giá trị giao dịch tính bằng USDT. Lợi suất và tỷ lệ mua chủ động ở dạng thập phân, ví dụ `0.01` tương ứng 1%. Thay đổi trong hộp xuất không sửa danh sách theo dõi.

Mở **Cài đặt** ở góc phải để chuyển giữa **Tiếng Việt** và **English**, đổi sang **Glass**, **Obsidian Gold**, **Eclipse** (nhật thực và sao trên nền đen) hoặc **Seafoam** (sóng biển và bọt trắng), rồi chọn màu nhấn, mật độ bảng và nền tiêu đề. **Noir** dùng nền gần đen, nến xanh nhạt và xám. **Đặt lại giao diện** đưa giao diện về **Noir**, shader **Mesh Drift** và chất liệu **Kính** như khi mở tab mới. Ngôn ngữ được giữ nguyên. Mã tài sản, đơn vị, mốc UTC và mã trạng thái nguồn được giữ nguyên khi đổi ngôn ngữ.

- **Chất liệu** thay đổi độ trong và mờ của thẻ. **Phản chiếu** tạo viền sáng và ánh sáng theo con trỏ. **Shader** có Mesh Drift và Kính sọc. Trình duyệt thiếu WebGL dùng nền CSS. Chế độ giảm chuyển động giữ nền tĩnh. Chọn **Tắt** trong Shader để bỏ hiệu ứng toàn màn hình. CI chạy `npm run e2e:ci` trên desktop và mobile với Parquet do `python -m web.backend.tests.preview <thư-mục-tạm>` tạo. Đặt `DASHBOARD_PREVIEW_DIR` trỏ tới thư mục đó khi chạy lại. Bộ E2E đầy đủ dùng riêng preview có lịch sử thị trường.
- **Chuyển động** mặc định theo hệ thống. Nền sóng động phản ứng nhẹ theo chuột. Khi đổi mã, kỳ hoặc kiểu biểu đồ, một vệt sáng lướt qua vùng giá. Hiệu ứng vẽ dữ liệu chỉ chạy lúc mở biểu đồ. Chọn **Tắt** để giữ nền và sơ đồ luồng dữ liệu tĩnh, tắt hiệu ứng trên biểu đồ, thẻ và thanh công cụ. Kéo thả và phím tắt vẫn hoạt động.
- **Bố cục** được lưu theo từng trang. Kéo tay nắm sáu chấm ở mép trên của thẻ tới thẻ khác trong cùng nhóm. Có thể chạm tay nắm để đổi thứ tự hoặc đặt lại bố cục. Khi tay nắm đang được chọn, dùng các phím mũi tên để di chuyển. Để kéo ngang bảng rộng, giữ chuột trên ô dữ liệu hoặc vuốt ngang. Thanh cuộn mặc định ẩn, có thể bật lại trong Cài đặt.

### Phân tích Quant

Web đọc tối đa 730 ngày giá gần nhất, giới hạn 100 mã. Các tab dùng giá ngày có thêm 180 và 365 ngày nếu bản dữ liệu đủ dài. MAX lấy từ nến đầu tiên đến nến cuối trong bản đang xem khi vượt 365 ngày. CSV và độ phủ đếm số nến, còn các kỳ phân tích đếm khoảng giữa hai giá đóng cửa. Ví dụ 386 nến liên tục cho 385 lợi suất.

Kỳ 30 ngày cần 31 giá đóng cửa ngày UTC. Nếu thiếu giá, web bỏ các lợi suất ngày bị ảnh hưởng và ẩn mức sụt giảm tối đa của chuỗi đó.

- [Độ rộng và sức mạnh ngành](http://127.0.0.1:3000/#breadth) đo số mã tăng, trung bình, trung vị và hiệu suất sau khi loại mã dẫn đầu trong kỳ đã chọn. Chỉ dùng mã hiện tại đủ giá cả kỳ. Chỉ số vượt mốc loại mã tham chiếu khỏi mẫu. Biểu đồ loại mã dẫn đầu là phân tích hồi cứu.
- [Nhịp dòng tiền](http://127.0.0.1:3000/#sessions) mặc định dùng 168 giờ mới nhất. Cả Gold preview và PostgreSQL Serving (`serving.feature_orderflow_daily`) đều hỗ trợ 30 hoặc 90 ngày UTC đã chốt đến ngày giá cuối. Mỗi hàng `hourly_days` chứa 24 ô `net_by_hour` theo giờ mở UTC. Giờ thiếu giữ trống, giá trị 0 vẫn được tính. Đổi sang UTC+7 sẽ nhóm lại cùng tập nến theo thứ và giờ địa phương. Chọn một giờ trên bảng để xem dòng tiền ròng từng ngày bằng USDT. Bản preview cũ chưa có bảng này sẽ chỉ dùng cửa sổ 168 giờ.
- [DeFi](http://127.0.0.1:3000/#defi) mặc định hiển thị bản chụp thực tế với TVL, phí và doanh thu 30 ngày. Chọn **Lịch sử DeFi** để xem TVL, phí và doanh thu từng ngày trong tối đa 90 ngày UTC theo ngành hiện tại. Mã thiếu ánh xạ có trạng thái riêng. Hai nguồn có bộ ngày độc lập.
- [Dòng tiền & DeFi](http://127.0.0.1:3000/#drivers) so sánh giá với dòng tiền ròng, TVL, phí hoặc doanh thu trong 7, 30 hoặc 90 ngày UTC đã đóng. Chọn một dòng tương quan để đổi biểu đồ. Hệ số Pearson ghép tỷ lệ dòng tiền ròng trên giá trị giao dịch hoặc chênh lệch USD của hai ngày liên tiếp với lợi suất cùng ngày và ngày kế tiếp. Cột `n` đếm cặp hợp lệ. Hệ số chỉ hiện khi đủ 80% số cặp và cả hai chuỗi đều biến động.

  Bản Gold preview và Serving (`serving.feature_orderflow_daily`) lấy `hourly_days` từ `feature_orderflow_1h`, chỉ cộng khi đủ 24 giờ trong ngày. Nếu có `fact_defillama_history`, cả preview và Serving (`serving.fact_defillama_history`) đều xuất `defi_history` tách biệt với snapshot dùng cho screener. Đây là dữ liệu hồi cứu và có thể đã được điều chỉnh. Không dùng tương quan này làm kết quả dự báo. [Chất lượng dữ liệu](http://127.0.0.1:3000/#health) hiển thị độ phủ 90 ngày. Với bản cũ chưa có hai tập này, trang thông báo thiếu nguồn.
- [Độ nhạy thị trường](http://127.0.0.1:3000/#exposure) hồi quy lợi suất ngày của mã đang xem theo mã tham chiếu. Beta là hệ số góc, R² là tỷ lệ phương sai được giải thích. Cần ít nhất 80% cặp ngày hợp lệ. Không tính beta nếu mã tham chiếu không biến động. Hệ số chặn là ước lượng trong mẫu, chưa điều chỉnh lãi suất phi rủi ro.
- [Động lượng](http://127.0.0.1:3000/#momentum) xếp hạng các mã đủ dữ liệu theo lợi suất. Lọc theo ngành rồi chọn một điểm trên biểu đồ để xem mã tương ứng.
- [Rủi ro](http://127.0.0.1:3000/#risk) đo mức giảm từ đỉnh trước đó và độ lệch chuẩn mẫu của lợi suất ngày. Biến động năm hóa bằng biến động ngày nhân √365. Chọn tháng để xem lợi suất từng ngày. Lợi suất tháng ghép lãi theo ngày kết thúc từng khoảng, ẩn nếu thiếu một khoảng và đánh dấu * nếu tháng nằm một phần trong kỳ.
  - Sharpe và Sortino dùng lợi suất trung bình ngày nhân √365, lần lượt chia cho độ lệch chuẩn mẫu và căn trung bình bình phương phần âm của tất cả lợi suất. Lãi suất và mục tiêu đều bằng 0. Ẩn tỷ số nếu mẫu số gần 0 hoặc ít hơn 80% khoảng hợp lệ.
  - VaR và Expected Shortfall (ES) đo mức lỗ một ngày từ mẫu lịch sử. Với 95% hoặc 99%, lấy lần lượt 5% hoặc 1% quan sát xấu nhất. VaR là mức lỗ ở ngày biên, ES lấy trung bình có trọng số theo phần quan sát lọt vào đuôi. Cần độ phủ 80% và tối thiểu 20 hoặc 100 lợi suất tương ứng. Ví dụ 385 lợi suất ở mức 95% cho 19 ngày trọn và 25% trọng số của ngày thứ 20. Đây là thống kê hồi cứu.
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
- `DASHBOARD_SOURCE=serving` là mặc định. Chỉ dùng khi đã có bảng Serving và cấu hình kết nối reader do dự án cấp. Cung cấp `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`, `PGPASSWORD` cho tiến trình FastAPI theo [runbook](../docs/docker-local.md). Không chuyển qua owner hoặc tự hạ về preview. Trình duyệt truy vấn lại mỗi phút khi tab hoạt động. API kiểm lại phiên bản Serving khi có truy vấn sau 60 giây. Nếu các release hiện hành và danh sách bảng vẫn như cũ, API dùng lại JSON và gzip. Slot Deribit cũng tham gia khóa cache. Khi có option_chain không kèm view phiên bản hoặc thiếu thông tin release, API đọc lại đầy đủ. Trình duyệt gửi If-None-Match và dùng lại dữ liệu trong bộ nhớ khi nhận 304. Xem [kiểm thử P6](../docs/p6-local.md).
- Trình duyệt kiểm tuổi `cutoffs` mỗi 30 giây kể cả khi nhận 304. Giữ `/metrics` nội bộ khi đặt reverse proxy. Xem [cách bật và dừng giám sát local](../docs/p6-local.md).
- Chỉ chạy nội bộ trên loopback. Web chưa có đăng nhập. Không đưa biến kết nối vào Vite, Git hoặc thư mục tĩnh. Khi triển khai, cần kèm `dashboard/data.py` và `infra/runtime/db.py`.

## Kiểm tra

```powershell
.\.local\quantvision\Scripts\python.exe -m pip install pytest==8.4.2 httpx==0.28.1
.\.local\quantvision\Scripts\python.exe -m pytest -q web/backend/tests
npm --prefix web/frontend test
npm --prefix web/frontend run build
```

[CI](../.github/workflows/web.yml) kiểm tra API bằng dữ liệu giả lập, kiểm tra giao diện bằng Vitest, build TypeScript và kiểm cấu hình Compose. Chạy riêng `npm --prefix web/frontend run e2e` khi đã bật web ở cổng 3000 với bản xem thử đủ BTC, ETH, SOL, dòng tiền, nhiều ngày DeFi và quyền chọn BTC/ETH. Playwright dùng Chrome trên Windows và Chromium trên Linux. Đặt `WEB_SHOTS=1` nếu cần ảnh kiểm tra trong `web/frontend/test-results/`.
