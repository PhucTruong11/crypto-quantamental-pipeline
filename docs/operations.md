# QuantVision v0.0.2 · Kiểm chứng vận hành

**Trạng thái (`2027-01-01`)** · Đã triển khai và xác minh trên AWS Lightsail (`main @ 4652156`, PR #57: `10/10` container, `crypto-quant-collector.service`, `10/10` rule Prometheus `inactive`, Grafana `10/10` panel, HTTPS `warmup --require-fresh`). Theo dõi 72 giờ (`P8.1`) và diễn tập khôi phục từ S3 (`P8.4`) tiếp tục cập nhật trong [Roadmap](../tasks/roadmap.md) trước khi gắn tag `v0.0.2`.

## 1. Phát hành và khôi phục

- PR kiểm Python, dbt, PostgreSQL dùng một lần, secret, rule và mô phỏng deploy. PR đụng web có workflow riêng. Khi push, CI gọi cả frontend và API. Playwright dùng fixture độc lập cho 12 ca desktop/mobile về giao diện, sơ đồ và lịch sử DeFi. CD tự động chỉ nhận kết quả thành công của push vào main. Lượt thủ công kiểm CI push của chính SHA đó. Script từ SHA được kiểm phải còn trùng đầu main trên máy đích.
- Cấu hình GitHub Environment `production` và required reviewers trong Settings nếu cần duyệt thủ công. Tên environment trong YAML tự nó không tạo người duyệt. Thiếu cấu hình SSH khiến CD thất bại.
- Máy đích dùng tag mặc định `aws-v1`, có quyền ghi vào `AWS_STATE_ROOT`, tên miền HTTPS công khai cổng 443 và tài khoản đọc được cấu hình đúng. Không bật scheduler bằng deploy. Nếu scheduler đang chạy, Compose giữ profile đó. Mọi thay đổi schema cần migration tương thích ngược và kế hoạch phục hồi được kiểm riêng.
- Lần đầu hoặc khi có `last-successful-deploy.pending`, build cả ba image. Lần thường so với SHA đã xác nhận. Khóa độc quyền thư mục `infra/dags` và chờ container batch trước khi thay checkout. Trên AWS, operator giữ khóa chia sẻ cùng thư mục trong lúc thực thi. Lần nâng cấp từ phiên bản chưa có khóa phải chọn lúc không có task đang chạy hoặc sắp chạy. Kiểm tra tên unit collector và quyền restart trước khi đổi Git. CD build ứng viên, giữ cả ba tag `previous` trước khi đổi image, kiểm nhãn SHA và ID các container web / exporter / API Airflow / processor đã build. Không dọn image toàn host.
- Kiểm HTTP nội bộ, HTTPS và dashboard Serving có dữ liệu, gzip/ETag, release cùng thời điểm publish của bốn scope. Giới hạn tuổi cutoff Hourly và Ops là 3 giờ, Daily 30 giờ, History 54 giờ. Chặn mốc vượt tương lai hơn 15 phút. Sau khi đạt, đổi tên file pending thành `last-successful-deploy`. Thay đổi chỉ tài liệu có thể tiến mốc Git mà không thay image.
- Khi lỗi build, pending ở trạng thái `building`. Lần thử lại vẫn sao lưu bộ image cũ. Khi đã lưu cả bộ, pending đổi sang `promoting` để retry không ghi đè bộ đó. Nếu lỗi sau đổi image, kiểm container và dữ liệu thực tế, giữ pending, sửa lỗi và chạy lại cùng SHA nếu vẫn là đầu main. Có thể revert qua PR để khôi phục đồng bộ cả bind mount lẫn code. Trước khi dùng tag previous kiểm ID, schema và commit tương ứng. Không tự rollback schema, dữ liệu hay volume. Tag previous chỉ hỗ trợ khôi phục trên máy đó. Đây chưa phải luồng GHCR theo digest.
- Kiểm cô lập bằng `bash tests/ci/deploy_retry.sh` trên môi trường có Bash. Fixture giả lập lỗi build, lỗi warmup, thử lại cùng SHA và giữ scheduler tắt.

## 2. Giám sát

Prometheus thu thập metric từ exporter (gồm độ mới các scope Serving, số hợp đồng/slot quyền chọn BTC/ETH, dung lượng ổ cứng và tỷ lệ RAM máy chủ từ [collector.py](../infra/aws/collector.py)) cùng mười [rule](../infra/compact/alerts.yml) hiển thị trực tiếp trên Grafana nội bộ. Không chạy Alertmanager hoặc gửi cảnh báo ra ngoài để giữ hạ tầng gọn nhẹ trên VM 4 GiB.

- AWS gắn nhãn `environment=aws` cho target quant. Mất History 1 phút, mất slot BTC/ETH hay mất mẫu collector 2 phút sẽ báo khi exporter vẫn hoạt động. Mất kết nối exporter có rule riêng. Slot trễ hơn 3 giờ hoặc vượt tương lai 15 phút liên tục 2 phút và RAM máy chủ trên 85% liên tục 10 phút cũng báo. Hai panel mới theo dõi RAM máy chủ và số hợp đồng theo đồng.
- Trên VM, đặt `AWS_COLLECTOR_UNIT` trong `compose.env` nếu unit khác `crypto-quant-collector.service`. Kiểm tra unit đang chạy code từ checkout và tài khoản deploy có thể restart riêng unit bằng `sudo -n systemctl restart`. Khi thay collector hoặc rebuild toàn bộ, CD yêu cầu mẫu mới gồm tổng đĩa và tỷ lệ RAM máy chủ. Thiếu mẫu thì không ghi nhận SHA thành công.

## 3. Đối soát và truy vết

[Trang System](https://quantvision.duckdns.org/#pipeline) sau khi cập nhật sẽ hiển thị catalog tạo từ dbt manifest, hợp đồng Serving và truy vấn API. Dùng `python -m scripts.lineage` để tạo lại khi đổi model, chạy `python -m scripts.lineage --check` để phát hiện sai khác. Nguồn ngoài dbt và hai phép nối của publisher được khai báo trong script. Khi thêm nguồn phải cập nhật cả phần đó.

Chọn bảng để xem khóa, đầu vào, đầu ra API, số dòng đã publish, cutoff, release, SHA-256 và thời điểm publish. Đây là checksum toàn scope. Daily lưu tham chiếu Hourly tại lúc publish. Đây là ngữ cảnh phát hành, chưa chứng minh từng hàng Gold được tính từ chính release Hourly đó. Các bản Hourly còn được Daily tham chiếu có thể làm dung lượng vượt mức giữ 5 bản thông thường. Deribit dùng slot riêng. Preview chỉ hiển thị thiết kế.

Với bản sao lake và DuckDB đóng băng cùng phiên bản, kiểm một quan sát bằng lệnh dưới đây. Dùng checksum cùng scope từ System. Mặc định cửa sổ Hourly 14 ngày. Công cụ từ chối nếu không tái tạo đúng checksum.

```bash
python -m scripts.trace_source --lake /snapshot/lake --db /snapshot/crypto_quant_gold.duckdb \
  --dataset binance_ohlcv_1h --symbol BTC --at 2026-12-31T09:00:00Z --checksum "$SCOPE_SHA256"
```

Hỗ trợ giá đóng Binance 1H, 1D, OKX 1D và TVL snapshot DeFiLlama. Kiểm đúng khóa và giá trị trong payload Gold, đối chiếu Silver và Bronze, kiểm run ID và checksum nội dung Raw, khôi phục mapping từ `universe/versions` đúng phiên bản rồi giải mã lại nến hoặc tính lại TVL. Thiếu mapping, sai cặp, mốc UTC, thời điểm nhận hoặc giá trị đều làm kiểm tra thất bại. Không trả nội dung Raw lên web. Một lần kiểm không tái tính toàn bộ chỉ số rolling hay phục hồi phiên bản đã bị ghi đè. History hồi cứu và Deribit có tuyến dataset riêng.

Trước staging, từ chối OHLC không hợp lệ, volume hay số giao dịch âm, tỷ lệ mua ngoài miền, dòng tiền vượt volume và dòng đánh dấu thiếu vẫn có giá trị giao dịch. Các ca lỗi trước staging có thể chưa có hàng FAILED trong Serving, cần xem cảnh báo DAG.
