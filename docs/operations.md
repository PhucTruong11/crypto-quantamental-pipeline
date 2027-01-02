# QuantVision v0.0.2 · Kiểm chứng vận hành

[Cập nhật v0.0.4 local](reports/v004-btc-readiness.md) · Quy trình chạy lại, quyền đọc lịch sử BTC và đối soát dữ liệu nghiên cứu. Các bằng chứng AWS bên dưới thuộc các lần nghiệm thu trước.

**Trạng thái (`2027-01-01`)** · Đã triển khai và xác minh trên AWS Lightsail (`main @ 4652156`, PR #57: `10/10` container, `crypto-quant-collector.service`, `10/10` rule Prometheus `inactive`, Grafana `10/10` panel, HTTPS `warmup --require-fresh`). Theo dõi 72 giờ (`P8.1`) và diễn tập khôi phục từ S3 (`P8.4`) tiếp tục cập nhật trong [Roadmap](../tasks/roadmap.md) trước khi gắn tag `v0.0.2`.

<a id="hourly-publish"></a>
## Nghiệm thu publish_hourly sau khi triển khai

[Đối chứng PostgreSQL cô lập](reports/hourly-publish.md) giải thích chi phí kiểm giá và dòng tiền. Bản tối ưu v0.0.6 chưa triển khai. Không cần migration, đổi chỉ mục hay thay cấu hình scheduler cho thay đổi này.

1. Chọn 72 giờ theo lịch sau khi xác nhận image mới. Ghi SHA, digest và các kỳ dự kiến. Tách kỳ chạy thủ công, thiếu kỳ, lỗi và retry. Không trộn mẫu trước và sau deploy.
2. Dùng thời gian bắt đầu và kết thúc thực của từng lượt `crypto_quant_batch_hourly`. Ghép task `publish_hourly` qua cùng DAG và run ID. Báo cả thời gian chờ retry và khoảng cách từ cutoff UTC đến công bố. Đo thêm lần đầu API trả đúng release nếu có quan sát. Mốc `published_at` không đo độ trễ tải trang.
3. Tính p95 riêng cho task và DAG bằng thứ hạng gần nhất, vị trí làm tròn lên của 0,95 × số mẫu đã sắp tăng dần. Mục tiêu lần lượt dưới 60 và 300 giây. Đối soát các khóa giá, volume theo đồng định giá, tình trạng thiếu, release Ops và gap. Kiểm các giờ trùng Daily.
4. Nếu chậm, lấy mẫu theo số hàng và thời gian staging, audit, chờ khóa, đổi phiên bản và prune. Kiểm kế hoạch trên bản sao cô lập với thống kê của release trước. Nếu sai dữ liệu, giữ hoặc khôi phục bản đã kiểm theo [quy trình rollback](#r36). Xử lý rollback image và rollback dữ liệu riêng. Không bỏ audit để đạt chỉ tiêu.

<a id="r36"></a>
## Kiểm tra trước phát hành v0.0.5.2

Phần này áp dụng cho nhánh local. Các biên bản AWS bên dưới thuộc các đợt trước. Quy trình [CD](../infra/aws/deploy_remote.sh) không tự chạy migration hay restore.

1. Chụp bản sao PostgreSQL và lake cùng mốc khi writer đã dừng an toàn. Dùng bản sao tách biệt để kiểm tra khả năng khôi phục, quyền reader và tương thích với bản trước. Ghi lại release đang dùng, số khóa, các gap mở và hai watermark trước khi thay đổi.
2. Trên bản sao, chạy `python -m src.ingestion.state_store migrate --state-table-prefix p1a50_` bằng workload được phép. Thử lặp lại và chạy `python -m src.ingestion.state_store check --state-table-prefix p1a50_`. Lệnh check dùng transaction chỉ đọc. Với lake riêng, thay prefix theo cấu hình thực tế. Không dùng lệnh migrate để chẩn đoán.
3. Nếu SQL lỗi, đối chiếu schema và bản ghi cũ sau rollback transaction. Nếu mốc đầy đủ trước đây đã vượt gap mở, dừng phát hành, truy vết nến thiếu và đối soát lại. Bản vá không tự hạ watermark lịch sử.
4. Khi thay `sql/state/`, sau khi hoàn tất quy trình migration được duyệt trên đích, người vận hành xác nhận đúng SHA trong `$AWS_STATE_ROOT/state-schema-ready`. Script chạy lại check với image ứng viên đã đối chiếu digest và revision trước checkout. Thay `sql/serving/` vẫn cần `$AWS_STATE_ROOT/schema-ready` riêng. Nếu đổi cả hai thì cần cả hai xác nhận.
5. Kiểm tra bản Serving mới qua `serving.release_health` và khóa dữ liệu thực. Muốn quay lại, dùng bản `PUBLISHED` đã kiểm chứng còn đủ bảng và số dòng. Sau khi rollback, bản bị rút có trạng thái `ROLLED_BACK`. Để phục hồi tiến tới dữ liệu mới, chạy lại quy trình tạo và công bố bản mới đã được duyệt. Rollback con trỏ không hoàn tác DDL hay Bronze.

**Kiểm chứng cô lập** · [Test PostgreSQL](../tests/integration/test_resilience_v0052.py) thử DDL lỗi giữa chừng, chạy lại migration, đối chiếu nến trước và sau rollback. [Test mô phỏng CD](../tests/ci/deploy_retry.sh) chặn SHA sai và schema chưa sẵn sàng trước khi đổi checkout. Hai bài này chưa chứng minh khả năng phục hồi từ S3 trên máy thật.

## 1. Phát hành và khôi phục

- PR kiểm Python, dbt, PostgreSQL dùng một lần, secret, rule và mô phỏng deploy. PR đụng web có workflow riêng. Khi push, CI gọi cả frontend và API. Playwright dùng bộ fixture Parquet độc lập (50 mã, 370 ngày từ `web/backend/tests/preview.py`) để chạy đủ **110** ca desktop và mobile. CD tự động chỉ nhận kết quả thành công của push vào main. Lượt thủ công kiểm CI push của chính SHA đó. Script từ SHA được kiểm phải còn trùng đầu main trên máy đích.
- Sau khi triển khai thành công, `deploy_remote.sh` giữ nguyên bộ `:aws-v1`, `:previous` và các image đang dùng, đồng thời dọn tag `:candidate` và các digest `ghcr.io` cũ không còn tham chiếu; CI cũng giữ tối đa 5 phiên bản gần nhất trên GHCR mỗi package (`runtime`, `web`, `airflow`) để giới hạn dung lượng.
- Cấu hình GitHub Environment `production` và required reviewers trong Settings nếu cần duyệt thủ công. Tên environment trong YAML tự nó không tạo người duyệt. Thiếu cấu hình SSH khiến CD thất bại.
- Máy đích dùng tag mặc định `aws-v1`, có quyền ghi vào `AWS_STATE_ROOT`, tên miền HTTPS công khai cổng 443 và tài khoản đọc được cấu hình đúng. Không bật scheduler bằng deploy. Nếu scheduler đang chạy, Compose giữ profile đó. Mọi thay đổi schema cần migration tương thích ngược và kế hoạch phục hồi được kiểm riêng.
### P8.7 và P8.10 trong nhánh phát triển

1. Trên push vào main, job Docker chạy kiểm thử với chính runtime vừa build, build web và Airflow rồi smoke test. Job có quyền ghi package, push ba image vào GHCR với tag SHA và lưu artifact `release-<SHA>` gồm ba digest theo thứ tự runtime, web, airflow. Đặt quyền Actions của repository cho cả ba package nếu chúng đã tồn tại. Bước deploy chỉ cần đọc package và artifact. Xác nhận package visibility trước khi phát hành. Không lưu PAT trên máy chủ.
2. CD lấy artifact từ đúng lượt CI thành công. Nếu artifact đã hết hạn, chạy lại CI của SHA hợp lệ. Bước thủ công vẫn yêu cầu CI push main thành công. SSH kiểm SHA so với đầu main. Docker dùng token đọc tạm qua stdin và thư mục cấu hình tạm. Script khóa thư mục DAG và chờ batch, kiểm quyền collector, kéo theo digest và kiểm nhãn revision trước khi đổi checkout. Không build trên VM. Biến `force_rebuild` cũ giờ yêu cầu kéo lại image đã kiểm định. Khi chỉ thay docs, VM có thể chỉ tiến mốc Git.
3. Nếu thay `sql/serving/`, CD dừng trước checkout trừ khi `$AWS_STATE_ROOT/schema-ready` chứa đúng SHA được duyệt. Chỉ người vận hành ghi xác nhận sau khi kiểm backup có thể restore, chạy thử migration trên bản sao, kiểm quyền reader và bảo đảm cả bản cũ lẫn mới đọc được. Dùng migration mở rộng tương thích trước, dọn cột cũ ở lần sau. Nếu dữ liệu lỗi, cô lập writer, khôi phục dump và lake cùng mốc trên môi trường trống, đối soát rồi mới quyết định chuyển lưu lượng. CD không tự chạy DDL hoặc restore.
4. Trước đổi tag, lưu ba ID vào `last-successful-deploy.rollback` và giữ bộ `previous`. Khi pending ở `promoting`, retry giữ bộ đó. Kiểm ID container, HTTP nội bộ, HTTPS, cache và freshness bằng `warmup --require-fresh`. Hourly/Ops tối đa 3 giờ, Daily 30 giờ, History 54 giờ, tương lai tối đa 15 phút. Sau ít nhất 75 giây kiểm heartbeat theo trạng thái scheduler ban đầu, Grafana, hai target và sức khỏe rule. Kiểm import bằng `docker compose run --rm -T --no-deps cli airflow dags list-import-errors -o json` với cấu hình AWS. Không chạy Airflow CLI trong processor. Chỉ tiến mốc thành công sau mọi kiểm tra.
5. Nếu lỗi sau đổi tag và chỉ đổi image, script kiểm lại ID trước khi khôi phục tag và gọi Compose. Workflow vẫn báo lỗi và giữ pending. Kiểm health, dữ liệu và revision đang chạy, vì checkout có thể đã tiến trước tag. Nếu đổi bind mount, schema, DAG, seed hoặc thiếu bộ ID, phải kiểm tra thủ công và dùng PR revert tương thích. Không reset checkout, xóa volume hay hạ schema tự động. Khi khôi phục xong, triển khai lại SHA được duyệt trên main.
6. Chạy `bash tests/ci/deploy_retry.sh` trên Linux để kiểm logic với lệnh giả lập. [Báo cáo kiểm chứng](reports/p87-p810.md) tách kết quả local và AWS.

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
