# Gói triển khai độc lập cho P7 · AWS v0.0.1 (`Lightsail Linux 4 GB / 2 vCPU / 80 GB SSD`)

**Ghi chú v0.0.5.2** · Đọc [điều kiện phát hành R36](../../docs/operations.md#r36) trước khi nâng cấp. Prefix mặc định của gói AWS là `p1a50_`. Kiểm thư mục `lake/_quarantine` tồn tại trước khi chạy task dọn dẹp. Các thay đổi này chưa được triển khai lên máy thật.

[QuantVision trên AWS](https://quantvision.duckdns.org/) · [Sơ đồ v0.0.1](../../docs/diagrams/aws-v0.0.1.svg)

Các bước P7 bên dưới dùng để dựng máy mới. Bản vận hành ngày 30/12 đã có HTTPS, lịch P8, giám sát và đích sao lưu S3. Không chạy lại bootstrap trên máy đang phục vụ.

Bộ tệp trong thư mục `infra/aws/` đóng gói trọn bộ hệ thống cho **1 máy Linux độc lập** theo đúng thiết kế [docs/deployment.md](../../docs/deployment.md#aws-live) và [tasks/roadmap.md](../../tasks/roadmap.md), **tách hoàn toàn khỏi Windows PowerShell (`platform.ps1`, `sample.ps1`) và `airflow-platform` dùng chung ở local**.

## 1. Ranh giới an toàn mặc định của `P7 · AWS v0.0.1`

- **Không có LapLapTech / project khác:** `resources.json` chỉ khai báo `crypto_quant` trong trần `4.096 MiB` / `2 CPU`. `airflow_meta` và `crypto_quant_dev` chạy trên hai PostgreSQL 16 riêng.
- **Giữ Scheduler, Kafka và AI/ML Harness TẮT mặc định:**
  - `scheduler` thuộc profile `p8-scheduler`. VM vận hành đã mở lịch. Máy khôi phục và lab phải giữ scheduler tắt để tránh có hai writer. Không dùng trạng thái mặc định của Compose để suy ra trạng thái VM.
  - Không khởi tạo Redpanda, relay, consumer hay dịch vụ LLM/ML trên VM 4 GB.
- **Mạng hạn chế & khóa cổng quản trị:**
  - `:8080` (Airflow UI), `:9090` (Prometheus), `:3012` (Grafana có mật khẩu đăng nhập), `:3001` (FastAPI gốc) chỉ bind `127.0.0.1` (truy cập qua SSH tunnel / WireGuard). PostgreSQL không mở cổng host.
  - `caddy` chỉ proxy `/` và `/api/*` sang `web:8000` (0,35 CPU / 224 MiB với Compose cơ sở) và chặn theo danh sách `AWS_ALLOW_CIDRS` (mặc định chỉ cho loopback cho đến khi bạn mở IP cho phép).
- **Giám sát luôn bật trên Linux**
  - Exporter 64 MiB, Prometheus 128 MiB (7 ngày / 512 MB), Grafana 448 MiB (`GF_AUTH_ANONYMOUS_ENABLED=false`, `GOMEMLIMIT=245MiB`). Tổng hạn mức 640 MiB. P7.1 đo đỉnh 458,5 MiB cho ba container lúc nghỉ, vượt mục tiêu 350 MiB.
  - `collector.py` chạy ngoài host Linux (thay cho `sample.ps1` trên Windows) để ghi `/metrics/resources.json` mà **không cấp `/var/run/docker.sock` cho bất kỳ container giám sát nào**.

## 2. Kiểm tra tài khoản AWS trước khi tạo máy

1. Kiểm tra số dư **AWS Free Plan / Credit** thực tế (`$100` dự trù 3 tháng, `$200` dự trù 5–6 tháng với giả định `$24/tháng` VM + `$3–$6/tháng` snapshot/log/egress = **`$27–$30/tháng`**).
2. Bật **AWS Budgets alerts ở `50% / 80% / 100%`**.
3. Chọn region **Singapore (`ap-southeast-1`)**, kiểm tra kết nối hợp lệ tới REST API của Binance, OKX và DefiLlama từ VM trước khi nạp dữ liệu.

## 3. Khởi tạo trên máy Linux (`Ubuntu 24.04 LTS`)

Chạy từ thư mục gốc repo trên VM riêng, với Python đã cài các phụ thuộc dự án. Dùng shell root cho các thao tác khởi tạo và sao lưu trên Linux. Thư mục state phải mới, chỉ quản trị viên truy cập. Docker Engine chạy rootful, không remap UID. Với image đã kiểm tra, PostgreSQL dùng UID/GID 999 cho init.sql, runtime và exporter dùng 10001 cho thông tin kết nối và dữ liệu. Xác nhận lại các ID khi đổi image. Không cấp quyền đọc chung cho secret.

```bash
# 1. Chỉ bootstrap thủ công. CD P8.10 dùng digest GHCR theo docs/operations.md.
docker build -t crypto-quant-runtime:aws-v1 .
docker build -t crypto-quant-web:aws-v1 -f web/Dockerfile .
docker build -t crypto-quant-airflow:aws-v1 -f infra/aws/Dockerfile.airflow infra/aws

# 2. Sinh thư mục state cô lập (/srv/crypto-quant), SCRAM-SHA-256 init.sql & compose.env (0600)
DOCKER_GID=$(stat -c '%g' /var/run/docker.sock)
python3 -m infra.aws.ops init \
  --root /srv/crypto-quant \
  --domain localhost \
  --allow-cidrs "127.0.0.1/32 <IP_CUA_BAN>/32" \
  --public-bind 0.0.0.0 \
  --http-port 80 \
  --https-port 443 \
  --docker-gid "$DOCKER_GID"

# 3. Khởi động database và chạy migration (Serving + Airflow metadata)
COMPOSE="docker compose -p quant-aws --env-file /srv/crypto-quant/compose.env -f infra/aws/compose.yaml"
$COMPOSE up -d --wait metadata warehouse
$COMPOSE run --rm --no-deps bootstrap python -m src.load.cli migrate
$COMPOSE run --rm --no-deps cli db migrate
$COMPOSE run --rm --no-deps cli pools set platform_memory 2 "Quant memory"

# 4. Bật cụm dịch vụ P7 (chưa bật scheduler!)
$COMPOSE up -d
```

Để diễn tập trên host dùng chung, thêm `-f infra/aws/rehearsal.yaml` sau compose.yaml từ đầu. Chỉ chạy một CLI mỗi lần. Giữ scheduler tắt. Dùng project, volume, mạng và cổng trống. Cấu hình này giới hạn tổng tài nguyên container, không mô phỏng kernel hay tốc độ ổ đĩa Lightsail.

Khi diễn tập, 9 dịch vụ nền dùng tối đa 2.048 MiB, CLI 512 MiB và một task 1.024 MiB. Tổng 1,98 CPU, còn 512 MiB cho hệ điều hành và Docker. CLI tạm dùng 64 MiB trong phần dự phòng 320 MiB nếu tính cả 256 MiB cho Docker. Không chạy thêm bootstrap cùng lúc.

Grafana có thể khởi động rất lâu ở 0,06 CPU. Trong lần thử P7.1, khi chưa chạy CLI hoặc task, tạm cấp 0,4 CPU và 480 MiB cho riêng Grafana. Chờ `/api/health` báo database ok rồi trả về giới hạn diễn tập trước khi đo.

```bash
grafana_id=$($COMPOSE ps -q grafana)
docker update --cpus 0.4 --memory 480m --memory-swap 480m "$grafana_id"
curl --retry 60 --retry-delay 5 --retry-connrefused --max-time 10 -fsS http://127.0.0.1:3012/api/health
docker update --cpus 0.06 --memory 448m --memory-swap 448m "$grafana_id"
```

Chờ API và DAG processor sẵn sàng. Kiểm tra trước khi nạp dữ liệu.

```bash
$COMPOSE run --rm --no-deps cli dags list-import-errors
$COMPOSE run --rm --no-deps cli dags test crypto_quant_platform_check
```

Chỉ warm-up sau khi đã khôi phục dữ liệu và xác minh Serving. Database chỉ mới migrate chưa có release.

### P7.2 · Kiểm thử batch trên bản sao riêng

Dùng overlay diễn tập ở trên. Kiểm tra các DAG paused, không có task chờ hoặc đang chạy và không có writer khác. Hai lệnh sau ghi lake, watermark, DuckDB và Serving của lab. Chốt H là giờ UTC vừa đóng và D là nửa đêm UTC cùng ngày. Trước phút 05, nếu bỏ tham số, Airflow có thể lấy kỳ Hourly trước đó.

```bash
H=$(date -u +%Y-%m-%dT%H:00:00Z)
D="${H%T*}T00:00:00Z"
$COMPOSE run --rm --no-deps cli dags test -c "{\"cutoff_utc\":\"$H\"}" crypto_quant_batch_hourly
```

Chỉ chạy Daily khi Hourly đã publish và reader xác nhận nến mới nhất mở tại H trừ một giờ cho từng mã.

```bash
$COMPOSE run --rm --no-deps cli dags test -c "{\"cutoff_utc\":\"$D\",\"as_of_utc\":\"$H\"}" crypto_quant_batch_daily
```

Đối chiếu ngày D trừ một ngày, release Hourly được Daily tham chiếu, trạng thái từng nguồn trong `serving.pipeline_health` và cutoff trả về từ web. Phân biệt snapshot DeFi với lịch sử do DAG riêng cập nhật. Khi đo, cộng RAM các container cùng thời điểm, gồm cả CLI và task con. Ghi riêng thời gian DAG và thời gian toàn lệnh. Dừng cụm thử sau khi kiểm tra.

## 4. Collector tài nguyên Linux & Warm-up Web (`P6`)

```bash
# Chạy thử 1 mẫu tài nguyên & đĩa trống cho Prometheus/Grafana
python3 -m infra.aws.collector --metrics-dir /srv/crypto-quant/metrics --workspace-dir /srv/crypto-quant --once

# Trên Lightsail, kiểm tra service đang lấy mẫu mỗi 15 giây trước khi deploy
systemctl is-active crypto-quant-collector.service
sudo -n -l systemctl restart crypto-quant-collector.service

# Làm nóng cache P6 (/api/dashboard) và xác nhận ETag 304 trước khi mở lưu lượng
python3 -m infra.aws.ops warmup --url http://127.0.0.1:3001
```

## 5. Chạy kiểm chứng DAG thủ công & Sao lưu DR trọn bộ ra ngoài VM

```bash
# Kiểm tra đủ 6 DAG được nạp (đều paused, không lỗi import)
$COMPOSE run --rm --no-deps cli dags list

# Tạo gói DR trọn bộ (Backup v2 lake + DuckDB SHA-256 KÈM warehouse.dump pg_dump -Fc)
python3 -m infra.aws.ops backup --root /srv/crypto-quant --out /srv/crypto-quant/full-dr

# Kiểm định toàn vẹn SHA-256 cả lake, DuckDB và warehouse.dump trước khi đồng bộ lên S3 / máy riêng
python3 -m infra.aws.ops verify-backup --bundle "/srv/crypto-quant/full-dr/$BACKUP_NAME"
```

Giữ writer, relay và lịch tắt trong suốt lúc sao lưu. Dùng thư mục full-dr riêng, không dùng chung nơi xoay vòng Backup v2. Gói mới chỉ xuất hiện sau khi kiểm cả lake, DuckDB, dump và claims. P6.3 dùng `.local/claims`, bản cũ dùng `claims`. Nếu cả hai cùng tồn tại phải đối soát trước. Khi phục hồi, chép `claims/` trong gói về `.local/claims/`.

Diễn tập trên đích trống khác. Tạo role owner, reader và database từ phần đầu init.sql trước đoạn CREATE SCHEMA. Dùng `pg_restore --single-transaction --exit-on-error -U crypto_quant_owner -d crypto_quant_dev warehouse.dump`. Khôi phục lake và duckdb từ cùng gói, cấp quyền cho UID 10001. Đối chiếu checksum từng release, số dòng, freshness qua reader và thử mở DuckDB. Không ghi đè đích cũ khi bản mới chưa đạt.

### Sao lưu ngoài máy chủ

[backup_s3.sh](backup_s3.sh) dùng `AWS_DR_S3_BUCKET` và prefix mặc định `aws-dr`. Thiết lập nơi nhận và quyền ghi ngoài repo. Script dùng flock để tránh hai lượt backup đồng thời, giữ một gói local, kiểm manifest rồi dùng `aws s3 cp --sse AES256`. Trên AWS có operator mới, backup giữ khóa độc quyền trên thư mục DAG từ lúc lấy snapshot tới hết pg_dump, rồi nhả trước khi nén. Vẫn cần tránh writer ngoài Airflow. Dùng AWS CLI hỗ trợ `--checksum-algorithm SHA256`. So metadata `sha256` của object với SHA-256 toàn file tải về, sau đó kiểm manifest. Chỉ kết luận backup đạt khi có bằng chứng đọc lại từ S3. Script không tự đặt lịch.

Để nghiệm thu, tải một archive từ S3 vào đích cô lập, giải nén và kiểm lại bằng `verify-backup`. Làm theo các bước phục hồi phía trên, ghi tuổi dữ liệu mất và thời gian đến khi reader đối chiếu thành công. Mục tiêu RPO ≤ 24 giờ và RTO ≤ 4 giờ đang chờ kiểm chứng. Gói không thay thế cấu hình máy, thông tin kết nối hay metadata Airflow. Xem [kế hoạch v0.0.2](../../tasks/roadmap.md#versions).
