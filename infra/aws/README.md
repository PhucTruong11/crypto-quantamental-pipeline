# Gói triển khai độc lập cho P7 · AWS 0.01 (`Lightsail Linux 4 GB / 2 vCPU / 80 GB SSD`)

Bộ tệp trong thư mục `infra/aws/` đóng gói trọn bộ hệ thống cho **1 máy Linux độc lập** theo đúng thiết kế [docs/deployment.md](../../docs/deployment.md#4-cloud-staging--phase-3-dự-kiến) và [tasks/roadmap.md](../../tasks/roadmap.md), **tách hoàn toàn khỏi Windows PowerShell (`platform.ps1`, `sample.ps1`) và `airflow-platform` dùng chung ở local**.

## 1. Ranh giới an toàn mặc định của `P7 · AWS 0.01`

- **Không có LapLapTech / project khác:** `resources.json` chỉ khai báo `crypto_quant` trong trần `4.096 MiB` / `2 CPU`. `airflow_meta` và `crypto_quant_dev` chạy trên hai PostgreSQL 16 riêng.
- **Giữ Scheduler, Kafka và AI/ML Harness TẮT mặc định:**
  - `scheduler` nằm trong `profiles: [p8-scheduler]` (chỉ bật ở **P8** khi chạy thử 24–48 giờ có phê duyệt).
  - Không khởi tạo Redpanda, relay, consumer hay dịch vụ LLM/ML trên VM 4 GB.
- **Mạng hạn chế & khóa cổng quản trị:**
  - `:8080` (Airflow UI), `:9090` (Prometheus), `:3012` (Grafana có mật khẩu đăng nhập), `:3001` (FastAPI gốc) chỉ bind `127.0.0.1` (truy cập qua SSH tunnel / WireGuard). PostgreSQL không mở cổng host.
  - `caddy` chỉ proxy `/` và `/api/*` sang `web:8000` (bỏ giới hạn `0,08 CPU` cũ, nâng lên `0,35 CPU` / `256 MiB`) và chặn theo danh sách `AWS_ALLOW_CIDRS` (mặc định chỉ cho loopback cho đến khi bạn mở IP cho phép).
- **Giám sát luôn bật trên Linux (`<= 350 MiB`):**
  - `exporter` + `prometheus` (lưu `7` ngày / `512 MB`, `GOMEMLIMIT=90MiB`) + `grafana` (`GF_AUTH_ANONYMOUS_ENABLED=false`, `GOMEMLIMIT=135MiB`) chạy thường trực.
  - `collector.py` chạy ngoài host Linux (thay cho `sample.ps1` trên Windows) để ghi `/metrics/resources.json` mà **không cấp `/var/run/docker.sock` cho bất kỳ container giám sát nào**.

## 2. Kiểm tra tài khoản AWS trước khi tạo máy

1. Kiểm tra số dư **AWS Free Plan / Credit** thực tế (`$100` dự trù 3 tháng, `$200` dự trù 5–6 tháng với giả định `$24/tháng` VM + `$3–$6/tháng` snapshot/log/egress = **`$27–$30/tháng`**).
2. Bật **AWS Budgets alerts ở `50% / 80% / 100%`**.
3. Chọn region **Singapore (`ap-southeast-1`)**, kiểm tra kết nối hợp lệ tới REST API của Binance, OKX và DefiLlama từ VM trước khi nạp dữ liệu.

## 3. Khởi tạo trên máy Linux (`Ubuntu 24.04 LTS`)

Chạy từ thư mục gốc repository trên VM đích (ví dụ dùng `/srv/crypto-quant` làm thư mục dữ liệu ngoài Git):

```bash
# 1. Build 3 image cục bộ trên VM (hoặc pull digest đã pin từ ECR)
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

# 4. Bật cụm dịch vụ P7 (chưa bật scheduler!)
$COMPOSE up -d
```

## 4. Collector tài nguyên Linux & Warm-up Web (`P6`)

```bash
# Chạy thử 1 mẫu tài nguyên & đĩa trống cho Prometheus/Grafana
python3 -m infra.aws.collector --metrics-dir /srv/crypto-quant/metrics --workspace-dir /srv/crypto-quant --once

# Chạy nền collector mỗi 10 giây (nên bọc thành systemd service trên VM)
nohup python3 -m infra.aws.collector --metrics-dir /srv/crypto-quant/metrics --workspace-dir /srv/crypto-quant --interval 10 >/var/log/quant-collector.log 2>&1 &

# Làm nóng cache P6 (/api/dashboard) và xác nhận ETag 304 trước khi mở lưu lượng
python3 -m infra.aws.ops warmup --url http://127.0.0.1:3001
```

## 5. Chạy kiểm chứng DAG thủ công & Sao lưu DR trọn bộ ra ngoài VM

```bash
# Kiểm tra đủ 6 DAG được nạp (đều paused, không lỗi import)
$COMPOSE run --rm --no-deps cli dags list

# Tạo gói DR trọn bộ (Backup v2 lake + DuckDB SHA-256 KÈM warehouse.dump pg_dump -Fc)
python3 -m infra.aws.ops backup --root /srv/crypto-quant --out /srv/crypto-quant/backups

# Kiểm định toàn vẹn SHA-256 cả lake, DuckDB và warehouse.dump trước khi đồng bộ lên S3 / máy riêng
python3 -m infra.aws.ops verify-backup --bundle /srv/crypto-quant/backups/<ten_thu_muc_backup>
```

> **Lưu ý vận hành:** Luôn giữ bản sao DR ngoài VM mỗi ngày (`aws s3 sync` lên bucket mã hóa hoặc `rsync`/tải về máy riêng) và diễn tập `pg_restore` + `verify-backup` trên môi trường cô lập để bảo đảm mục tiêu `RPO <= 24h`, `RTO <= 4h` trước khi mở lịch `p8-scheduler` ở giai đoạn **P8**.
