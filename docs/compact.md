# P3 · Batch Compact và giám sát QuantVision

**Phạm vi.** Profile chạy tay trên Docker Desktop với PostgreSQL, metadata và control plane Airflow có sẵn. Tách khỏi web chính. Không có scheduler, Kafka, ML hay tải người dùng trong phép đo. Đây là kiểm tra giới hạn container cục bộ, chưa phải phép thử toàn bộ stack trên máy AWS.

Dashboard **Batch & Serving** dành cho Compact và các lượt chạy CLI. Để xem **Web & Freshness** của web chính, dùng [giám sát local P6.1](p6-local.md). Hai cụm dùng chung cổng 3012 và 9090 nên chỉ bật một cụm mỗi lần.

## P3.1 · Giảm số lần khởi động dbt

[Helper DAG](../infra/dags/_crypto_quant_common.py) mặc định vẫn dùng P2. Với Compact, Cosmos chạy seed và snapshot. Một lệnh dbt run thực thi cả Bronze và các model hạ nguồn theo ref, giữ nguyên selector test, mức song song 1, khóa DuckDB và WAP. Mỗi DAG có 9 task. Khi lỗi cần đọc tên model trong log, sửa và chạy lại cả nhóm với cùng mốc đã kiểm tra. Dùng `-Baseline` để so với đồ thị cũ. Không kích hoạt đồng thời hai profile.

[Profile dbt](../dbt/profiles.yml) cho phép tái sử dụng metadata Parquet trong tiến trình Compact khi nhiều phép kiểm tra quét cùng tập tệp. Không bỏ test, không lưu cache này qua lượt mới. Tránh ingest song song trong khi kiểm.

## P3.2 · Đọc dashboard

- [Prometheus](http://127.0.0.1:9090/targets) lấy mẫu 30 giây/lần, giữ tối đa theo cấu hình 3 ngày / 256 MB. [Exporter](../infra/compact/exporter.py) đọc số liệu tổng hợp qua reader. Không có dữ liệu Ops hoặc mất kết nối trả lỗi 503, kiểm `up{job="quant"}` trước khi tin các số đếm.
- [Grafana](http://127.0.0.1:3012/d/quant-serving) hiển thị trạng thái chuỗi tại lần đánh giá gần nhất. Xem cả tuổi release vì các số FRESH có thể đứng yên khi tắt lịch. Tuổi tính theo as_of UTC, không phải thời gian hoàn thành job. History chạy riêng.
- Thời gian và kết quả CLI chỉ phản ánh lần cuối chạy qua wrapper. 1 là thành công, 0 là lỗi. Khi chưa chạy sẽ chưa có số đo. [Sampler](../infra/compact/sample.ps1) trên host thu CPU (1 = một lõi) và RAM Docker lúc CLI chạy. Số liệu tạm ngừng xuất sau 30 giây không cập nhật. Có thể bỏ lỡ task ngắn. Docker socket không gắn vào Grafana, Prometheus hay exporter.
- Các cổng chỉ mở trên loopback. Grafana cho phép xem ẩn danh cục bộ. Không đưa nguyên cấu hình này lên Internet. Cần xác thực và mạng riêng trước khi deploy.

## P3.3 · Ngân sách thử máy 4 GiB, 2 CPU

| Thành phần | Giới hạn MiB | CPU |
| --- | ---: | ---: |
| Airflow CLI | 1.024 | 0,65 |
| Một task tại một thời điểm | 1.024 | 1,00 |
| Web riêng, cổng 3011 | 384 | 0,15 |
| Exporter | 128 | 0,05 |
| Prometheus | 256 | 0,05 |
| Grafana | 384 | 0,10 |
| Tổng tối đa | 3.200 | 2,00 |

Giới hạn cứng theo container, không swap. Phần còn lại theo mục tiêu là 896 MiB, chưa dành CPU riêng cho dịch vụ dùng chung. PostgreSQL, Airflow API, DAG processor, metadata, web gốc và OS nằm ngoài quota. Máy 4 GB cần kiểm tra lại với mọi thành phần cùng chịu một trần và có tải thật. Xem [dự toán AWS](deployment.md).

## Vận hành

Từ gốc repo, PowerShell 7 với ThreadJob, image web đã build theo [hướng dẫn web](../web/README.md), runtime mới, mạng platform và reader đã cấu hình. Giữ nguyên pool của platform. Bật giám sát độc lập với lịch.

```powershell
docker compose -f infra/compact/compose.yaml up -d
```

Sau khi được giao cửa sổ ghi cụ thể, làm đủ [kiểm tra trước và sau](docker-local.md#chạy-hai-batch-khi-scheduler-tắt). Xác nhận tất cả DAG pause, scheduler dừng, không có run/task hay writer khác. Lệnh sau **ghi dữ liệu thật**. Chỉ dùng khi đã đặt `$H` là biên giờ UTC đã đóng ở dạng ISO kết thúc bằng Z, không lùi mốc đã publish.

```powershell
pwsh -File infra/compact/run.ps1 -Period hourly -AsOf $H
if ($LASTEXITCODE -ne 0) { throw "Hourly failed" }
# Kiểm bản Hourly và Ops trước khi chạy riêng lệnh Daily.
pwsh -File infra/compact/run.ps1 -Period daily -AsOf $H
```

Khi không cần giám sát, dùng `docker compose -f infra/compact/compose.yaml stop` để trả RAM, giữ volume. Quay lại lệnh CLI chuẩn của platform để dùng P2. Không tự rollback dữ liệu đã công bố.

## Kết quả Docker ngày 29/12/2026

Chạy lại Hourly và Daily trên lake thật với H = 04:00 UTC, D = 00:00 UTC ngày 29/12, cùng as_of H, trước rồi sau. Mốc này đã được nạp trước đó để hai bên cùng replay. Không kéo thêm giờ mới, không chạy History. Image P2 `268878770198`, P3 thử cache `fc9601631da2`. Đo riêng cặp mới, không lấy số từ lần P2 chạy CLI 1,5 CPU. Cả hai bên dùng CLI 0,65 CPU và web Compact. Bên sau có thêm bộ giám sát và tiến trình lấy mẫu trên host.

| Chỉ số | Hourly trước | Hourly sau | Daily trước | Daily sau |
| --- | ---: | ---: | ---: | ---: |
| Task | 10 | 9 | 13 | 9 |
| Từ task đầu đến hết publish (s) | 103,9 | 75,6 | 136,3 | 128,3 |
| Khoảng đo cả CLI (s) | 143 | 106 | 169 | 159 |
| Seed + snapshot + model (s) | 23,4 | 17,8 | 40,0 | 27,5 |
| Task test (s) | 12,1 | 9,4 | 37,1 | 39,9 |
| CPU task (CPU-s) | 48,4 | 39,5 | 61,6 | 56,5 |
| CPU CLI (CPU-s) | 46,6 | 37,7 | 43,2 | 41,5 |
| Đỉnh một task (MiB) | 153,7 | 155,6 | 216,9 | 252,0 |
| Đỉnh Compact trong mẫu đủ (MiB) | 640,9 | 945,1 | 658,5 | 955,4 |
| Riêng giám sát trong mẫu đủ (MiB) | — | 333,5 | — | 301,0 |
| Tổng Docker trong mẫu đủ (MiB) | 1.759,8 | 2.074,2 | 1.814,6 | 2.140,8 |
| CPU Windows trung bình / đỉnh (%) | 36,7 / 85,1 | 28,0 / 51,8 | 26,8 / 80,2 | 31,9 / 77,4 |
| RAM Windows còn ít nhất (MiB) | 681 | 67 | 319 | 109 |
| Mẫu đủ / tổng mẫu | 71/137 | 58/106 | 115/171 | 111/161 |

Đo khoảng 1 giây/lần, RAM Docker trừ inactive_file. Mẫu đủ có cả task, CLI, web Compact, 5 dịch vụ có sẵn và (sau) 3 dịch vụ giám sát. CPU task cộng số giây CPU cuối quan sát được từng container. Một số lần đọc Docker stats bị ngắt, nên có thể thiếu đỉnh ngắn và CPU cuối task. Tổng thời gian DAG giảm 240,2 → 203,9 giây. Không quy toàn bộ chênh lệch cho dbt vì thời gian API, I/O và tải nền thay đổi. Chưa đo p95 hoặc tải liên tục. Không ghi nhận OOM trong sự kiện Docker còn lưu. Máy Windows thiếu khoảng trống RAM khi chạy, không tăng song song.

**Nghiệm thu.** Hai profile trùng tên và số lần chạy các bước dbt trong log. Hourly 99 test và 34 kết quả build Ops đạt. Daily 330 đạt và hai cảnh báo cũ (15 cặp lệch giá, 3 khoảng thiếu snapshot). Qua reader, 14 view khớp số dòng, số khóa và checksum theo khóa, bỏ ba trường thời gian nạp/công bố như [P2](batch-runtime-p2-20261229.md). Daily trỏ đúng Hourly. 186 FRESH tại mốc đối soát và 14 ngoài cấu hình, không lệch watermark trên chuỗi cấu hình. API hai web trả đủ 8.400 khóa Radar, nến cuối mở 03:00 UTC. Query qua Grafana trả dữ liệu cho 10 panel. Scheduler dừng, 7 DAG paused, không lỗi import hay run/task tồn.

### Kiểm tra riêng cache

Docker không mạng, 1 CPU, 1.024 MiB. Sao chép DuckDB vào /tmp, chỉ đọc Bronze và tệp gốc. Chạy dbt test với assert_brz_candle_keys, assert_brz_partition_dates và assert_silver_preserves_bronze. Bốn lượt đều đạt.

| Cache | Tổng thời gian 3 test trong log (s) | Đỉnh RSS tiến trình dbt (MiB) |
| --- | ---: | ---: |
| Tắt | 10,34 | 263,3 |
| Bật | 9,95 | 292,6 |
| Bật | 10,58 | 285,1 |
| Tắt | 10,90 | 264,1 |

Trung bình tiết kiệm 0,36 giây cho 3 test, đổi lấy khoảng 25 MiB RSS. RSS khác cách Docker tính working set. Giữ cache riêng cho profile Compact đã đo. Không suy rộng sang cả 332 test Daily, vì tổng thời gian task test thực tế tăng 2,8 giây.
