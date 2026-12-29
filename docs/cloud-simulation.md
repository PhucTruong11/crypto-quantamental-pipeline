# Cloud Simulation · P5-D trên Docker Desktop

Mặc định dùng [chế độ Local của P6](p6-local.md) để tránh chạy hai cụm cùng lúc. Các cổng dưới đây chỉ hoạt động khi mở Simulation.

Cụm `quant-p5d` dùng bản sao P5-D với mạng, PostgreSQL, metadata và volume riêng. Giới hạn cộng dồn của các container không bao gồm Windows, WSL, trình duyệt hay các dịch vụ ngoài cụm. Chưa đo trên EC2.

| Giao diện | Kiểm tra |
|---|---|
| [Airflow](http://127.0.0.1:13013/dags) | Dùng Viewer riêng để xem hai DAG chạy thủ công, đều paused. |
| [Grafana](http://127.0.0.1:13012/d/quant-serving/quantvision-batch-serving?from=now-30m&to=now&refresh=10s) | Freshness, publish, thời gian CLI và tài nguyên. Chọn khoảng thời gian chứa lượt chạy. |
| [Kafka Console](http://127.0.0.1:13014/topics) | Xem 4 partition của `serving.release.v1`, lag nhóm `p5bench` và topic lỗi `serving.dlq.v1`. |
| [QuantVision](http://127.0.0.1:13011/#pipeline) | Xem luồng, Radar và dữ liệu Serving của bản sao. |

Chỉ dùng trên localhost. Console có thao tác quản trị, không chuyển tiếp cổng. [Prometheus](http://127.0.0.1:19090/targets) theo dõi hai nguồn. Cụm không có scheduler. Relay và consumer chạy từng lượt sau publish nên nhóm có thể có 0 thành viên sau khi xử lý hết.

## Mở lại cụm đã khởi tạo

Từ thư mục gốc, kiểm tra tài nguyên và bảo đảm không còn writer. Không chạy cùng P4 vì trùng cổng.

```powershell
$sim = @('-p','quant-p5d','--env-file','.local/p5d/compose.env','-f','infra/rehearsal/compose.yaml','-f','infra/rehearsal/kafka.yaml','-f','infra/rehearsal/p6.yaml')
docker compose @sim config --quiet
pwsh -File infra/rehearsal/local.ps1 -Mode Simulation
docker compose @sim ps
```

Chạy một phiên `pwsh -File infra/compact/sample.ps1 -Directory .local/p5d/metrics -Kafka` trên host để cấp số đo cho Grafana. Sampler thoát khi web P5-D dừng. Chờ các UI sẵn sàng và kiểm tra cả `/api/dashboard` trước khi đo tải ổn định.

[Compose](../infra/rehearsal/kafka.yaml) cấp 10 dịch vụ nền 2.656 MiB và 0,76 CPU, CLI 416 MiB và 0,24 CPU, một task 1.024 MiB và 1 CPU. Đợi CLI và task thoát trước khi chạy `bootstrap` theo [quy trình P5](rehearsal-p5-20261229.md). Khi không còn tác vụ, dừng riêng cụm bằng `pwsh -File infra/rehearsal/local.ps1 -Mode Local` để giữ volume.

## Lần chạy 29/12/2026, mốc 08:00 UTC

| Chỉ số | Hourly | Daily |
|---|---:|---:|
| Task thành công | 9/9 | 9/9 |
| Từ task đầu đến hết publish, giây | 120,88 | 188,35 |
| Cả Airflow CLI, giây | 229,90 | 267,96 |
| Toàn lượt gồm relay và consumer, giây | 247,65 | 284,50 |
| RAM đỉnh cùng lúc, MiB | 1.655,37 | 1.749,35 |
| CPU trung bình / p95, lõi | 0,68 / 1,25 | 0,46 / 1,13 |
| Windows còn ít RAM nhất, MiB | 293 | 642 |
| API thành công toàn lượt | 63/65 | 84/84 |
| API thành công trong DAG | 59/61 | 79/79 |
| Trung vị / p95 khi thành công trong DAG, giây | 0,035 / 8,79 | 0,036 / 7,47 |

Một client gọi dashboard khoảng 3 giây/lần. Hourly chồng lên khởi động Airflow và Grafana. Hai yêu cầu đầu trả 503 do PostgreSQL hủy truy vấn sau 5 giây. Lúc làm mới cache, một lần thành công vẫn mất 18 giây. Mẫu Docker khoảng một giây, trừ inactive file cache, có một lỗi lấy mẫu Daily. Không cộng đỉnh riêng từng container.

Mỗi DAG phát 2 sự kiện được xác minh qua Claim-Check, không trùng hoặc vào DLQ, lag cuối bằng 0 trên 4 partition. Không có dịch vụ nền bị OOM hoặc khởi động lại. 14 view không trùng khóa. 186 chuỗi cấu hình đạt FRESH và khớp watermark, 14 không áp dụng. Daily có 15 chênh lệch giá và 3 ngày thiếu snapshot DeFi.

Mức 4 GiB / 2 CPU phù hợp thử nghiệm tuần tự. Giữ mức này để đo tiếp sau khi cải thiện truy vấn dashboard lúc hết cache. Chưa đo tải đồng thời nhiều người, scheduler liên tục hoặc máy AWS.
