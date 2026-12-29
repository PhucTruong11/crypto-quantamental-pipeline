# P6 · Chế độ local và tải dashboard ngày 29/12/2026

**Có thể thử AWS 0.01 trong mạng hạn chế.** Đo API đọc dữ liệu trên Docker Desktop. Chưa kiểm chứng tải có scheduler trên máy 4 GB hoặc trải nghiệm trình duyệt qua Internet. Xem [roadmap](../tasks/roadmap.md), [ngân sách dự kiến](deployment.md) và [benchmark có DAG của P5](rehearsal-p5-20261229.md).

## Chọn chế độ

Để dùng [web chính](http://127.0.0.1:3001), giữ bốn dịch vụ chung và web-serving. Không thay cấu hình của airflow-platform hay dừng PostgreSQL dùng chung. Khi cần xem Kafka, Grafana và Airflow riêng, mở lại [bản sao P5-D](cloud-simulation.md). Kiểm tra bộ nhớ trống trên host, P4, scheduler, writer, CLI và consumer trước khi đổi chế độ. Script chỉ thao tác với project Compose `quant-p5d` đã được tạo. Không xóa volume, tạo cụm, bật lịch hoặc tự động nâng phiên bản image.

```powershell
pwsh -File infra/rehearsal/local.ps1 -Mode Status
pwsh -File infra/rehearsal/local.ps1 -Mode Local
```

Khi cần mô phỏng, dùng hai lệnh sau. Lệnh thứ hai cấp số đo cho Grafana và thoát khi web mô phỏng dừng.

```powershell
pwsh -File infra/rehearsal/local.ps1 -Mode Simulation
pwsh -File infra/compact/sample.ps1 -Directory .local/p5d/metrics -Kafka
```

Khi dừng lần đầu, API Airflow của bản sao và exporter thoát 137, processor thoát 1. Docker báo OOMKilled=false, cả hai PostgreSQL thoát 0. Đã bổ sung quan hệ phụ thuộc trong [override](../infra/rehearsal/p6.yaml) để dừng client trước kho dữ liệu. Đã kiểm tra cấu hình và chạy thử lệnh với `-WhatIf`. Cần xác nhận mã thoát sau thay đổi ở lần bật/tắt tiếp theo. Sau khi mở lại, kiểm cả dữ liệu, trang quản trị và tình trạng broker trước khi chạy thử.

## Dashboard và tính nhất quán

- FastAPI giữ một bản JSON và gzip đã kiểm tra cho mỗi process, khóa khi tạo lại cache. Sau 60 giây, yêu cầu kế tiếp đọc danh sách bảng và các release hiện hành theo scope từ `serving.serving_releases`. Kiểm tra revision và đọc dữ liệu trong cùng giao dịch read-only, repeatable read.
- Khi danh sách bảng, release ID, thứ tự publish hoặc checksum đổi, đọc lại dữ liệu. Bao gồm rollback và thay đổi cùng ngày. Bảng tùy chọn `option_chain` chưa có phiên bản, hoặc thiếu release hợp lệ, buộc đọc đầy đủ khi hết hạn. Thay đổi ngoài quy trình publish trên bảng đã có phiên bản có thể không được phát hiện. Không sửa bảng trực tiếp.
- ETag yếu lấy từ SHA-256 của JSON. Tab dùng lại bản trong bộ nhớ khi nhận 304. Lỗi đọc hoặc kiểm tra trả 503 và cho phép thử lại. Không ghi snapshot vào localStorage. Độ trễ giao diện còn phụ thuộc chu kỳ hỏi lại một phút khi tab đang hoạt động.
- Đã so SHA-256 JSON đã giải nén trên web chính trước và sau khi đổi image. Kết quả trùng nhau. Bản sao và web chính có mốc dữ liệu riêng. Muốn quay lại, dùng image đã lưu trước P6 cho riêng `web-serving`, kiểm lại nội dung API sau khi đổi và tải lại tab. Không rollback DB để đổi phiên bản web.

## 1 · Tài nguyên

Hai cặp so sánh độc lập. Đo chế độ nghỉ với cùng web P6 trong 30 giây trước/sau khi dừng 10 container mô phỏng. Đo cache với cùng 10 container mô phỏng chạy ở cả hai lượt, không tính 5 container ngoài cụm. RAM trừ inactive_file. CPU trung bình bằng chênh lệch CPU-giây chia thời gian thực, 1,0 là một lõi.

| Phạm vi | Trước | Sau |
|---|---:|---:|
| Nghỉ · số container | 15 | 5 |
| Nghỉ · RAM trung bình | 2.240,55 MiB | 1.072,50 MiB |
| Nghỉ · CPU trung bình | 0,384 lõi | 0,292 lõi |
| Stress · RAM đỉnh cụm | 1.217,66 MiB | 1.214,52 MiB |
| Stress · CPU trung bình cụm | 0,141 lõi | 0,106 lõi |
| Stress · CPU p95 cụm | 0,257 lõi | 0,274 lõi |
| Stress · RAM đỉnh web | 101,90 MiB | 82,66 MiB |
| Stress · CPU tích lũy web | 2,102 s | 1,401 s |

Trong chế độ nghỉ, cụm mô phỏng chiếm 1.161,13 MiB trước khi dừng. Phần chung dao động từ 1.010,85 xuống 1.003,89 MiB. Có 28/31 và 31/31 mẫu đủ dịch vụ. Không tính Windows, WSL hoặc trình duyệt. Không suy từ phần giảm này ra mức tiết kiệm của cache.

## 2 · Thời gian GET /api/dashboard

Dùng bản sao Hourly cutoff 08:00 UTC ngày 29/12, 50 mã. Giữ nguyên cấu hình [P5-D](../infra/rehearsal/kafka.yaml) với ngân sách 4 GiB, 2 CPU bao gồm phần dự trữ cho CLI và task đang tắt. Web 192 MiB, 0,115 CPU. Warehouse 224 MiB, 0,11 CPU. Không có publish khi đo.

| Kịch bản | Lượt mỗi bản | p95 trước | p95 P6 |
|---|---:|---:|---:|
| Cache trống · 5 đồng thời | 5 | 10.613 ms | 9.576 ms |
| Cache nóng · 5 | 15 | 199 ms | 244 ms |
| Cache nóng · 10 | 30 | 300 ms | 269 ms |
| Cache nóng · 20 | 60 | 602 ms | 459 ms |
| Sau TTL · 20, cùng release | 20 | 6.712 ms | 668 ms |
| ETag trùng · 20, đo riêng | 60 sau P6 | — | 192 ms |

Chỉ chạy [stress.py](../infra/rehearsal/stress.py) trên bản sao cô lập. Để lặp phép đo, xác minh image cũ và mới riêng biệt, tạo lại riêng web mô phỏng cho từng bản, đợi health sẵn sàng và không mở dashboard trước lượt đầu. Chạy `python -B infra/rehearsal/stress.py` từ gốc repo. Chụp Docker stats mỗi giây song song. Script tải trọn gzip trên localhost:13011, nghỉ 62 giây sau lượt đầu để qua TTL và trả lỗi nếu không ổn định. So hashes giữa hai lần chạy.

Mỗi bản đạt 130/130 HTTP 200, SHA-256 của JSON đồng nhất giữa các lượt và hai bản. Đợt gửi If-None-Match riêng đạt 60/60 HTTP 304, tránh gửi lại 2.508.088 byte gzip mỗi yêu cầu. Đã kiểm thử thay release, quay lại release trước và lỗi reader bằng fixture.

Chỉ một lượt A/B, thời gian 80,4 và 73,5 giây tính cả chờ TTL. Dùng 76/81 và 73/75 mẫu đủ 10 dịch vụ. CPU nền chịu tác động chu kỳ đọc DAG. p95 nhóm 5 nóng tăng 45 ms và CPU p95 cụm tăng nhẹ. Cần đo lặp trên VM để đánh giá độ ổn định.

## P6.1 · Giám sát web theo nhu cầu

Web chính trả `cutoffs` cùng snapshot Serving. Trình duyệt kiểm tra lại mỗi 30 giây, kể cả khi HTTP 304. Cảnh báo khi thiếu Hourly hoặc Daily, mốc không hợp lệ, đi trước đồng hồ hơn 15 phút hoặc quá tuổi. Giới hạn Hourly 3 giờ, Daily 30 giờ và History 54 giờ nếu có. Kiểm đồng hồ máy trước khi điều tra. Preview không dùng quy tắc này.

**Bật khi cần** trên máy có web-serving chạy, mạng ngoài `laplaptech-lab`, reader hiện hữu và image đã chuẩn bị theo [compact](compact.md). Không chạy cùng cụm khác đang giữ cổng 9090 hoặc 3012. Từ gốc repo dùng PowerShell 7.

```powershell
New-Item -ItemType Directory -Force .local/monitor-metrics | Out-Null
docker compose -p quant-monitor -f infra/compact/monitor.yaml up -d
pwsh -File infra/compact/sample.ps1 -LocalWeb
```

Mở [Grafana](http://127.0.0.1:3012/d/quant-monitor) và [cảnh báo Prometheus](http://127.0.0.1:9090/alerts). Trong cửa sổ khác, chạy lệnh sau để dừng riêng ba container. Trình lấy mẫu thoát ở vòng tiếp theo. Giữ volume để xem lại lịch sử.

```powershell
docker compose -p quant-monitor -f infra/compact/monitor.yaml stop -t 30
```

- Prometheus lấy mẫu 30 giây, lưu tối đa theo cấu hình 3 ngày hoặc 256 MB. Giữ cổng quản trị và `/metrics` trong mạng riêng. Grafana cho phép xem nội bộ. Chưa gửi thông báo ra ngoài.
- Web ghi số yêu cầu theo mã HTTP và histogram thời gian xử lý dashboard trong một worker. Thời gian này chưa tính mạng và trình duyệt. Web và exporter là hai nguồn độc lập. Exporter chỉ đọc Serving.
- [Sáu cảnh báo](../infra/compact/alerts.yml) kiểm nguồn mất kết nối, thiếu release bắt buộc, mốc cũ hoặc tương lai (thêm Ops 3 giờ), release FAILED tạo sau lần publish gần nhất, HTTP 5xx trong 5 phút và ổ chứa workspace dưới 5 GiB trong 5 phút. Lỗi trước khi tạo release cần xem log DAG. Nếu Ops trống khiến exporter lỗi, kiểm cảnh báo mất nguồn trước.
- Mẫu host tổng hợp web, monitoring và task Quant có nhãn, loại dịch vụ chung. Đĩa đo trên ổ workspace, không đại diện ổ đĩa ảo WSL. Khi dừng lấy mẫu, số đo host hết hạn sau 30 giây và cảnh báo đĩa không còn dữ liệu.

**Đo tại local ngày 29/12/2026.** Hai nguồn hoạt động. 10 truy vấn của 8 panel có dữ liệu. Sau khi đặt GOMEMLIMIT 135 MiB cho Grafana và 90 MiB cho Prometheus, ba container giám sát từ khoảng 399 MiB xuống 271 rồi 265,4 MiB (201,8 + 38,54 + 25,06). Đây là mẫu khi chạy ổn định, chưa đo đỉnh dài hạn hay RAM tiến trình PowerShell. Web riêng 70,16 MiB. Hourly và Ops báo trễ với lịch tắt. Bốn scope không có cờ publish lỗi. Web chính giữ nguyên hash nội dung sau khi tách trường cutoffs, gồm 19.450 nến. Đã kiểm lần đọc 304 và cảnh báo trên trình duyệt rộng 390 và 1.366 px.

### Kiểm tra sau khi đổi cấu hình Grafana

Grafana local nạp dashboard từ `/etc/monitor` theo [cấu hình riêng](../infra/compact/monitor-dashboards.yml). Compact dùng `/etc/quant`. Giữ đường dẫn ổn định vì Grafana có thể giữ ID theo file trên volume cũ. Khi cập nhật, dùng Compose `up -d` như trên để nhận mount mới. Chỉ restart sẽ giữ mount cũ.

Kiểm tra `/api/search` chỉ có `quant-monitor`, trang chủ mở **Web & Freshness** và cả 8 panel có dữ liệu sau khi lấy mẫu. Nếu báo trùng ID, kiểm đường dẫn provider và log provisioning trước khi thay đổi bất kỳ volume nào.

## P6.2 · Đo từng task và thử phục hồi

Phân tích lại 18 task từ [lần chạy P5-D](rehearsal-p5-20261229.md) ngày 29/12, không nạp lại dữ liệu. Với log tuần tự của một lần `airflow dags test` và tệp mẫu cùng lượt, chạy từ gốc repo. Thay hourly bằng daily để đo Daily. Các tệp đầu vào nội bộ không nằm trong Git.

```powershell
python -B infra/compact/task_profile.py .local/p5d/hourly-live.log .local/p5d/hourly-live.jsonl
```

Mỗi dòng JSONL có dạng `[epoch_seconds, [["task", "container_id", MiB, cpu_seconds, io_bytes], ...], ...]`. Mỗi task dùng container mới. CPU và I/O là giá trị tích lũy cao nhất lấy mẫu được, có thể thiếu đoạn cuối. RAM là đỉnh quan sát trong container. Thời gian đo giữa hai mốc DAG TEST bao gồm cả khởi tạo và chờ.

| Task chọn lọc | Tổng giây | Trước mốc khởi tạo Docker (s) | CPU (s) | RAM (MiB) |
|---|---:|---:|---:|---:|
| Hourly · ingest | 52,30 | 25,28 | 14,02 | 179,91 |
| Hourly · freshness | 12,35 | 0,31 | 9,97 | 154,27 |
| Hourly · dbt models | 7,97 | 0,42 | 5,91 | 185,18 |
| Hourly · publish | 10,70 | 0,46 | 2,79 | 132,63 |
| Daily · import pending DeFi | 22,26 | 20,14 | 0,59 | 22,95 (1 mẫu) |
| Daily · ingest | 20,00 | 0,32 | 5,10 | 185,89 |
| Daily · audit | 18,80 | 0,34 | 9,57 | 104,88 |
| Daily · dbt tests | 44,86 | 0,62 | 18,87 | 245,06 |
| Daily · publish | 39,70 | 1,13 | 4,05 | 156,50 |

Manifest HTTP cho thấy Hourly có 51 phản hồi 200, p95 1.402 ms. Daily có 110 lượt, p95 493 ms, gồm 11 lượt OKX trả 429 rồi thành công 200 ở cùng nhãn yêu cầu. Không cộng thời gian các yêu cầu chạy song song. Ưu tiên đo thời gian khởi tạo, truy vấn kiểm thử dbt và chờ khi publish trước khi đổi thư viện.

Trên ba ca ingestion cô lập dùng HTTP giả, cProfile ghi 27 lần merge khoảng 1,45 giây, 13 lần validate_candles khoảng 0,009 giây. Các hàm gọi lồng nhau. Nếu thử Polars ở P6.3, bắt đầu với merge trên cùng bản sao, so khóa, giá trị, null, watermark và RAM trước khi cân nhắc thay thế.

**Phục hồi.** Fixture kiểm cửa sổ BTC sau gián đoạn dài hơn lookback 3 giờ, lỗi trước ghi Bronze và trước commit, replay, dedup và đổi hoặc quay lại release. Trên bản sao P5-D, kho tắt trả 503. Sau khi kho sẵn sàng, cùng web trả 200 trong 9,78 giây, đủ 50 mã và 8.400 dòng order flow, cutoff Hourly 08:00 UTC. Đọc lại với ETag trả 304. Đây là thời gian truy vấn lạnh sau khi kho sẵn sàng. Chưa đo toàn bộ thời gian khôi phục máy.

## Trước khi mở cho người dùng

Thử máy riêng với batch trực tiếp và web, tắt Kafka và Harness. Làm nóng bằng một lần đọc dashboard hợp lệ trước khi nhận tải vì health chỉ kiểm tiến trình. Kiểm 503, CPU burst, RAM cả máy và dung lượng đĩa khi có publish mới, lúc backup và khi restore. Đối soát release, quyền reader và watermark. Chỉ thử lịch 24–48 giờ sau khi được phép. Giữ các cổng quản trị riêng.
