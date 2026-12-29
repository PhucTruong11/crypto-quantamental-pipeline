# P5.1–P5.3 · Batch và Kafka sau Serving trên 4 GiB, 2 CPU

Số đo và hạn mức bên dưới thuộc lần chạy trước khi thêm Kafka Console. Xem [Cloud Simulation](cloud-simulation.md) cho ngân sách hiện tại và bốn giao diện.

Ngày 29/12/2026. Cùng mốc dữ liệu với [P4](rehearsal-p4-20261229.md). Hai DAG Airflow thật chạy thủ công bằng `dags test` trên bản sao dữ liệu thật, với các tác vụ Docker và API nguồn. Không đổi dữ liệu hay lịch của platform chung.

## Phạm vi sửa

- **P5.1 · Consumer.** Bản tin lỗi không kế thừa payload trước. DLQ ghi tọa độ Kafka nếu không giải mã được. Khóa giao dịch theo nhóm và lô bảo đảm chỉ một consumer đánh dấu đủ scope khi hai partition về đồng thời.
- **P5.2 · Vòng đời release.** [Outbox](kafka_streaming_design.md) bật khi có thư mục Claim-Check hoặc `SERVING_OUTBOX_ENABLED=1`. Batch mặc định không tạo sự kiện mới. Release có sự kiện chờ ACK vẫn được giữ. Rollback xuất gói mới từ dữ liệu của release đích và gia hạn riêng, giữ nguyên gói cũ.
- **P5.3 · Phục hồi và web.** Backup v2 chứa lake và DuckDB có kiểm SHA-256. Backup v1 chỉ kiểm các tệp có trong manifest, trả về `full_lake=false`. API tự chọn dạng nén. Middleware gzip chỉ xử lý tệp tĩnh.

## Kết quả đo

| Chỉ số | Hourly P4 | Hourly P5 | Daily P4 | Daily P5 |
|---|---:|---:|---:|---:|
| Task thành công | 9/9 | 9/9 | 9/9 | 9/9 |
| Task đầu đến publish, giây | 79,01 | 98,26 | 140,78 | 151,39 |
| Cả CLI Airflow, giây | 138,38 | 165,28 | 199,07 | 218,01 |
| Relay + consumer sau CLI, giây | — | 14,38 | — | 16,29 |
| Toàn lượt tới khi consumer thoát, giây | — | 180,56 | — | 235,49 |
| RAM đỉnh đồng thời, MiB | 1.412,40 | 1.756,23 | 1.558,65 | 1.707,52 |
| CPU trong lượt DAG, CPU-giây | 77,48* | 89,64 | 108,71 | 107,72 |
| API trả 200 và đọc được JSON Serving trong DAG | 40/40 | 50/50 | 50/51 | 69/69 |
| p95 API trong DAG, giây | 1,387 | 6,771 | 10,985 | 6,122 |
| p95 API với các mẫu dưới 5 giây, ms | 1.384 | 53,7 | 1.272 | 52,6 |
| Windows còn ít RAM nhất, MiB | 771 | 719 | 672 | 484 |

\* P4 Hourly thiếu khoảng 35 giây đo đầu. Không quy toàn bộ chênh lệch cho Kafka. Hạn mức CPU từng dịch vụ và cách nén web cũng đã đổi. Mỗi DAG chạy một lần. Thời gian cuối gồm khởi tạo container, lấy mẫu và chờ consumer hết thông điệp.

- Toàn lượt P5 gồm Kafka dùng 93,92 và 113,65 CPU-giây, trung bình 0,52 và 0,48 lõi, p95 khoảng 1,12 và 1,11 lõi. Broker đạt đỉnh 135,21 và 135,61 MiB. Grafana đạt 303,16 trên 320 MiB. Cả 9 dịch vụ nền không bị OOM hoặc restart.
- Đọc Docker stats khoảng mỗi giây, cộng RAM cùng thời điểm trừ inactive file cache, lấy chênh lệch CPU theo ID container. Có 71/168 và 124/220 mẫu trong DAG thấy đủ 11 container do task chạy nối tiếp. Có thể bỏ sót đỉnh ngắn. Giới hạn áp dụng cho container thử, chưa bao gồm Windows, WSL, Docker và dịch vụ ngoài cụm.
- Một client gọi `/api/dashboard` với gzip khoảng 3 giây/lần. Trung vị 31,8 và 33,9 ms. Bảy lần chậm 6,12–9,48 giây cách nhau khoảng một chu kỳ cache 60 giây cộng thời gian nạp. Mẫu dưới 5 giây chỉ là ước lượng khi cache còn nóng. Cả 128 lượt tính thêm lúc relay và consume đều thành công. Đã thử riêng `gzip;q=0`, `identity` và `gzip`, nội dung giải nén trùng nhau.

## Đối soát và phục hồi

- Cutoff Hourly 04:00 UTC ngày 29/12, nến mới nhất mở 03:00. Daily chốt lúc 00:00 cùng ngày và dùng đúng release Hourly với as-of 04:00. Có 50 mã đến hết 28/12. History dùng bản nền từ 29/09 đến 27/12, không chạy lại DAG History.
- dbt Hourly đạt 99/99 và Ops đạt 34/34. Daily đạt 330/332, hai cảnh báo cũ gồm 15 chênh giá Binance/OKX và 3 ngày thiếu snapshot DeFi. Không có lỗi HTTP hoặc phân tích phản hồi trong lần nạp Daily.
- 186/186 chuỗi cấu hình đạt FRESH theo mốc thử, 0 lệch watermark, 14 chuỗi không áp dụng. Reader so với kho gốc khớp 14/14 view, đủ khóa duy nhất và khớp MD5 theo thứ tự khóa sau khi loại `_ingested_at`, `latest_ingested_at`, `published_at`.
- Bốn sự kiện nền độc lập, hai cặp Hourly + Ops và Daily + Ops. Cả 8 xác minh Claim-Check, không trùng, không DLQ, không bị chặn. Mỗi cặp trả `false → true` cho `batch_complete`. Offset cuối 2/2/1/3, lag 0. Tổng 29 tệp Parquet khoảng 13,33 MiB.
- Kiểm độc lập SHA-256 của 11.409 tệp lake, gồm 879 Parquet Bronze, và DuckDB. Manifest v2 xác minh 11.411 tệp tính cả danh mục Bronze. Đổi một byte trên bản sao Raw, rồi Bronze, cả hai đều bị từ chối. Hoàn byte và kiểm lại thành công. Backup này không bao gồm PostgreSQL, Kafka hoặc thư mục claims riêng.
- [Khôi phục PostgreSQL](../infra/rehearsal/restore.py) sang database mới trong cụm thử mất 65,7 giây cho dump và restore, 83,6 giây tính cả kiểm sau restore. Khớp 14 view kể cả cột thời gian và 4 release đang dùng. Trước khi phục hồi dịch vụ thật cần sao lưu riêng cả thư mục claims và vị trí đọc Kafka.

## Cách chạy lại có kiểm soát

1. Chỉ dùng khi các writer nghỉ, scheduler tắt, đã kiểm ngân sách và có đích mới. [prepare.py](../infra/rehearsal/prepare.py) với `--kafka` sao chép vào `.local/p5d` và dựng watermark từ Bronze. Không dùng lại thư mục, volume hay credential cũ cho một lần khởi tạo mới.
2. Build `crypto-quant-runtime:p5d` từ Dockerfile gốc, `crypto-quant-web:p5d` từ `web/Dockerfile` và `crypto-quant-events:p5d` từ [Dockerfile.events](../infra/rehearsal/Dockerfile.events). Dùng Compose với `-p quant-p5d --env-file .local/p5d/compose.env -f infra/rehearsal/compose.yaml -f infra/rehearsal/kafka.yaml`. Airflow dùng lại image platform có Cosmos.
3. Khởi tạo metadata Airflow và Serving trong cụm riêng. Tạo `serving.release.v1` 4 partition và `serving.dlq.v1` 1 partition. Công bố mốc nền cho 4 scope với release ID riêng và đối soát trước khi chạy. Kiểm tra 2 DAG paused, không lỗi import. Chín dịch vụ nền có tổng hạn mức 2.560 MiB và 0,72 CPU theo [overlay](../infra/rehearsal/kafka.yaml).
4. Dùng `python infra/rehearsal/run.py hourly 2026-12-29T04:00:00Z --kafka` rồi `daily` với cùng mốc trên bản sao tương ứng. CLI 512 MiB, 0,28 CPU và tối đa một task 1.024 MiB, 1 CPU. Có thể chạy [sampler](../infra/compact/sample.ps1) với `-Directory .local/p5d/metrics -Kafka` cho Grafana.
5. Sau mốc nền và sau mỗi DAG, chờ CLI và task thoát. Dùng service `bootstrap` chạy lần lượt `python -m src.load.cli outbox-relay` và `python -m src.load.cli outbox-consume --group p5bench --require-claim-check --timeout 6`. Kiểm offset và lag bằng `rpk group describe p5bench`. Không chạy relay hay consumer đồng thời với tác vụ Airflow trong ngân sách này.
6. Khi kết thúc, kiểm backup, chạy `python -m infra.rehearsal.restore --kafka` rồi dừng riêng project thử. Giữ volume. Chưa đo chạy lịch dài ngày, nhiều client, broker dự phòng hoặc AWS.
