# Roadmap QuantVision · từ batch local đến vận hành và nghiên cứu

[Kế hoạch kiểm chứng Gold](plan.md) · [Checklist sau PR #30](todo.md) · [Kế hoạch Airflow & Web](airflow-web/plan.md) · [Kế hoạch DAG & Cẩm nang Airflow](airflow-web/dag-plan-and-guide.md) · [Airflow mẫu](airflow-web/airflow-example.md)

[QuantVision v0.0.1](https://quantvision.duckdns.org/) đã chạy trên [AWS Lightsail](../docs/deployment.md#aws-live) ngày 30/12/2026. Batch đi thẳng tới Serving. Kafka, ML và AI Harness nằm ngoài bản cloud này.

<a id="versions"></a>
## Các phiên bản sản phẩm

Các mốc P mô tả hạ tầng và các mốc S mô tả công việc nghiên cứu. Bảng này quyết định thứ tự phát hành. Mốc sau chỉ là kế hoạch.

| Phiên bản | Bàn giao | Điều kiện nghiệm thu |
|---|---|---|
| **v0.0.1 · Đã phát hành** | Lightsail, Airflow/Cosmos, dbt, PostgreSQL Serving, dashboard HTTPS, giám sát và công cụ sao lưu | [Nghiệm thu P7 và kiểm tra công khai](../HISTORY.md). Tiếp tục kiểm tra độ bền ở v0.0.2 |
| **v0.0.2 · Ổn định vận hành** | Đo 72 giờ liên tục, theo dõi chi phí, cải thiện tải trang, cảnh báo và phục hồi | Checklist bên dưới có số đo và bằng chứng khôi phục |
| **v0.0.3 · Quản trị dữ liệu** | Theo dõi từng task, replay có giới hạn, catalog, lineage và kiểm định | [G1–G10](#governance) tái hiện lỗi, phục hồi và truy vết từ dashboard về nguồn |
| **v0.0.4 · Local** | [R1–R10](#btc-readiness) · Replay tới Serving, kiểm chất lượng, bằng chứng thời điểm, backfill BTC | [1.094 mẫu hồi cứu](../docs/reports/v004-btc-readiness.md) đạt. Chưa có lịch sử công bố thực tại T cho tập ba năm |
| **v0.0.5–v0.0.5.2 · Local** | [Độ tin cậy R11–R36](#reliability) | Mất nến riêng lẻ vẫn có thể công bố phần đạt. Phục hồi có bằng chứng từ Bronze tới Serving và diễn tập rollback |
| **v0.0.6 · Đang kiểm chứng** | [Hiệu năng công bố Hourly](#hourly-publish) | p95 task dưới 60 giây, p95 cả DAG dưới 300 giây, giữ nguyên kiểm tra từng khóa và rollback |
| **v0.1.0 · Quant Research** | Backtest, phân tích nhân tố, tối ưu danh mục, rủi ro và phân loại trạng thái thị trường | Đánh giá walk-forward có phí và trượt giá, so với BTC và danh mục đều trọng số. Dữ liệu đến sau không thay kết quả quá khứ |
| **v0.2.0 · ML Platform** | Đặc trưng theo thời điểm, dự báo 24 giờ, MLflow tracking và registry | Tái lập dự báo và so ngoài mẫu. Lưu báo cáo cả khi chưa vượt đối chứng |
| **v0.2.1 · Vận hành mô hình** | Dự báo thử theo lô, giám sát, rollback và ML Insights | Chỉ xuất kết quả đã duyệt. Tắt model không ảnh hưởng dashboard |
| **v0.3.0 · AI Harness** | Trợ lý nghiên cứu, chất lượng dữ liệu, phân tích Quant và mô hình. Gọi LLM qua API, công cụ chỉ đọc, bộ nhớ theo phiên | Bộ câu hỏi chuẩn kiểm nguồn, cutoff, quyền, độ đúng và chi phí. Từ chối khi thiếu dữ liệu. Tắt AI không ảnh hưởng pipeline |
| **v0.4.0 · Sự kiện, có điều kiện** | Kafka sau Serving, Claim-Check chọn lọc, thông báo và báo cáo định kỳ | Chỉ cân nhắc khi có ít nhất ba consumer độc lập cần retry và replay, cách hiện tại gặp giới hạn và máy đích đủ tài nguyên |

### Checklist v0.0.2

**Mốc trước kiểm thử P8.7–P8.10 (`2027-01-01`, `main @ 4652156`, PR #57 đã deploy lên AWS)** · [Runbook](../docs/operations.md) và mã nguồn v0.0.2 đã chạy thật trên Lightsail (`10/10` container, `0` OOM, `0` alert, `186 FRESH`). Đã xác minh trên AWS: `crypto-quant-collector.service` (1 tiến trình duy nhất), Grafana `10/10` panel (`P8.5`), benchmark HTTPS (`P8.6`), Deribit `5` kỳ Hourly liên tiếp, cổng/IAM/S3 (`P8.2` cơ bản) và lineage trên trang System. Còn cần hoàn tất trước khi gắn tag `v0.0.2`: đủ 72h liên tục (`P8.1`), rà Lightsail Console/UFW (`P8.2`), xác minh lịch S3 hằng ngày (`P8.3`), diễn tập khôi phục 3 lượt trực tiếp từ S3 (`P8.4`), diễn tập rollback/duyệt tay (`P8.7`) và kiểm đầy đủ độ phủ lịch sử (`P8.8`). G1–G4, G9–G10 thuộc `v0.0.3`.

- [ ] [Deribit BTC và ETH](../docs/ingestion_design.md#quyền-chọn-deribit-theo-giờ) · **Đã nghiệm thu 5 kỳ Hourly liên tiếp trên AWS** (`21:05Z`–`01:05Z` ngày 01/01/2027, slot đổi `00:00Z → 01:00Z`, `1.722` hợp đồng `BTC 978 / ETH 744`, task `23,4–25,0 s`, RAM đỉnh máy chủ `58,4%`). Còn tiếp tục theo dõi giờ thiếu và độ phủ tích lũy tới 90 ngày.

- [ ] P8.1 · Theo dõi mỗi kỳ Hourly, Daily, History, Maintenance và Watchdog trong 72 giờ (đến hết 02/01/2027). So watermark, độ mới và release. Ghi CPU burst, RAM toàn máy, đĩa và chi phí.
- [ ] P8.2 · Đã xác minh trên VM (`01/01/2027`): chỉ mở `22`/`80`/`443`, khóa quản trị `127.0.0.1`, IAM `crypto-quant-s3-backup` bị chặn `ListAllMyBuckets`, S3 ẩn danh trả `403`. Còn kiểm tra hai khuyến nghị Lightsail trên Console và quyết định bật `ufw` host (hiện `inactive`).
- [x] P8.3 · Đã xác minh lịch cron `/etc/cron.d/crypto-quant-dr-s3` (`02:30 UTC` / `09:30 VN`): có đủ 3 gói hằng ngày trên S3 (`30/12`, `31/12`, `01/01` `300 MB`, `SSE=AES256`), gói `01/01` tải về khớp SHA-256 metadata từng byte và vượt qua `verify-backup` (`7.595` tệp).
- [x] P8.4 · Đã hoàn tất 3 đợt diễn tập phục hồi trực tiếp từ S3 trên đích Docker cô lập (tắt lịch, `01/01/2027`, chi tiết tại [báo cáo P8.7–P8.13](../docs/reports/p87-p810.md)): Lần 1 máy trống (`RTO 65,69 s`, `RPO ~0,5–2,5h`), Lần 2 dựng toàn bộ stack Linux `4 GB / 2 vCPU` (`RTO 232,82 s`, `9/9` container, `0` OOM, `0` lỗi DAG, `0` trùng khóa), Lần 3 làm hỏng `warehouse.dump` bị từ chối và lùi gói `2026-12-31` thành công (`RTO 82,14 s`, `RPO ≤ 24h`). Tất cả đều đạt mục tiêu `RTO ≤ 60 phút` và `RPO ≤ 24 giờ`.
- [x] P8.5 · Đã xác minh trên AWS (`01/01/2027`): Grafana `v13.4.1` đủ `10/10` panel (thang 5xx `0..1`, RAM máy chủ, đĩa, hợp đồng Deribit), Prometheus `10/10` rule `inactive / health=ok`, `0` alert firing, kiểm HTTPS ngoài VM qua `ops warmup --require-fresh` đạt. (Lược bỏ Alertmanager/Telegram để giữ cụm 4 GB gọn nhẹ.)
- [x] P8.6 · Đã đo thực tế trên HTTPS AWS (`01/01/2027`, client VN → Mumbai): refresh cache `1.744 ms`, HTTP 200 warm (`n=15`) `p50 487,8 ms` / `p95 946,4 ms`, HTTP 304 ETag (`n=20`) `p50 151,5 ms` / `p95 153,1 ms`; xác nhận web tự đổi ETag và nhận bản `01:00Z` Hourly + Deribit sau chu kỳ cache 60 giây.
**Cập nhật nhánh phát triển sau `fedabba`** · [Số đo và giới hạn](../docs/reports/p87-p810.md). Các ô mở cần thêm bằng chứng trên môi trường đích.

- [ ] P8.7 · Đã có chặn DDL, kiểm tra heartbeat, import, Grafana và Prometheus. Đã thử phục hồi tag Docker và khôi phục dump PostgreSQL 16 với dữ liệu mẫu. Khi kiểm import trên AWS, processor gặp 2 sự kiện OOM và khởi động lại một lần, sau đó healthy. Đã kiểm lại bằng CLI riêng 512 MiB. Còn diễn tập cả Compose, PR revert và khôi phục trên bản sao production.
- [ ] P8.8 · Đã kiểm toàn bộ cửa sổ hiện có của Serving bằng reader. Xác minh 182 ngày đầu TAO/OKX, so dấu kiểm sau lần publish khác và đối chiếu Raw khi có sửa muộn.
- [x] P8.9 · Đã chia payload theo trang, giữ API đầy đủ và CSV. Đã benchmark đối chứng local. Khi phát hành, đo lại HTTPS và tải trùng giờ DAG.
- [x] P8.10 / P8.11 · Đã nghiệm thu thực tế trên GitHub Actions & AWS (`2090d1e`, CI `#53081433347` 6/6 job gồm **110/110** Playwright E2E + GHCR build/push/retention 5 bản; CD `#53081833721` kéo thẳng digest xuống Lightsail trong `2m34s`, `verify_stack.py` xanh, `0` alert) và đo lại HTTPS `P8.13` (`overview` gzip `-74,96%`, warm `p95 306,5 ms`, 304 `p95 156,3–165,7 ms`, `0` 5xx, `quant-aws-web-1` `78,8 / 224 MiB`). Chỉ còn chờ đủ mốc 72h (`P8.1`) để gắn tag `v0.0.2`.

<a id="reliability"></a>
### v0.0.5.2 · Phục hồi dữ liệu và kiểm soát phát hành

Nhánh `dev-v005-resilience` kế thừa [R11–R28](../HISTORY.md) của v0.0.5 và v0.0.5.1. Bảng dưới mô tả phần đã triển khai trong mã nguồn local. [Kiểm thử PostgreSQL](../tests/integration/test_resilience_v0052.py) dùng dữ liệu tổng hợp.

| Mốc | Thay đổi | Điều kiện kiểm chứng |
|---|---|---|
| R29 | Migration giữ mốc đầy đủ khi nến đầu chuỗi còn thiếu | Chạy lại DDL giữ `complete_watermark=NULL`, trạng thái cũ vẫn nâng cấp được |
| R30 | [Phục hồi từ Raw](../src/ingestion/gap_repair.py) trước API | Có Raw hợp lệ thì 0 request, thiếu Raw mới tải một mã và một nến đóng |
| R31 | Độ phủ của lượt nạp toàn danh mục tách khỏi sửa lẻ | 44/50 vẫn là 88% sau khi chữa một mã, số gap mở giảm từ 6 xuống 5 |
| R32 | [Hourly](../infra/dags/crypto_quant_batch_hourly.py) xử lý các gap đến hạn | Các mốc 1, 3, 6 và 24 giờ tính từ lúc phát hiện. Sau lần cuối còn thiếu thì chuyển kiểm tra thủ công |
| R33 | [WAP](../src/load/wap.py) lưu bằng chứng theo bản công bố | Phân biệt `BRONZE_RECOVERED` với `SERVING_VERIFIED` theo mã, sàn, kỳ và giờ UTC |
| R34 | [Maintenance](../infra/dags/crypto_quant_maintenance.py) dọn vùng cách ly sau backup | Chỉ xóa tệp bị loại quá 90 ngày, có khóa ghi và không sửa bản sao |
| R35 | Đưa hồi quy vào [CI](../.github/workflows/ci.yml) | PostgreSQL 16, DuckDB/dbt, kiểm cạnh DAG và quyền mount trên fixture |
| R36 | [Kiểm schema và rollback](../docs/operations.md#r36) | DDL lỗi phải hoàn tác. Thiếu xác nhận hoặc sai state phải dừng trước checkout. Thử rollback WAP rồi xuất bản mới |

**Còn lại trước phát hành** · Chạy CI trên GitHub và kiểm DAG bằng image đích trong môi trường riêng. Xác nhận lịch, quyền mount và việc gửi cảnh báo thực. Chưa thay đổi AWS hoặc Airflow dùng chung. Nghiên cứu hồi cứu có thể tiếp tục ở local. Chỉ tự động cấp dữ liệu cho ML sau khi kiểm đủ nến và thời điểm dữ liệu thực sự sẵn sàng.

<a id="governance"></a>
### v0.0.3 · Theo dõi ingestion, replay và quản trị dữ liệu

Bắt đầu bằng một ca BTC/USDT trên Binance 1H. Dùng fixture thiếu một giờ giữa chuỗi, bản sửa đến trễ và lỗi sau ghi Bronze. Khi đối soát được mới mở rộng sang Daily, OKX và DeFiLlama. Tận dụng metadata hiện có của Airflow, dbt và Serving trước khi cân nhắc dịch vụ mới.

**Cập nhật 01/01/2027** · v0.0.3 đã merge qua [PR #58](https://github.com/PhucTruong11/crypto-quantamental-pipeline/pull/58) tại `5284f0d`. [CI #126](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/53086823779) và [deploy #10](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/53087219094) đã thành công. Các thay đổi v0.0.4 bên dưới chỉ ở local.

| Mốc | Việc cần làm | Nghiệm thu |
|---|---|---|
| G1 | Liên kết DAG run, task, lần thử, nguồn, tập dữ liệu, mã và khoảng UTC `[start, end)` | Tra ngược được từ release tới đúng lần nạp và manifest |
| G2 | Ghi nối tiếp trạng thái chờ, chạy, thành công, lỗi và bỏ qua. Ghi thời gian, số dòng, mã lỗi và watermark trước/sau | Phát hiện tác vụ treo, retry giữ nguyên dấu vết lần lỗi và không đếm đôi số dòng |
| G3 | Lập kế hoạch replay theo nguồn, mã và cửa sổ. Ưu tiên Raw, ghi rõ khi cần gọi API | Chạy thử chỉ liệt kê khóa thiếu, bản sửa, giới hạn và phạm vi bị ảnh hưởng. Chặn khoảng ngoài phạm vi đã duyệt |
| G4 | Khóa một writer, dựng lại partition và các chỉ số phụ thuộc đến hết cửa sổ lookback liên quan | Retry sau lỗi và replay hai lần cho cùng khóa, giá và checksum. Watermark không lùi, con trỏ Serving chỉ đổi sau kiểm định |
| G5 | Lập danh mục từ dbt artifacts và cấu hình nguồn, ghi chủ sở hữu, grain, khóa, đơn vị, SLA và phiên bản schema | Mỗi trường công bố có nguồn và định nghĩa. CI phát hiện đổi schema làm hỏng consumer |
| G6 | Lần theo nguồn → Bronze → Silver → Gold → Serving → widget | Truy được một nến, một nhân tố và một snapshot DeFi đến đúng phiên bản. Phân biệt snapshot thực thu với lịch sử dựng lại |
| G7 | Kiểm khóa trùng, nến chưa đóng, OHLC sai, độ phủ và độ mới theo nguồn | Lỗi nghiêm trọng chặn công bố và giữ bản tốt trước. Cảnh báo lệch sàn có mẫu, ngưỡng, người xử lý và hạn rà soát |
| G8 | Đối soát độc lập theo khóa, thời gian sự kiện, thời điểm nạp và thời điểm khả dụng | Phân biệt thiếu, 0 và không áp dụng. Bản sửa sau T không được làm đổi dữ liệu đầu vào tại T |
| G9 | Hiển thị trạng thái, độ phủ, lỗi và phạm vi ảnh hưởng trên trang System chỉ đọc | Từ giờ bị thiếu tìm được task lỗi và lần phục hồi. Không lộ log thô hoặc quyền ghi trên web |
| G10 | Diễn tập xuyên suốt lỗi → cảnh báo → replay → kiểm định → công bố → xác nhận phục hồi | So bản trước và sau theo khóa, kiểm cả mã ngoài phạm vi và cache web. Lưu bằng chứng và thời gian xử lý |

<a id="btc-readiness"></a>
### v0.0.4 · Dữ liệu nghiên cứu BTC

| Mốc | Kết quả local | Phạm vi và điều kiện |
|---|---|---|
| R1 | Replay Bronze → dbt → WAP | Thử Hourly hai lần, giữ ETH và cùng release. Lỗi công bố không ghi thành công sớm |
| R2 | Kiểm định trước khi chuyển release | Kiểm cột, OHLC, giờ thiếu, mã bị mất và dòng tiền. Ghi cảnh báo bản sửa |
| R3 | Lịch sử phiên bản BTC | Ghi sau công bố, kiểm retry và rollback. Chưa bật trên AWS |
| R4 | Tách tập nghiên cứu | Parquet hồi cứu và view theo thời điểm. Cấm dùng giờ đóng làm giờ công bố |
| R5 | Binance Spot BTC/USDT 1H | 2024–2026 UTC, 26.304/26.304 nến đóng |
| R6 | Đối soát Raw, Bronze, Silver, Gold | 0 sai lệch, kiểm độc lập đặc trưng và nhãn theo ngày |
| R7 | Thay mô tả chung trong catalog | 66 trường trong 15 view hiện hữu, tái tạo catalog web |
| R8 | CI so hợp đồng với commit gốc | Chặn xóa view/cột, đổi khóa, scope hoặc đơn vị đã khai báo. Kiểm local trước khi push |
| R9 | Báo cáo tự động | `python -m scripts.btc_readiness` tái lập từ Raw. So hash, số mẫu, độ phủ và byte |
| R10 | Đồng bộ tài liệu | [Nhật ký](../HISTORY.md), [báo cáo và cách chạy](../docs/reports/v004-btc-readiness.md), [mục tiêu ML](../plan/goal.md) |

Tiếp theo chạy nghiên cứu hồi cứu và tích lũy riêng dữ liệu công bố khi được phép triển khai. Chỉ kết luận về tính khả thi tại thời điểm thực sau khi có đủ lịch sử theo T và bằng chứng cho nhãn.

### Kế hoạch bàn giao sau quản trị dữ liệu

| Thứ tự | Công việc | Bằng chứng để chuyển bước |
|---|---|---|
| 1 · S4 | [Q1–Q4 rồi Q5–Q8](../docs/quant_research.md) | Kiểm ca 4/6 nhân tố, dữ liệu sửa muộn, phí, trượt giá, so benchmark và tái lập báo cáo |
| 2 · S5 | [M1–M7](../docs/ai_ml_harness.md#ml-track) trên CPU riêng | So Ridge với và không có dòng tiền trên cùng tập ngoài mẫu. Lưu quyết định duyệt hoặc dừng cùng số đo |
| 3 · S6 | [M8–M10](../docs/ai_ml_harness.md#ml-ops) khi có ứng viên đạt | Chạy thử tách khỏi xếp hạng, kiểm drift, sai số, tải máy và rollback. Nếu M6 không đạt thì bỏ qua dự báo và H6 |
| 4 · S3 | [H0–H5](../docs/ai_ml_harness.md#ai-track) sau đánh giá ML. H6 chỉ đọc dự báo đã duyệt, H7 tùy nhu cầu | Dùng [ma trận từ 5 repo](../docs/model_lessons.md) so câu trả lời theo mẫu và API. Kiểm quyền, nguồn, p95 và chi phí mỗi câu đúng. Hết ngân sách vẫn tra cứu được |
| 5 · v0.4.0 | Thử lại [P6.3](../docs/kafka_streaming_design.md) nếu cần phân phối sự kiện | Replay không nhân đôi báo cáo hoặc dự báo. Kiểm DLQ và rollback, tắt relay khi ảnh hưởng batch |

## Thứ tự triển khai hạ tầng

| Mốc | Công việc | Điều kiện đi tiếp |
| --- | --- | --- |
| P1 → P2 | [Kiểm Bronze](../docs/batch-runtime-20261229.md), sau đó [gom lệnh dbt trong Airflow](../docs/batch-runtime-p2-20261229.md) | So cùng cutoff, tập model, test, khóa, giá trị, freshness và tài nguyên. Giữ khóa ghi và WAP. |
| P3.1 | Gom Bronze cùng Silver/Gold/Ops trong profile Compact, bật cache metadata Parquet theo tiến trình | Giữ test, khóa và số liệu, đo lại trước/sau. Chưa đổi engine sang Polars. |
| P3.2 | [Prometheus và Grafana](../docs/compact.md) theo dõi Ops, tuổi release, CLI và tài nguyên | Chỉ đọc Serving, không mở socket Docker cho bộ giám sát. Kiểm nguồn mất kết nối và ngân sách RAM. |
| P3.3 | [Compact local](../docs/compact.md) theo ngân sách 4 GiB, 2 CPU | Đo DAG thật nối tiếp. PostgreSQL và control plane còn chạy ngoài quota. Kiểm lại trên máy độc lập trước khi thuê. |
| P4 | [Diễn tập Production Readiness 4 GiB / 2 CPU](../docs/rehearsal-p4-20261229.md) · phục hồi, backup SHA-256, `pg_restore` và tải API | Đã đạt trên bản sao cô lập (`1,56 GiB` đỉnh, `0` OOM, `14/14` view khớp MD5). Cần bỏ hard-cap `0,08 CPU` cho `web` và đo tải 24–48h với scheduler trên VM đích. |
| P5-D | [Event-driven Serving](../docs/kafka_streaming_design.md) với outbox tùy chọn và Claim-Check | [P5.1–P5.3 đã kiểm chứng](../docs/rehearsal-p5-20261229.md) với 18 task, 8 sự kiện, lag 0. RAM đỉnh cụm 1.756 MiB. Trước khi bật Kafka thường trực cần đo tải kéo dài, theo dõi backlog, hạn gói và độ trễ khi hết cache. Giữ broker tắt mặc định. [P5-C](batch-kafka-plan.md) giữ làm lab. |
| P6 · Local | [Chuyển chế độ, cache và tải 5/10/20](../docs/p6-local.md) | Đã đo 130 lượt mỗi bản. Với 20 yêu cầu sau hạn cache và release giữ nguyên, p95 giảm từ 6.712 xuống 668 ms. Còn kiểm cold start trên VM. |
| P6.1 · Giám sát | [Giám sát theo nhu cầu](../docs/p6-local.md), cảnh báo tuổi dữ liệu ngay cả khi Ops vẫn xanh | Đã kiểm 6 cảnh báo, 8 panel, 265–271 MiB ở local. Tắt giám sát không dừng web. Cần thử dài hạn trên VM |
| P6.2 · Đo và phục hồi | [Phân tích 18 task P5-D](../docs/p6-local.md), đối chiếu manifest và thử lỗi cô lập | Đã kiểm retry, replay, cửa sổ theo watermark và phục hồi 503 → 200 → 304 trên bản sao. Ưu tiên đo khởi tạo, dbt tests và publish |
| P6.3 · Kafka sau Serving | [Event + Claim-Check chọn lọc](../docs/kafka_streaming_design.md) cho các release mới. Giữ nguyên ingestion và DuckDB | Đã đo A/B trên hai cụm cô lập (`quant-p63a` vs `quant-p63b`, `30/12/2026`): `13/13` view khớp, `186 FRESH`, `0` Parquet cho Hourly/Ops (`pg_release`), `4,39 MiB` Daily + `0,22 MiB` History (`claim_check`), DLQ `history` replay về `TOTAL-LAG = 0`, broker `+163–170 MiB` RAM (`2,4–3,7` CPU-giây cho `broker+events`). Giữ broker tắt mặc định |
| P7 · AWS v0.0.1 | Lightsail Linux 4 GB, 2 vCPU, không Harness | **Đã triển khai & nghiệm thu thực tế trên AWS Lightsail Mumbai (`ap-south-1a`, `30/12/2026`):** `9/9` container + `systemd` collector (`~888 MiB` RAM nghỉ, giám sát `~274 MiB <= 350 MiB`, `0` OOM), `platform_check` (`63,6 s`), `daily`/`hourly` (`129,2 s`)/`history` đều PASS, đủ `4/4` scope Serving (`186 FRESH`, `14 NOT_CONFIGURED`), `/api/dashboard` `2,78 s` cold / `2,64 ms` ETag `304`, Backup DR `127 MB` (`1.889` tệp + `warehouse.dump`) verified SHA-256, cổng quản trị khóa `127.0.0.1` (SSH tunnel) và đã đặt AWS Budgets (`30 USD/tháng` + `Zero-Spend`). Lúc nghiệm thu ban đầu scheduler tắt. P8 sau đó đã mở lịch trên AWS. |
| P8 · Vận hành | HTTPS, lịch tự động, giám sát và sao lưu ngoài VM | Đã có HTTPS và các lượt chạy theo lịch. Hoàn tất kiểm chứng 72 giờ và phục hồi S3 ở v0.0.2. |
| P9 · AI/ML | [Quant → ML → AI](../docs/ai_ml_harness.md) sau khi có hợp đồng dữ liệu. Copilot đọc Serving, ML nghiên cứu ngoại tuyến | Phát hành độc lập. Chỉ ghép dự báo có phiên bản đã nghiệm thu. [Chưa cần CDC](../docs/kafka_streaming_design.md#quyết-định-cdc-cho-aws-v001). |
| P10 · Di chuyển | Từ tháng 4 chuẩn bị OCI A1, thử image ARM64 và khôi phục trên bản sao | Ưu tiên hạn credit hơn thứ tự nghiên cứu. Chỉ một writer. Đối soát trước khi chuyển. |
| P11 · Dài hạn | Đo lại trên Oracle, đặt hạn mức, kiểm tra phục hồi | Xem xét Iceberg, Trino khi có nhu cầu thật về lưu trữ và truy vấn. |

## Phục hồi và dữ liệu trễ trước P9

**Kiểm tra chỉ đọc 29/12/2026 lúc 09:44 UTC, local chính.** Scheduler tắt, 7 DAG paused. Ops ghi nhận 186 FRESH tại 04:00 UTC. Hourly chốt 04:00, nến cuối mở 03:00 cho 50 mã. So với nến đã đóng mới nhất lúc kiểm tra, thiếu 5 kỳ cuối. Không có khoảng trống bên trong 16.800 khóa giờ đã công bố. Daily đủ 50 mã đến 28/12, snapshot DeFi thực thu ngày 29/12. History riêng đến 27/12. Đây là ví dụ vì sao phải kiểm tuổi bản công bố ngay lúc sử dụng.

| Thứ tự | Việc cần làm | Nghiệm thu trên bản sao |
|---|---|---|
| P7 · Phát hiện | Tính tuổi từng scope từ đồng hồ UTC và as_of, tách thời điểm đánh giá Ops. Dùng [ngưỡng watchdog](../src/ops/watchdog.py) 3/30/54 giờ cho Hourly/Daily/History. Theo dõi cả trường hợp mất metric và thiếu mã dự kiến | Dừng writer có chủ đích. Sau ngưỡng, web và Copilot nêu mốc cũ dù Ops vẫn xanh. Chế độ bảo trì có thể tắt thông báo, không đổi tuổi dữ liệu |
| P8 · Bù thiếu | So lịch kỳ đã đóng với khóa thực có theo mã, sàn và ngày niêm yết. Phân biệt nến mới còn thiếu, lỗ hổng giữa chuỗi và bản sửa cũ. So mẫu với nguồn để phát hiện sửa giá không đổi khóa. Thử bù đúng khoảng có giới hạn, khóa một writer, vượt giới hạn thì báo người vận hành | Giả lập dừng 5 giờ, sửa trong và ngoài lookback 3 giờ/5 ngày, lỗi giữa ghi Bronze và watermark. Đối soát khóa, giá, checksum và watermark sau retry. Replay cũ không ghi đè giá mới. Không dùng History thay snapshot thực thu |
| P8 · Khôi phục | Dựa trên [diễn tập P5](../docs/rehearsal-p5-20261229.md), phục hồi trên máy trống cả lake, DuckDB, PostgreSQL và khi bật sự kiện thì cả claims, trạng thái consumer và vị trí đọc | Đo thời gian khôi phục và phần dữ liệu mất theo từng nguồn. Đối soát 14 view và 4 release theo hợp đồng hiện tại, thử mất broker giữa commit và ACK. Kiểm mở lại và dừng sạch cụm sau thay đổi P6 trước khi thử lịch 24–48 giờ có phê duyệt |

## Theo dõi hai cảnh báo dữ liệu

**Cập nhật 28/12.** [Daily trên dữ liệu thật](../docs/batch-runtime-20261228.md) ghi nhận 15/18.029 cặp giá lệch, vẫn thiếu 18 ngày snapshot. Đã sửa cách tính độ trễ theo giờ đóng cho Binance và OKX 1D. Trên bản sao cùng cutoff, 97 WARN của Ops trở về FRESH. Sau lần publish tại mốc 12:00 UTC, đối soát đủ 14 view Serving, 186 chuỗi FRESH và 14 chuỗi ngoài cấu hình. Bảng dưới lưu mốc kiểm Raw trước đó.

Hai cảnh báo vẫn mở theo chủ đích (`severity=warn`) để minh bạch dữ liệu — **đã đối soát bằng chứng Raw & kho pending** tại [báo cáo rà soát 27/12](../docs/reports/data-quality-warnings-review-2026-12-27.md). Không tăng ngưỡng hoặc điền dữ liệu để làm xanh kiểm thử.

| Cảnh báo | Nơi kiểm tra | Kết luận đối soát (27/12/2026) & hướng giữ tiếp |
|---|---|---|
| `15 / 17.982` cặp giá ngày Binance/OKX lệch `> 1%` (`12` METIS, `2` TRX, `1` ZK; gồm `RECENT`: METIS `26/12` `5,731%` và `24/12` `1,034%`) | `main_audit.assert_binance_okx_close_diff`, test [giá liên sàn](../dbt/tests/assert_binance_okx_close_diff.sql) | **Đã xác nhận không có lỗi mapping/UTC/ingestion:** Raw SHA-256 hai sàn khớp 100%, rollup 24 nến `1h` Binance khớp tuyệt đối `1d`, thanh khoản `METIS-USDT` trên OKX mỏng hơn `8×–15×` quanh mốc đóng `00:00 UTC`. Giữ Binance làm nguồn chính và giữ cảnh báo minh bạch. |
| `18` ngày thiếu snapshot DefiLlama thực thu (`06–11/12`, `13–23/12`, `25/12`) | `main_audit.assert_defillama_snapshot_gaps`, test [khoảng trống snapshot](../dbt/tests/assert_defillama_snapshot_gaps.sql) | **Đã kiểm kê kho Raw (`32` tệp / `5` ngày thu thực) & pending (`0` tệp chờ nhập):** không tồn tại bản thu hợp lệ cho 18 ngày đã tắt máy. Giữ `NULL`/gap, tách riêng khỏi `fact_defillama_history` 90 ngày, phòng ngừa gap mới qua [defillama_task.ps1](../scripts/defillama_task.ps1) hoặc Cloud 24/7. |

---

## 1. Hiện trạng local ngày 29/12/2026

| Thành phần | Trạng thái | Ghi chú thực tế |
|---|---|---|
| **Ingestion** ([src/ingestion/](../src/ingestion/)) | Đã triển khai & nghiệm thu | Binance `1h`/`1d`, OKX `1d`, DefiLlama bulk + [defillama_snapshot.py](../src/ingestion/defillama_snapshot.py) + lịch sử hồi cứu 90 ngày [defillama_history.py](../src/ingestion/defillama_history.py) (PR #38) + `revenue_*` âm cho L2. |
| **dbt Bronze / Silver / Gold / Ops** ([dbt/models/](../dbt/models/)) | Đã triển khai & nghiệm thu | Đủ Bronze (4), Silver (6 + SCD2), Gold (11 gồm `fact_defillama_history`), Ops (2) & Freshness 2 lớp ([kiểm theo từng DAG](../docs/batch-runtime-p2-20261229.md), giữ hai cảnh báo Daily). |
| **Airflow DAGs + Cosmos** ([infra/dags/](../infra/dags/)) | Đã kiểm chứng local | 6 DAG dùng `BudgetDockerOperator`. Hourly và Daily dùng Cosmos. History công bố riêng. Watchdog, Maintenance và Platform Check hỗ trợ vận hành. |
| **UI Serving & Preview** ([dashboard/](../dashboard/), [web/](../web/)) | Đã triển khai & merge (PR #36) | Streamlit & QuantVision React 19/FastAPI đọc trọn 15 view `serving.*` qua `crypto_quant_reader` (`:3001`) hoặc preview Parquet (`:3000`). |
| **CI Silver/Gold & Idempotency** ([tests/integration/](../tests/integration/), [scripts/check_idempotency.py](../scripts/check_idempotency.py)) | Đã bổ sung | Đủ `test_dbt_bronze.py`, `test_dbt_silver.py`, `test_dbt_gold_and_freshness.py`, `test_freshness_ops.py`, `test_serving_wap_postgres.py` và `scripts/check_idempotency.py` (2 full + 1 incremental + phát hiện tráo `invocation_id`/node). |
| **Serving Loader (WAP)** ([src/load/](../src/load/), [sql/serving/](../sql/serving/)) | Đã triển khai & vận hành local | Đủ DDL `sql/serving/`, CLI WAP `migrate`/`publish`/`rollback`/`status`, kiểm chứng cô lập PG 16 và đã publish thật vào `warehouse-laplaptech` (`daily-20261227T040000Z-d27feb7a9d23`). |
| **Bộ sơ đồ C4 & Tài liệu** ([docs/diagrams/c4-suite/](../docs/diagrams/c4-suite/README.md)) | Đã hoàn thiện (PR #39) | Đủ 6 poster C4 SVG/PNG (`01`, `02`, `02a`, `02b`, `03`, `04`) + `05-wap-sequence-and-erd.md` gắn vào `README.md`. |
| [Batch + Kafka](batch-kafka-plan.md) | P5-C cô lập, [P5-D đã đo với cả hai DAG](../docs/rehearsal-p5-20261229.md) | Kafka nhận sự kiện sau Serving khi bật outbox. Đã nghỉ luồng BTC/ETH 5 phút. |

---

## 2. Thứ tự thực hiện và phụ thuộc

Các mã S giữ nguyên để tra cứu tài liệu cũ. Q/M/H là đầu việc từng nhánh. Xem thứ tự phát hành ở [bảng phiên bản](#versions).

| Mốc dự kiến | Bàn giao | Điều kiện chuyển bước |
|---|---|---|
| S0 · Nền dữ liệu | Đối soát cùng cutoff UTC, đo dung lượng, thử restore, bắt đầu lưu phiên bản để [replay](plan.md) | Khôi phục riêng lake, state và Serving, so khóa, checksum, watermark và con trỏ. Ghi rõ khoảng nào thiếu bằng chứng lịch sử |
| S1 · Lab P6.3 | [Kafka sau Serving](../docs/kafka_streaming_design.md) | Fixture publish/rollback, replay và phục hồi khi relay gián đoạn |
| S2 · v0.0.1–v0.0.3 | [AWS](../docs/deployment.md#aws-live) | Đã triển khai. Kiểm tra phục hồi và chi phí thực tế và hoàn thành G1–G10 |
| S4 · v0.1.0 | Research Lab, báo cáo độ phủ và giá trị dự báo của từng nhân tố | Thêm bản sửa tương lai không đổi kết quả quá khứ. Chốt tập mã, thời điểm khả dụng và baseline trước khi mở tập test |
| S5 nghiên cứu · v0.2.0 | Thử dự báo 24h qua nhiều cửa sổ thời gian | Tái lập được từng lần thử và so với baseline ngoài mẫu sau phí. Kết quả yếu vẫn lưu báo cáo |
| S6 · v0.2.1 | Chạy dự báo song song để quan sát, theo dõi dữ liệu và sai số | Chỉ đưa model đạt tiêu chí đã chốt sang chạy thử. Thử quay về bản trước và tắt dự báo độc lập với dashboard |
| S3 · v0.3.0 | Copilot đọc Serving, bộ câu hỏi có đáp án chuẩn | Đạt kiểm quyền, nguồn, độ chính xác và hạn mức chi phí. Nếu chưa đạt, giữ truy vấn mẫu nội bộ |
| S7 · Trước hạn credit | Diễn tập chuyển GCP hoặc OCI | Đối soát khóa, chỉ một writer, kiểm rollback |

```mermaid
flowchart LR
    A["S0 · Phục hồi và phiên bản"] --> B["P9.0 · Hợp đồng chung"]
    C["S2 · AWS và kiểm chứng P8"] --> L["G1–G10 · Quản trị dữ liệu"] --> B
    G --> D["S3 · H0 đến H5, Copilot"]
    B --> E["S4 · Quant Research"]
    E -->|Q1 đến Q8 đạt| F["S5 · ML ngoại tuyến"]
    F -->|Đạt| G["S6 · Chạy thử và duyệt dự báo"]
    F -->|Dừng ở báo cáo| D
    D -->|Có dự báo đã duyệt| I["H6 · Giải thích dự báo"]
    G -.->|Cung cấp dự báo| I
    C --> H["S7 · Diễn tập trước hạn credit"]
    J["S1 · Kafka lab"] -.-> K["v0.4.0 · Nếu đủ nhu cầu"]
```

S3 bắt đầu sau khi có quyết định về ML. S4–S5 cần bằng chứng dữ liệu đã có tại thời điểm ra quyết định. Cloud giúp tích lũy bằng chứng từ ngày bắt đầu chạy. Các khoảng thiếu trước đó vẫn phải được công bố.

## 3. Các chặng nền tảng và việc còn mở

Các chặng 1–3 ghi lại kế hoạch và bằng chứng local. Đối chiếu [HISTORY](../HISTORY.md), trạng thái Git và CI đúng phiên bản trước khi phát hành. Các tệp test đang bổ sung trong workspace cần được kiểm lại trên commit phát hành.

### Chặng 1 · Freshness 2 lớp, Ops Models & CI Silver/Gold

**Mục tiêu:** Khóa hồi quy tự động cho Silver/Gold trên CI, phát hiện mã bị đứng ngầm (*Silent Stale*) trước khi tự động hóa, và cấp bảng thật cho màn hình **Data Quality & Operations** của QuantVision / Streamlit.

- **Phạm vi file:**
  - [dbt/dbt_project.yml](../dbt/dbt_project.yml): khai báo thư mục `ops` (`+enabled: "{{ target.name != 'smoke' }}"`, `+schema: ops`, `+materialized: table`, `+tags: [ops]`).
  - `dbt/models/bronze/sources.yml`: Layer A freshness ở mức dataset (có fallback `var('lake_root', '/data/lake')`).
  - `dbt/models/ops/`: `ops_symbol_freshness.sql`, `ops_quality_summary.sql`, `schema.yml` (theo [gold-plan.md](../docs/dbt/gold-plan.md)).
  - `dbt/tests/assert_no_stale_active_symbols.sql`: Layer B bắt mã active đứng ngầm.
  - `scripts/check_idempotency.py`: tự động hóa kiểm 2 lượt full + 1 lượt incremental khớp từng khóa/bảng (phục vụ mục A1–A3 trong [todo.md](todo.md)).
  - `tests/integration/test_dbt_silver.py`, `tests/integration/test_dbt_gold_and_freshness.py` và cập nhật [.github/workflows/ci.yml](../.github/workflows/ci.yml).
- **Tiêu chí nghiệm thu (DoD — đã hoàn tất):**
  - [x] `dbt build --target smoke` vẫn cô lập sạch (`PASS=1`).
  - [x] Fixture động chứng minh bắt được **1 mã stale ngầm** dù toàn bảng vẫn có mã mới (`test_freshness_ops.py` & `test_dbt_gold_and_freshness.py`).
  - [x] `scripts/check_idempotency.py` xác nhận `0` dòng lệch giữa 2 lượt full và kiểm soát sai số số thực (`<= 1e-9`) trên lượt incremental, đồng thời phát hiện lệch/thiếu/tráo `invocation_id`.
  - [ ] Xác nhận GitHub Actions chạy đủ Bronze, Silver, Gold, Ops và unit test trên commit chứa các fixture vừa bổ sung. Kết quả local và CI từ commit cũ được ghi riêng.

---

### Chặng 2 · PostgreSQL Serving & Write–Audit–Publish (WAP)

**Mục tiêu:** Chuyển từ đọc file DuckDB cục bộ sang công bố dữ liệu có phiên bản (`release_id`) vào PostgreSQL `serving`, đảm bảo người đọc luôn thấy trọn một phiên bản nhất quán kể cả khi lượt ghi mới gặp lỗi giữa chừng.

- **Phạm vi file:**
  - `sql/serving/`: migration DDL cho bảng dữ liệu theo `release_id`, bảng con trỏ `serving_releases`, các view phiên bản hiện hành (`serving.v_*` / `serving.pipeline_health`) và `ALTER DEFAULT PRIVILEGES` cấp `SELECT` cho `crypto_quant_reader`.
  - `src/load/`: CLI xuất Gold + Ops từ DuckDB → bảng staging PostgreSQL → kiểm đếm dòng/khóa/checksum → cập nhật `release_id` hiện hành trong **1 transaction**, chặn lượt cũ ghi đè lượt mới, hỗ trợ rollback về `release_id` trước đó.
  - Nối lớp đọc của `infra/runtime/ui.py` (đã gỡ sau v0.0.1) / [web/](../web/) sang `serving` bằng đúng credential `crypto_quant_reader` (không chạm `owner.env`, `state` hay `airflow_meta`).
- **Tiêu chí nghiệm thu (DoD — đã kiểm chứng trên PostgreSQL 16 cô lập & container E2E):**
  - [x] Giả lập lỗi giữa bảng giá và bảng `screener_score`: reader vẫn thấy trọn vẹn cả hai bảng của `release_id` cũ (`test_serving_wap_postgres.py`).
  - [x] Retry cùng `release_id` không nhân đôi khóa; gửi `release_id` cũ hơn bị từ chối (`StaleReleaseError`), đổi payload cùng `release_id` đã công bố bị chặn (`ReleaseCollisionError`).
  - [x] Test quyền chứng minh `crypto_quant_reader` đọc được toàn bộ 15 view `serving`, bị từ chối `INSERT`/`UPDATE`/`DELETE`/`CREATE` và bị từ chối đọc schema `state`.
  - [x] Rollback về release trước hoạt động chỉ qua cập nhật con trỏ (`rollback_scope`), không cần chạy lại ingestion hay dbt.

---

### Chặng 3 · Điều phối 6 Airflow DAGs trên Shared Platform

**Mục tiêu:** Bọc luồng **Ingest → Audit Bronze → dbt → WAP Publish** đã ổn định ở Chặng 1–2 thành 4 DAG mỏng chạy qua `BudgetDockerOperator` trong giới hạn `platform_memory` dùng chung với LapLapTech.

Năm DAG có lịch và một [DAG kiểm tra thủ công](../infra/dags/crypto_quant_platform_check.py). Lịch dưới đây là cấu hình UTC. Trạng thái thực tế phụ thuộc scheduler và pause từng DAG.

1. [Hourly](../infra/dags/crypto_quant_batch_hourly.py) · `5 * * * *` · Nạp nến đóng, audit, freshness, Cosmos, test, làm mới Ops rồi công bố Hourly.
2. [Daily](../infra/dags/crypto_quant_batch_daily.py) · `15 0 * * *` · Nhập snapshot chờ, nạp ngày, audit, freshness, Cosmos và test rồi công bố Daily.
3. [Watchdog](../infra/dags/crypto_quant_watchdog.py) · `30 * * * *` · Kiểm Ops và tuổi bản công bố qua reader, không sửa watermark.
4. [History](../infra/dags/crypto_quant_defillama_history.py) · `45 1 * * *` · Tải 119 ngày, kiểm 90 ngày và công bố riêng sau khi giá D−1 sẵn sàng.
5. [Maintenance](../infra/dags/crypto_quant_maintenance.py) · `0 2 * * *` · Kiểm dung lượng, sao lưu catalog và kiểm kê. Cần đối soát cả database và lake sau khi phục hồi từ S3.

- **Ràng buộc bắt buộc (theo [airflow-example.md](airflow-web/airflow-example.md) & [airflow-web/todo.md](airflow-web/todo.md)):**
  - Mọi operator dùng `BudgetDockerOperator`, `log_opts_max_size="10m"`, `log_opts_max_file="3"`, `TZ="UTC"`, `template_ext = ()`, `do_xcom_push=False`.
  - Đăng ký stage ngân sách trong `resources.json` của `airflow-platform` trước khi chạy thật; giữ `is_paused_upon_creation=True`, `catchup=False`, `max_active_runs=1`.
  - Chạy kiểm chứng theo đúng 8 bước trong [tasks/airflow-web/todo.md](airflow-web/todo.md) trước khi quyết định mở lịch.

---

### Chặng 4 · Batch + Kafka

- [x] Rút worker 5 phút khỏi hệ thống, bảo toàn lịch sử.
- [x] Thử bàn giao manifest Raw theo [kế hoạch](batch-kafka-plan.md).
- [x] Kiểm lỗi giữa các bước, watermark, tính lặp lại và tài nguyên trên cùng dữ liệu trong Docker cô lập.
- [x] Kiểm D với release thật + giả lập, dừng broker/relay, phát trùng, crash trước commit offset, rollback vô hiệu kết quả cũ, DLQ chặn riêng scope lỗi và phục hồi `replay` khi broker hoạt động lại ([kafka_streaming_design.md](../docs/kafka_streaming_design.md)).

---

<a id="hourly-publish"></a>
## Hiệu năng công bố Hourly · v0.0.6

- [x] Tái hiện với thống kê PostgreSQL chưa có ID mới. Đo số dòng đọc trong các vòng lặp bằng `EXPLAIN ANALYZE` trên fixture.
- [x] Tra order flow theo khóa đầy đủ của release đang kiểm. Giữ nguyên phép so sánh chính xác, xác nhận gap, kiểm revision và giao dịch đổi phiên bản.
- [x] [Đối chứng ở local](../docs/reports/hourly-publish.md) trên cửa sổ 233 và 336 giờ. Tách lần đầu, thêm giờ mới, sửa nến cũ, replay và rollback.
- [ ] Khi được triển khai, [nghiệm thu Airflow](../docs/operations.md#hourly-publish) theo đúng phiên bản. Đo riêng p95 task và DAG, thời gian đến lúc người đọc thấy bản mới, retry và lỗi audit. Không dùng thời gian hàm Python thay cho thời gian Airflow.

## 4. Việc vận hành & mở rộng còn mở

- [x] Đối chiếu cửa sổ AWS P8.8 gồm 3 ngày snapshot thực thu và 90 ngày hồi cứu. Theo dõi tích lũy snapshot để đủ lịch sử ML.
- [ ] Ghi kết quả 72 giờ của năm DAG theo lịch trên AWS 4 GB. Đo p95 web, đỉnh RAM, CPU và thời gian từng DAG. Platform Check vẫn là tác vụ thủ công.
- [x] **Đồng bộ [README.md](../README.md) & Bộ sơ đồ C4:** đã hoàn tất trong PR #39 (`6dfa5c5`).
- [ ] **Hoàn thiện mục 3 trong [tasks/plan.md](plan.md)** trước khi đánh giá lịch sử theo thời điểm hoặc backtest. Dành phần Copilot cho v0.3.0.
