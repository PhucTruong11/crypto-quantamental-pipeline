# Kiểm chứng batch trên Docker ngày 28/12/2026

[Kiến trúc](architecture.md) · [Cách chạy](docker-local.md#chạy-hai-batch-khi-scheduler-tắt) · [Nguồn và watermark](ingestion_design.md) · [Quy tắc freshness](dbt_medallion_design.md#hai-lớp-kiểm-tra-độ-mới)

## Từ API đến màn hình

1. **Trước khi ghi** — kiểm tra Compose, ngân sách tài nguyên, import DAG, hàng đợi, client SQL và writer. Sáu DAG Crypto và một DAG LapLapTech đang pause. Scheduler dùng chung tắt. Năm dịch vụ đang chạy gồm API và DAG processor của Airflow, hai PostgreSQL và web Serving.
2. **Hourly** — chạy `crypto_quant_batch_hourly` bằng `airflow dags test` trong container CLI tạm. H = 10:00 UTC ngày 28/12. Watermark ban đầu là 04:00. Với lookback 3 giờ, đọc từ 01:00 đến trước H. Kiểm tra 52 phản hồi Raw. Làm mới metadata 200 nến và thêm 250 khóa mới (05:00–09:00, 50 mã). Bronze có 110.900 nến giờ.
3. **Sau Hourly** — kiểm tra Bronze, freshness nguồn, 9 node Cosmos, 107 test và bước làm mới Ops trước khi công bố. Reader thấy 250 khóa mới, giờ cuối 09:00 và 50 mã READY đủ 168 giờ. Daily cũ vẫn trỏ đến bản giờ 05:00 cho tới khi Daily mới thành công.
4. **Daily** — chạy `crypto_quant_batch_daily` sau đối soát Hourly. D = 00:00 UTC ngày 28/12, `as_of_utc` = H. Kiểm snapshot chờ, dùng lại snapshot ngày 28/12 đã thu. Đọc giá từ 22/12 đến hết 27/12, xác minh 110 phản hồi. 50 mã Binance và 47 mã OKX hoàn tất, ba mã không cấu hình OKX. Chỉ làm mới metadata của 300 và 282 dòng tương ứng. Không có nến ngày mới vào giữa ngày UTC.
5. **Xuất bản** — Cosmos chạy trên DuckDB với khóa ghi từng lệnh và cache phân tách theo nhóm. Publisher đọc DuckDB, kiểm bản ứng viên và đổi con trỏ PostgreSQL theo scope. Kiểm tra lại bằng `crypto_quant_reader`. Web đọc Serving qua FastAPI với cache 60 giây. Ngày giá trên tiêu đề có thể giữ nguyên trong khi Radar đã có giờ mới.

## Hiệu năng

**Hai lượt nối tiếp hoàn tất. RAM máy Windows có lúc xuống thấp trong Hourly.** Tránh chạy song song hoặc hạ giới hạn container dựa trên một mẫu. Đo lại khi chụp DeFi mới, có truy vấn web đồng thời và có tải History trước khi chọn cấu hình vận hành liên tục.

| Chỉ số ngày 28/12/2026 | Hourly | Daily |
|---|---:|---:|
| Thời gian từ đầu task đầu đến hết publish | 130,9 s | 225,4 s |
| Cửa sổ đo gồm khởi tạo và kết thúc CLI | 153,4 s | 241,3 s |
| Task hoàn tất | 15/15 | 29/29 |
| CPU toàn Windows trung bình / p95 / đỉnh | 29,6 / 51,6 / 82,0% | 21,4 / 34,2 / 42,5% |
| RAM Windows khả dụng đầu / thấp nhất / cuối (MiB) | 979 / 572 / 2.162 | 2.259 / 2.003 / 2.391 |
| Mẫu dưới 1 GiB khả dụng | 31 / 154 | 0 / 242 |
| Đỉnh tổng 7 container cùng thời điểm (MiB) | 1.588,0 | 1.648,5 |
| Đỉnh container CLI Airflow (MiB) | 470,9 | 465,1 |
| Đỉnh một container nghiệp vụ (MiB) | 164,0 | 223,9 |
| Task có đỉnh RAM quan sát được | feature_orderflow_1h | dbt_daily_tests |
| CPU cộng dồn quan sát được của các task (giây CPU) | 82,6 | 118,3 |
| CPU cộng dồn quan sát được của CLI (giây CPU) | 53,0 | 52,5 |

**Cách đo.** Airflow 3.3.2, Cosmos 1.15.1, dbt 1.12.6, adapter DuckDB 1.11.0. Runtime `crypto-quant-runtime:local-v1`, ngân sách mỗi task 1 CPU và 1.024 MiB. Lấy mẫu máy Windows khoảng mỗi giây bằng psutil, bỏ mẫu CPU khởi tạo. CPU máy gồm ứng dụng khác. RAM khả dụng là bộ nhớ Windows có thể cấp, chịu ảnh hưởng bởi WSL và cache. Khi kết thúc còn một bridge dbt Power User.

Docker Engine trả về RAM sử dụng trừ `inactive_file`. Đỉnh tổng chỉ lấy thời điểm thấy đủ năm dịch vụ nền, CLI và task. Có 104 mẫu đủ cho Hourly và 204 cho Daily. Đầu Hourly thiếu một số mẫu đồng thời. Các đỉnh là mức cao nhất quan sát được, có thể bỏ qua xung ngắn. Với CPU, lấy bộ đếm lớn nhất của từng container trước khi bị dọn rồi cộng theo nhóm, nên có thể thiếu phần cuối. Hai đỉnh riêng không được cộng với nhau. Không ghi nhận lỗi OOM trong log DAG và phần sự kiện Docker còn lưu. Lịch sử sự kiện Docker chỉ còn một phần của cửa sổ đo.

**Điểm cần tối ưu.** Riêng ingest Hourly mất 31,4 giây, audit mất 20,3 giây, freshness mất 10,3 giây. Daily dành 65 giây cho 364 kiểm thử. [Mục tiêu hiệu năng](requirements.md) đặt p95 Hourly dưới 30 giây và Daily dưới 5 phút. Hourly vượt mốc trong lần này. Daily dưới 5 phút với snapshot có sẵn. Mỗi DAG mới được đo một lần ở cấu hình này, chưa có p95 thời gian DAG. Nên đo riêng thời gian gọi API và audit trước khi đổi số task hoặc giới hạn CPU. Giữ khóa, đối soát và kiểm thử.

## Kiểm tra sau công bố

| Scope | Release hiện hành sau hai lượt |
|---|---|
| Hourly | `hourly-20261228T100000Z-a9faff3c72e6` |
| Daily | `daily-20261228T100000Z-07f7e707753d` |
| Ops | `ops-20261228T100000Z-9238806ea3e8` |
| History giữ nguyên | `history-20261228T000000Z-c707cb168fd7` |

Bốn scope đều PUBLISHED. Daily trỏ đúng ID Hourly trên. Cả 14 view nghiệp vụ đều có số dòng bằng `row_counts` và số khóa phân biệt. Đã so hai chiều mã/giờ giữa giá giờ và order flow, mã/ngày giữa giá ngày và technical. Không có khóa lệch. Kiểm biên thời gian đóng, quan hệ OHLC và volume trên hai view giá không thấy vi phạm.

| Dữ liệu | Phạm vi xác nhận |
|---|---|
| Giá ngày | 19.400 nến từ 05/12/2025 đến 27/12/2026. Ngày cuối có 50 mã Binance và 47 mã đối chiếu OKX. |
| Giá giờ | Serving có 16.800 nến từ 10:00 ngày 14/12 đến 09:00 ngày 28/12. Web lấy 8.400 khóa trong 168 giờ cuối. |
| DeFi | 300 dòng snapshot thuộc sáu ngày thu thực. History riêng có 4.500 khóa của 50 mã trong 90 ngày từ 29/09 đến hết 27/12. |
| Xếp hạng | 30 mã đủ tiêu chí, 20 mã một phần, không có mã stale về fundamental. |
| FastAPI | Trang gốc, `/api/health` và `/api/dashboard` trên cổng 3001 trả HTTP 200. Web dùng Serving, 200 dòng Ops khớp mốc publish 10:57:12 UTC, 50 mã Radar sẵn sàng. |

**Đọc cảnh báo theo lớp**

- Freshness nguồn đạt 1/1 ở Hourly và 4/4 ở Daily. Theo mã, Ops đánh giá lúc 10:00 UTC và báo HEALTHY. Có 89 FRESH (50 giờ, 39 DeFi), 97 WARN, 0 STALE, 14 NOT_CONFIGURED (3 OKX, 11 DeFi). 97 chuỗi ngày đã có nến cuối 27/12. Từ 00:00 ngày 27/12 đến H là 34 giờ, vượt ngưỡng 30 giờ tính từ lúc mở nhưng còn dưới 48 giờ. Nến mới nhất chỉ vừa đóng được 10 giờ. Xem lại định nghĩa cảnh báo theo kỳ đóng trước khi cân nhắc sửa ngưỡng.
- Test Hourly đạt 107/107. Daily đạt 362/364, hai WARN và không có lỗi. Có 15/18.029 cặp giá lệch trên 1%, trong đó hai trường hợp gần nhất là METIS ngày 24 và 26/12. Ba khoảng trống snapshot chứa tổng cộng 18 ngày (06–11, 13–23 và 25/12). Giữ khoảng trống, không lấy History thay thế. Xem [đối soát cũ](reports/data-quality-warnings-review-2026-12-27.md).
- Khi parse, Cosmos cảnh báo không đọc được seed tại `/app/dbt/seeds/dim_asset_universe.csv` để tính checksum trong môi trường Airflow. Cả hai task seed trong runtime đã hoàn tất. Không kết luận checksum seed đã được xác minh ở bước parse.

Sau chạy, không còn task hay run chờ hoặc chạy, scheduler tắt, bảy DAG vẫn pause và năm container nền healthy. Không kích hoạt History, Watchdog, Maintenance, Kafka hay LapLapTech. Không thử failover, tải liên tục, Streamlit hay độ trễ mạng của một lần thu snapshot mới.

## Kiểm tra bản sửa trên bản sao sau hai lượt thật

Cùng cutoff 10:00 UTC ngày 28/12/2026. Sao chép riêng 875 file Bronze, cache kiểm toán và catalog Gold. Container không nối mạng, giới hạn 1 CPU, 1.024 MiB RAM. Mỗi phép đo chạy xen kẽ A–B–B–A–A–B, ba mẫu mỗi cách, lấy trung vị. Thời gian tính từ khi gọi CLI đến lúc thoát trong container đã khởi động. CPU cộng thời gian user và system của tiến trình con. Không đo thời gian gọi API hay toàn DAG trong phép thử này.

| Bước | Đối chứng | Bản sửa | Giảm thời gian | CPU trước → sau |
|---|---:|---:|---:|---:|
| Audit Bronze · đọc lại từng dòng → kiểm SHA-256 từng file, tối đa 4 lượt đọc đồng thời | 14,94 s | 3,39 s | 77,3% | 9,23 → 1,46 s |
| Làm mới Ops · target rỗng → dùng cache phân tích từ bài test Hourly | 7,82 s | 4,71 s | 39,8% | 7,04 → 4,12 s |

- Kết quả audit khớp cả bốn dataset, gồm 148.629 dòng, số dòng từng mã, khóa trùng, phân vùng sai và SHA-256 nghiệp vụ. Writer vẫn kiểm dữ liệu trước khi ghi watermark. Daily vẫn kiểm toàn bộ từng dòng. Hourly bỏ một yêu cầu metadata OKX khi nạp mới.
- Cả sáu lượt dựng Ops đều đạt 34/34 kiểm thử. So với Gold trước sửa, 200 khóa và mốc thời gian khớp. Đúng 50 chuỗi Binance và 47 chuỗi OKX 1D giảm từ 34 xuống 10 giờ theo mốc đóng. Tổng mới là 186 FRESH, 0 WARN, 0 STALE và 14 NOT_CONFIGURED.
- Độ mới theo thời gian nạp đạt 4/4. Test Hourly đạt 107/107. Daily đạt 362/364, hai cảnh báo cũ về 15 cặp giá và ba khoảng trống snapshot vẫn hiện. Đây là phép thử trên bản sao, không cập nhật Serving thật.
- Parser Cosmos thử nghiệm nhận seed ở chế độ chỉ đọc, hết hai cảnh báo checksum. Manifest dbt 1.12.6 giữ nguyên 393 node và 433 cạnh trong `parent_map`. Để áp dụng cho container có sẵn, xem [runbook](docker-local.md#checksum-seed-khi-cosmos-nạp-dag).

## Chạy thật sau tối ưu · 12:00 UTC ngày 28/12/2026

Đã tạo lại riêng Airflow API server và DAG processor. Cả hai gắn seed CSV chỉ đọc. Parser kiểm đúng 15 task và 18 cạnh Hourly, 29 task và 48 cạnh Daily. Dùng runtime local `d05fe64da598`, manifest `1e3507807788`. Scheduler tắt, hai DAG chạy nối tiếp bằng CLI. Giữ batch trực tiếp và không chạy History.

**So với mốc 10:00 UTC cùng ngày** · Thời gian DAG đo từ task đầu đến hết publish. RAM tính theo MiB. CPU Windows gồm các ứng dụng khác. CPU task là số giây CPU cộng dồn quan sát được, tách khỏi CLI.

| Chỉ số | Hourly trước | Hourly sau | Daily trước | Daily sau |
|---|---:|---:|---:|---:|
| Từ task đầu đến hết publish (s) | 130,9 | 102,0 | 225,4 | 221,8 |
| Cửa sổ đo cả CLI (s) | 153,4 | 118,3 | 241,3 | 237,3 |
| CPU Windows trung bình / p95 / đỉnh (%) | 29,6 / 51,6 / 82,0 | 21,5 / 37,6 / 47,9 | 21,4 / 34,2 / 42,5 | 20,3 / 32,5 / 42,1 |
| RAM Windows khả dụng thấp nhất | 572 | 2.296 | 2.003 | 2.161 |
| Đỉnh tổng 7 container cùng thời điểm | 1.588,0 | 1.530,9 | 1.648,5 | 1.568,9 |
| Đỉnh CLI Airflow | 470,9 | 466,8 | 465,1 | 464,8 |
| Đỉnh một task nghiệp vụ | 164,0 | 195,1 | 223,9 | 222,4 |
| CPU task (s) | 82,6 | 60,6 | 118,3 | 115,6 |
| CPU CLI (s) | 53,0 | 41,8 | 52,5 | 50,9 |

Hourly giảm 22,1%. Ingest từ 31,4 xuống 24,6 giây, audit từ 20,3 xuống 4,0 giây và refresh Ops từ 8,0 xuống 6,6 giây. Đỉnh riêng của `feature_orderflow_1h` tăng 31,1 MiB. Daily giảm 1,6%, riêng 364 test mất 64,7 giây. Chưa đạt mục tiêu 30 giây cho Hourly.

**Giới hạn** · Mỗi mốc có một lần chạy. Hourly trước phải bù 5 giờ, sau bù 2 giờ. Cả hai lượt Daily đã có snapshot cùng ngày. Các chênh lệch còn phụ thuộc mạng, cache và tải Windows. Không suy ra p95 toàn DAG hoặc mức tiết kiệm chỉ do sửa code. Đối chứng cùng đầu vào nằm ở phần trên.

Lần sau có 118 và 238 mẫu máy, khoảng cách lớn nhất 2 giây do mất vài mẫu. Luồng đo Docker bổ sung ghi nhận đủ 7 container đồng thời ở 86 và 198 mẫu tương ứng. Các đỉnh có thể bỏ sót xung ngắn. Không thấy OOM trong log và phần sự kiện còn lưu. Cuối lượt, năm dịch vụ nền healthy, không restart, không lỗi import hay checksum seed, không task hoặc run đang hoạt động. Scheduler tắt và cả bảy DAG vẫn pause.

**Đối soát dữ liệu và Serving**

- Hourly hoàn tất 15/15 task và 107/107 test. 51 phản hồi Raw khớp checksum. Thêm 100 khóa lúc 10:00 và 11:00 UTC cho 50 mã, cập nhật metadata của 200 dòng. Bronze đạt 111.000 nến giờ. Serving giữ 16.800 khóa theo cửa sổ 14 ngày, 50 mã READY đủ 168 giờ.
- Daily hoàn tất 29/29 task. Đã kiểm 110 phản hồi, cập nhật metadata 300 dòng Binance và 282 dòng OKX. Hash nghiệp vụ của hai nguồn ngày và DeFi giữ nguyên. Giá ngày đến 27/12, dùng lại snapshot 28/12. 362 test đạt, 2 cảnh báo cũ về 15 cặp giá lệch và 3 khoảng trống gồm 18 ngày thiếu snapshot.
- Reader xác nhận 14 view khớp số dòng và số khóa phân biệt. Không lệch khóa giữa giá và order flow giờ hoặc giữa giá và technical ngày. Freshness nguồn đạt 4/4. Ops HEALTHY, 186 FRESH, 0 WARN, 0 STALE và 14 NOT_CONFIGURED. Không có watermark lệch trong các chuỗi đã cấu hình.
- `daily-20261228T120000Z-a5f9ed722ea3` tham chiếu `hourly-20261228T120000Z-d07c9cc4a82e`. Ops cuối lượt là `ops-20261228T120000Z-78c61a83c1c6`. History giữ nguyên. Cả bốn scope PUBLISHED.
- Dashboard cổng 3001 đọc Serving. Trang gốc và hai API trả HTTP 200. Cả 200 dòng Ops khớp mốc publish 12:19:43 UTC. Radar có 8.400 khóa không trùng, không thiếu, đến 11:00 UTC.
- Bằng chứng cục bộ gồm `.local/bench-1228/live12-*.log`, các mẫu `.jsonl`, `live12.extra` và hai báo cáo ingestion `20261228T121356-80ca5c9ae0`, `20261228T121609-fd133490f1`.

## Đối chứng P5 trên đích cô lập

Phép đo riêng ngày 28/12 dùng cùng archive cho hai đường đi. Mỗi giá trị là trung vị ba lần replay từ Raw đến Bronze trên đích trống. Worker giới hạn 1 CPU và 1.024 MiB. Broker Redpanda giới hạn 1 CPU và 768 MiB. PostgreSQL thử có 0,5 CPU và 320 MiB. Không tính API, dbt, publish hay scheduler.

| Cửa sổ | Đường ghi | Giây | RAM đỉnh worker (MiB RSS) | CPU worker (giây) | RAM broker sau lượt (MiB) |
|---|---|---:|---:|---:|---:|
| 1H · 200 nến | Trực tiếp | 2,748 | 157,5 | 1,515 | — |
| 1H | P5 | 3,061 | 164,6 | 1,517 | 173,36 |
| 1D · 300 Binance, 282 OKX, 50 snapshot | Trực tiếp | 4,556 | 260,7 | 2,554 | — |
| 1D | P5 | 5,447 | 267,5 | 2,558 | 173,16 |

Với P5, cộng CPU worker và phần CPU broker ước tính của từng lượt rồi lấy trung vị được 1,738 và 2,984 giây CPU. Đây là giá trị hiển thị trên [trang Vận hành](../web/README.md#hệ-thống). Đối soát sáu cặp replay khớp theo khóa, giá trị và watermark. [P5](../tasks/batch-kafka-plan.md) tăng thời gian ở cả hai mẫu, vẫn tách khỏi hai DAG thật. Không cộng RSS đỉnh worker và RAM cuối lượt của broker.

## Bằng chứng trên máy thực hiện

- `.local/bench-1228/live10-{hourly,daily}.log`, hai tệp `.jsonl` tương ứng và `live10.extra` lưu log và mẫu đo. Không đưa log thô vào Git.
- Hai report trong `.local/phase1a/2026-12-05/lake/reports/` lần lượt có ID `20261228T105049-e05d0603c8` và `20261228T105335-f8fa29f09f`. Audit theo receipt tái dùng 782 rồi 863 phân vùng, quét 93 rồi 12 phân vùng. Không phát hiện trùng khóa hay sai phân vùng trên bốn dataset Bronze.
- Đối chứng riêng nằm tại `.local/p5/docker-results.md` và `.local/p5/work/docker-pairs.json`. Các ảnh chụp kiến trúc cũ có thể còn worker 5 phút. Radar hiện đọc dữ liệu giờ.
