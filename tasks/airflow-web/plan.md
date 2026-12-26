# Airflow và web phân tích 50 mã

Đề xuất ngày 24/12/2026 · [Checklist triển khai](todo.md) · [Dung lượng và dự báo](storage.md)

**Học qua code** · [Kế hoạch hoàn thiện DAG & giải thích Airflow chi tiết](dag-plan-and-guide.md) · [DAG Airflow mẫu và khung 4 file](airflow-example.md). Bắt đầu bằng ba task chỉ kiểm tra đầu vào, Bronze và danh sách node dbt. Sau đó đối chiếu với bước 2–5 trong checklist trước khi thêm quyền ghi.

**Chọn Streamlit cho bản nội bộ. Dùng Airflow để quản lý lịch, retry và run.** Người xem mở một trang web để biết dữ liệu mới tới đâu, mã nào biến động và vì sao một mã thiếu điểm. Người vận hành dùng Airflow UI để xem log và xử lý lỗi. Hai bên dùng chung mã lần chạy để đối chiếu.

## 1. Điểm xuất phát

| Đã có trong repo | Cần làm trước khi vận hành |
|---|---|
| [CLI](../../src/ingestion/cli.py) lấy nến, snapshot và ghi lake. [Cấu hình](../../config/pipeline.yaml) có lịch UTC. dbt đã có Gold. | Chốt cửa sổ chạy, chọn đúng lake, ngăn hai tiến trình cùng ghi, đối chiếu đầu ra và công bố. |
| [DAG kiểm tra](../../infra/dags/crypto_quant_platform_check.py) tạo ở trạng thái paused, `schedule=None`. Platform mới đăng ký tác vụ Crypto `check`. | Bổ sung ngân sách tác vụ nghiệp vụ và DAG riêng. Giữ nguyên DAG kiểm tra. |
| [UI](../../infra/runtime/ui.py) có [bảy trang và chế độ xem thử](../../dashboard/README.md). [SQL Serving](../../sql/serving/) đang trống. | Hoàn thiện công bố và kiểm thử reader trên PostgreSQL. Bản xem thử không chứng minh dữ liệu đã được publish. |

**Tách hai mốc nghiệm thu.** Trước tiên dùng bản sao dữ liệu để đi từ một nến BTC đến màn hình. Sau đó mới thử 50 mã, thử lỗi và xin mở lịch. Kế hoạch này không kích hoạt Docker, scheduler, Windows Task Scheduler hay DAG nào.

## 2. Luồng vận hành đề xuất

```mermaid
flowchart LR
  H[Hourly] --> I[CLI và watermark]
  D[Daily] --> I
  I --> R[Raw và Bronze]
  R --> B[dbt DuckDB]
  B --> Q{Đạt kiểm tra?}
  Q -->|Đạt| E[Gold theo phiên bản]
  E --> P[(PostgreSQL Serving)]
  Q -->|Lỗi| K[Giữ bản đang đọc]
  P --> S[Streamlit reader]
  I --> T[(State riêng)]
  T --> W[Watchdog]
  W --> O[Trạng thái đã lọc]
  O --> P
```

### Lịch chạy

Theo [thiết kế Airflow](../../docs/airflow_orchestration_design.md), tất cả DAG mới ở `infra/dags/`, tạo paused, `catchup=False`, `max_active_runs=1` và giới hạn một task hoạt động mỗi DAG. Bảng là lịch mục tiêu sau khi được phép mở.

| DAG | Cron UTC | Giờ Việt Nam | Trách nhiệm |
|---|---|---|---|
| `crypto_quant_batch_hourly` | `5 * * * *` | Phút 05 mỗi giờ | Binance 1h → audit Bronze → dbt giá, orderflow và baseline 7 ngày → kiểm tra → công bố giờ. |
| `crypto_quant_batch_daily` | `15 0 * * *` | 07:15 | Binance và OKX 1d, một snapshot DeFi hôm nay → kiểm tra đủ đầu vào giờ → dbt ngày, ngành, screener → công bố ngày. |
| `crypto_quant_watchdog` | `30 * * * *` | Phút 30 mỗi giờ | Kiểm tra run bị thiếu, trễ theo mã, snapshot và phiên bản đã công bố. Gửi cảnh báo một lần cho mỗi sự cố, ghi nhận khi phục hồi. |
| `crypto_quant_maintenance` | `0 2 * * *` | 09:00 | Đo dung lượng, kiểm tra backup, thử khôi phục trên bản sao. Nhường writer cho lượt 09:05, hoãn phần cần khóa nếu không đủ thời gian. Không tự xóa Raw. |

**Ví dụ ngày 25/12.** Lượt 07:05 VN lấy nến mở lúc 23:00 UTC ngày 24 vừa đóng. Lượt 07:15 VN xử lý ngày 24 UTC và lưu snapshot DeFi ngày 25. Screener ngày 24 chỉ dùng snapshot đã nhận chậm nhất trong ngày 24. Snapshot ngày 25 phục vụ kỳ sau. Nếu tác vụ giờ trễ, vẫn ưu tiên lưu snapshot, chờ đủ dữ liệu trước khi dựng Gold ngày. Không dùng khoảng cách 10 phút làm bằng chứng thành công.

- Chọn rõ [timetable](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) dạng khoảng thời gian. Làm tròn `data_interval_end` xuống đầu giờ/ngày UTC, lưu cutoff khi tạo lượt. Retry giữ cutoff, phiên bản danh mục và khóa lượt. Manual yêu cầu cutoff tường minh. Chỉ nạp nến đã đóng trước hoặc đúng cutoff, khoảng mở nến là `[start, end)`.
- Giữ khóa theo dataset/sàn, symbol, interval và bar_ts. Đọc lại 3 giờ hoặc 5 ngày từ watermark. Chỉ tiến mốc từng mã sau ghi Bronze thành công. Lỗi dbt không lùi watermark. Chạy lại từ Bronze cùng cửa sổ, kiểm khóa và giá trị thay vì chỉ đếm dòng.
- Daily là đầu mối chụp DeFi. Kiểm tra dữ liệu pending của script độc lập trước, nhập đúng ngày nhận và chống trùng theo nguồn, thực thể, ngày UTC. Hiện `daily` có thể chụp ngày thực dù truyền `--to` lịch sử. Cần đường chạy chỉ bù nến và tái sử dụng snapshot trước khi cho retry qua nửa đêm. Không mở thêm lịch Windows. Máy tắt trọn ngày có thể mất snapshot vĩnh viễn. Nếu cần liên tục, chuyển đúng một tác vụ chụp sang máy luôn bật.
- Retry lỗi mạng tạm thời sau khi hết retry HTTP, tối đa hai lần ở Airflow với khoảng nghỉ tăng dần. Tôn trọng Retry-After. Lỗi schema, sai lake hay quyền thì dừng ngay. Watchdog không sửa dữ liệu. Khi scheduler tắt, chính watchdog cũng dừng, nên web tính tuổi bản công bố theo đồng hồ hiện tại.

### Cách ly platform và dữ liệu

1. Theo [runbook](../../docs/docker-local.md), kiểm tra Compose đã resolve, registry, client SQL, task đang chạy và trạng thái từng DAG trước khi thay đổi. Dùng image riêng. Mount lake 50 mã `.local/phase1a/2026-12-05/lake` vào `/data/lake`, xác minh `.lake-id` và namespace `p1a50_`. Mount mặc định `.local/lake` hiện rỗng. Sai ID thì dừng trước fetch. Tạo catalog thử riêng trong container vì đường dẫn view trên Windows có thể khác Linux.
2. Airflow dùng chung với LapLapTech. Giữ `BudgetDockerOperator` và [pool](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html) `platform_memory` 4 slot × 512 MiB, parallelism 2. Đề nghị đăng ký ingest, dbt, audit, publish và ops sau đo đỉnh RAM. Bắt đầu thử ở 1 CPU, 1.024 MiB, 2 slot và dbt 1 thread như mức `check`. Đây là dự toán. Nếu thiếu RAM phải điều chỉnh registry trước khi chạy.
3. Theo dự toán platform 7.424/8.192 MiB, thêm web Crypto 384 MiB còn 384 MiB. Thêm đồng thời dashboard LapLapTech 512 MiB thành 8.320 MiB, vượt trần. Không tự tắt dịch vụ khác. Hoãn web khi thiếu ngân sách, tách Redpanda ra khỏi đợt này.
4. Giữ khóa ghi trong [batch runner](../../src/ingestion/batch_runner.py). `max_active_runs` chỉ giới hạn một DAG. Trước khi tách các bước thành task, thử hai DAG và CLI cùng tranh một lake. Ưu tiên một task ghi xuyên suốt vùng cần độc quyền hoặc đọc đầu vào bất biến theo run. Nếu chia task trên dữ liệu đang thay đổi, cần quyền giữ lượt theo lake với mã phiên được kiểm lại trước ghi và publish. Không giữ lại khóa session qua hai container hoặc khóa lồng cùng tài nguyên.
5. Theo [yêu cầu](../../docs/requirements.md), thử Cosmos đọc manifest đóng gói từ đúng bản dbt cho daily. Kiểm từng task đi qua giới hạn platform, một writer DuckDB và artifact riêng. Nếu không đạt, giữ thử nghiệm `dbt build` trong container có ngân sách, ghi rõ Cosmos chưa nghiệm thu. Không thay pool chung bằng pool riêng để né giới hạn.

## 3. Từ Gold tới dữ liệu được phép hiển thị

- Theo [thiết kế dbt](../../docs/dbt_medallion_design.md), dựng seed, snapshot và tổ tiên cần thiết lần đầu. So danh sách từ `dbt ls` với graph thực, bao gồm Bronze, dim_asset, tests và phụ thuộc chéo. Daily cần dữ liệu `feature_orderflow_1h` trong 7 ngày kết thúc tại ngày tính. Chạy riêng tag daily chưa chứng minh đủ đầu vào.
- Đối chiếu theo phiên bản danh mục, trạng thái niêm yết, khóa, mốc thời gian, giá trị và nguồn. Ngưỡng 90% trong config là điều kiện vận hành. Không tự công bố chỉ vì 45/50 mã qua. Chặn trùng khóa, thiếu mã không giải thích được, sai ngày, lỗi test và dữ liệu tương lai. Giữ cảnh báo chênh giá trên 1%, DeFi thiếu hoặc quá hạn và lý do PARTIAL. Không thay NULL bằng 0.
- Mỗi lượt tạo `release_id` riêng cho giờ hoặc ngày. Lưu Gold bất biến theo release, ghi staging PostgreSQL và so số dòng, tập khóa, tổng kiểm tra với Gold. Trong một transaction PostgreSQL cập nhật phiên bản hiện hành sau khi kiểm đạt và chặn lượt cũ ghi đè lượt mới. Bản ngày ghi lại phiên bản giờ đã dùng. Không giả định file và PostgreSQL commit cùng nhau.
- Web đọc một release cố định mỗi lần tải. Lỗi giữa export và commit giữ bản cũ, retry cùng release không nhân đôi. Rollback bằng cách trỏ về bản đã kiểm trước đó. Ghi lịch sử run và lỗi đã lọc độc lập với công bố để web vẫn báo lỗi khi bản mới thất bại. Không truy cập `airflow_meta` từ web.
- Tái dùng [12 việc sau PR #30](../todo.md). A là điều kiện tin cậy artifact và kết quả rebuild. B cần hoàn thành trước khi mở beta/alpha. C cần hoàn thành trước khi quảng bá replay đúng thời điểm hoặc backtest. Có thể thử giao diện mô tả bằng fixture trước khi xong B và C.

## 4. Streamlit hay Next.js?

| Tiêu chí | Streamlit | Next.js |
|---|---|---|
| Đầu vào hiện tại | Đã có Python, reader, profile UI và cổng 8502 | Cần runtime Node, build và lớp đọc dữ liệu phía server |
| Tương tác chính | Hợp bảng lọc 50 mã, chart, chi tiết và chất lượng | Hợp trải nghiệm công khai, điều hướng sâu, bố cục và thao tác tùy biến |
| Vận hành | Tận dụng image và kiểm thử Python | Bổ sung deploy, kiểm thử trình duyệt, xác thực và ngân sách dịch vụ |
| Quyết định | **MVP nội bộ** | Xét lại khi cần public, nhiều nhóm quyền hoặc UX vượt giới hạn MVP |

Giữ hợp đồng Serving ổn định để chuyển giao diện mà không sửa ingestion. Nếu chuyển, dùng [Server Components](https://nextjs.org/docs/app/getting-started/server-and-client-components) cho truy vấn phía máy chủ. Chưa cần dựng song song hai web hoặc thêm API riêng.

| Trang | Nguồn Gold dự kiến qua Serving | Người dùng thấy gì |
|---|---|---|
| Thị trường và ngành | `fact_price_1h`, `fact_price_daily`, `feature_orderflow_1h`, `insight_sector` | Lọc mã, ngành, khoảng thời gian. Đường giá, lợi suất 7/30 ngày, khối lượng kèm đơn vị và mốc UTC. |
| Screener | `screener_score`, `fact_protocol_fundamental` | Lọc RANKED/PARTIAL, điểm, ngày snapshot, tuổi và lý do thiếu. Không gắn nhãn xếp hạng đủ dữ liệu cho mã PARTIAL. |
| Chất lượng | View Serving tổng hợp audit, trạng thái và phiên bản | Độ phủ, gap, độ lệch hai sàn, lần chạy và lần publish cuối, dung lượng theo ngày. Hiển thị cả khi chưa có release. |

Chỉ dùng `crypto_quant_reader` với SELECT trên Serving và kiểm cả quyền mặc định sau migration. UI không nhận owner.env, khóa Docker, quyền trigger hay sửa watermark. Tái dùng `infra/runtime/ui.py` và `127.0.0.1:8502`. Nếu chuyển sang `dashboard/` phải cập nhật Dockerfile và .dockerignore. Truy vấn tham số hóa, giới hạn khoảng xem, [cache](https://docs.streamlit.io/develop/concepts/architecture/caching) theo release và bộ lọc, TTL dự kiến 60 giây. Kiểm thử bằng [AppTest](https://docs.streamlit.io/develop/api-reference/app-testing/st.testing.v1.apptest) cùng truy vấn PostgreSQL cô lập. Radar 5 phút để sau khi có nguồn thật.

## 5. Thứ tự và tiêu chí mở lịch

Ước **8–12 ngày công** cho một người, chưa gồm xử lý tồn đọng A/B/C, thời gian chờ phê duyệt hay 7 ngày quan sát. Theo [checklist](todo.md), lần lượt làm nền tảng và dữ liệu thử (1–2 ngày), luồng giờ đến web (3–4), ngày và screener (2–3), giám sát và diễn tập (2–3).

Mục tiêu p95 từ khi bắt đầu xử lý đến publish dưới 30 giây cho giờ và 5 phút cho ngày ở lượt bình thường. Đo riêng thời gian đợi pool, lượt kéo bù và truy vấn web (mục tiêu dưới 2 giây). Cảnh báo mất lượt trong vòng 2 giờ, độc lập với ngưỡng nến trễ 3 giờ. Báo số mẫu cùng p95, không kết luận từ một lượt.

Chỉ sau khi được phép mới thử trên platform có lịch, theo dõi tác động lên LapLapTech và quyền reader. Nếu có lỗi, pause đúng DAG Crypto liên quan, đợi writer kết thúc, phục hồi con trỏ Serving và đối chiếu watermark. Giữ nguyên trạng thái dự án khác. Nếu máy thường tắt hoặc không đủ RAM, duy trì chạy thủ công và ưu tiên phương án chụp DeFi trên máy luôn bật.
