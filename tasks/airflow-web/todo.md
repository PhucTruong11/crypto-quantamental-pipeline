# Checklist Airflow và web

Theo [kế hoạch](plan.md). Tất cả là việc dự kiến tại thời điểm lập checklist. Dùng fixture và môi trường cô lập cho tới khi được phép thử trên platform chung. Giữ riêng [checklist sau PR #30](../todo.md).

> **Đồng bộ hiện trạng (28/12/2026 · History tách khỏi Daily):** Các hạng mục cài đặt cốt lõi của mục 1–7 (6 DAG `crypto_quant_*`, Cosmos Hourly/Daily, Serving WAP 15 view, QuantVision & Streamlit reader, Watchdog `--check-serving`, Maintenance SHA-256) đã triển khai và kiểm chứng local (xem [HISTORY.md](../../HISTORY.md)). Hạng mục còn mở ở mục 8 (chạy tự động 24–48h đo SLA/p95, diễn tập khôi phục cả DB + lake và quyết định mở lịch) được theo dõi tiếp theo [roadmap P0–P2](../roadmap.md).

## 1. Khớp lake, quyền và tài nguyên

Phụ thuộc: không có. Phạm vi vừa · `infra/dags/`, `infra/platform.overlay.yaml`, registry platform và test cấu hình.

- [ ] Xác định chính xác lake, namespace, catalog, image và mount. Từ chối lake rỗng, sai ID hoặc reader bị đưa vào đường ghi. Giữ DAG check paused và không có lịch.
- [ ] Chốt RAM, CPU và slot từng stage sau đo thử. Giải quyết yêu cầu pool `dbt_duckdb` trong FR-ORC-02 với giới hạn `platform_memory` trước khi dùng Cosmos.
- [ ] Kiểm bằng Compose config đã che thông tin nhạy cảm, import DAG trong image đúng phiên bản và chạy `python -m pytest -q tests/unit/test_db_identity.py` cùng test mới cho mount sai.

## 2. Mô phỏng một lượt giờ lặp lại được

Phụ thuộc: 1. Phạm vi vừa · `src/ingestion/cli.py`, `batch_runner.py`, DAG hourly và `tests/integration/`.

- [ ] Cố định cutoff UTC và phiên bản universe. Thử BTC, sau đó 50 mã. Nến đang mở bị loại, nến đến muộn được cập nhật qua lookback.
- [ ] Chèn lỗi trước khi ghi Bronze và sau ghi trước commit. Giữ watermark hợp lệ, retry không trùng khóa. Chạy cạnh CLI và daily chỉ một writer được vào.
- [ ] Chạy `python -m pytest -q tests/integration/test_phase1a_pipeline.py` cùng fixture mới. So tập khóa và giá trị hai lượt với đối chứng, kiểm nến qua 00:00 UTC.

**Điểm dừng 1** · Không chuyển sang công bố nếu đọc nhầm lake, trùng khóa hoặc chưa chặn hai writer.

## 3. Đưa một bản Gold giờ tới web

Phụ thuộc: 2 và bằng chứng A trước nghiệm thu dữ liệu thật. Phạm vi lớn · `dbt/`, `sql/serving/`, runtime publish, `infra/runtime/ui.py` và test PostgreSQL.

- [ ] Bootstrap đủ upstream. Dùng một task dbt cho giờ. Đối chiếu `dbt ls`, artifact từng invocation, khóa giá, orderflow và trạng thái baseline 168 nến.
- [ ] Tạo release giờ và quyền SELECT cho reader. Hiển thị giá BTC cùng thời điểm nến và thời điểm công bố. Không cấp quyền đọc state hay ghi Serving.
- [ ] Thử trên bản sao bằng `dbt build` và `python -m pytest -q tests/test_dbt_smoke.py` cùng test publish. Làm hỏng staging, ngắt trước commit, retry và thử publish lượt cũ. Màn hình chỉ thấy trọn một bản. Thử quay về release trước.

## 4. Bảo toàn snapshot và liên kết lượt ngày

Phụ thuộc: 2. Phạm vi vừa · `src/ingestion/defillama_snapshot.py`, CLI, DAG daily và test fixture.

- [ ] Chỉ một nơi chụp snapshot mỗi ngày. Thử có pending, không có pending, retry sau nửa đêm và bù nhiều ngày nến. Không gắn dữ liệu hôm nay cho ngày lịch sử.
- [ ] Nếu hourly bị trễ, vẫn giữ snapshot, tạm chặn công bố ngày đến khi đủ cửa sổ giờ. Có timeout và thông báo lý do.
- [ ] Đối chiếu manifest, thời điểm nhận, ngày snapshot và khóa Bronze sau hai lần chạy. Xác minh ngày thiếu vẫn là gap và watermark nến không đổi khi chỉ nhập snapshot.

## 5. Công bố ngành và screener

Phụ thuộc: 3, 4. Phạm vi lớn · DAG daily, `dbt/models/gold/`, `sql/serving/` và test tích hợp.

- [ ] Kiểm graph Cosmos từ manifest đúng phiên bản. Retry riêng model lỗi và chạy lại downstream cùng test. Không có task bỏ qua budget hoặc ghi DuckDB song song.
- [ ] So khóa theo ngày, mã và ngành với đối chứng trên bản sao. Fixture gồm chênh giá trên 1%, thiếu ngày DeFi, NULL, số 0 và snapshot tương lai. So cả trạng thái và điểm, không ép đủ 50 RANKED.
- [ ] Chạy `dbt test --select test_type:unit` và build graph ngày cô lập. Đối chiếu với checklist B trước khi hiển thị beta/alpha. Chỉ công bố khả năng replay lịch sử sau C.

**Điểm dừng 2** · Khi dữ liệu không đạt, web vẫn đọc được phiên bản trước và thấy lý do bản mới bị chặn.

## 6. Hoàn thiện ba trang Streamlit

Phụ thuộc: 3, 5. Phạm vi vừa · `infra/runtime/ui.py`, `infra/runtime/db.py`, view Serving và test UI.

- [ ] Lọc mã, ngành và thời gian. Mỗi trang hiển thị release, độ mới, đơn vị và lý do thiếu. Có trạng thái rỗng, mất kết nối, dữ liệu cũ và không có mã đủ điểm.
- [ ] Dùng AppTest trên fixture. Đổi release khi cache còn hạn, thử hai bộ lọc và kiểm reader bị từ chối INSERT cũng như SELECT ngoài Serving. Không lộ chuỗi kết nối khi lỗi.
- [ ] Build image thử, xem trang ở chiều rộng 360 và 1.440 px, kiểm biểu đồ và bảng. Đo p95 truy vấn dưới 2 giây với cache lạnh và ghi số mẫu.

## 7. Giám sát và thử khôi phục

Phụ thuộc: 3, 4. Phạm vi vừa · DAG watchdog, maintenance, view sức khỏe và test vận hành.

- [ ] Mô phỏng mất một lượt, mất nguồn, dbt lỗi và scheduler tắt. Watchdog phát hiện mất lượt trong dưới 2 giờ khi còn chạy. Web vẫn báo tuổi dữ liệu khi watchdog dừng. Không gửi lặp cùng sự cố.
- [ ] Khôi phục bản sao vào đích trống, kiểm checksum, tập khóa, watermark và release. Không ghi vào lake đang dùng. Thử đụng lịch hourly và xác nhận maintenance nhường writer.
- [ ] Ghi số byte, file, lượt, retry và dung lượng trống mỗi ngày. So [hai dự báo](storage.md) với 7 ngày chạy đủ lịch khi có dữ liệu. Chỉ thử giảm bản danh mục trên bản sao có ca hủy niêm yết, tái niêm yết và replay.

## 8. Diễn tập và quyết định mở lịch

Phụ thuộc: 6, 7. Phạm vi nhỏ · runbook và biên bản nghiệm thu.

- [ ] Chạy `python -m pytest -q`, build runtime và kiểm import DAG cô lập. Ghi p95 giờ, ngày, thời gian chờ pool, RAM đỉnh, số mẫu và sai khác so với CLI.
- [ ] Trước thử nghiệm chung phải có phạm vi được duyệt. Chụp trạng thái scheduler, registry, DAG, task và client SQL của cả hai dự án. Nếu chưa được phép, dừng ở môi trường thử.
- [ ] Khi được phép, thử một lượt giờ rồi một lượt ngày có giới hạn. Đối chiếu nguồn → lake → Gold → Serving → UI và so trạng thái dự án khác trước/sau. Thử rollback. Chỉ bật lịch theo quyết định riêng sau nghiệm thu.

**Điểm dừng cuối** · Không mở lịch nếu thiếu ngân sách, sai quyền, chưa khôi phục được hoặc có ảnh hưởng tới LapLapTech.
