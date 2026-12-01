# Kế hoạch Phase 1A · 30/11/2026

**Mục tiêu trong ngày.** Dùng Docker CLI lấy nến thật từ Binance, nến ngày từ OKX và snapshot từ DefiLlama. Ghi Raw/Bronze, lưu watermark trong PostgreSQL và chạy lại trên dữ liệu chồng lấn để đo số dòng trùng. Dùng UTC để xác định nến đóng, ngày snapshot và partition.

[Thiết kế ingestion](ingestion_design.md) · [Hướng dẫn code theo từng Slice (1→7)](phase-1a-implementation-plan.md) · [Runbook Docker](docker-local.md) · [Kiến trúc bảng trắng](diagrams/03-phuong-an-b-bang-trang.svg)

## 1. Chuẩn bị môi trường

- Giữ scheduler dùng chung tắt suốt buổi. Kiểm tra trước khi chạy CLI và sau lượt cuối. Nếu scheduler đang chạy, dừng lượt thử Phase 1A và xác minh công việc của các project khác trước khi đổi trạng thái.
- Dùng service `runtime` của Compose với giới hạn 1 GiB RAM và 1 CPU. Kiểm tra Docker, kết nối `warehouse-laplaptech:5432` và identity `crypto_quant_owner@crypto_quant_dev`. Dùng schema thử trong database Crypto và bind mount `.local/phase1a/lake` riêng cho buổi kiểm chứng.
- Kiểm tra nhanh một request trên mỗi nguồn từ container. Ghi HTTP status, số dòng trả về và lý do nếu nguồn bị giới hạn. Lượt live thực hiện trên Docker local. Bộ test tự động dùng fixtures offline.

```powershell
$cryptoSchedulerRunning = docker inspect --format '{{.State.Running}}' airflow-platform-airflow-scheduler-1
if ($LASTEXITCODE -ne 0 -or $cryptoSchedulerRunning -ne 'false') {
    throw 'Cần xác minh scheduler chung đang tắt trước khi chạy Phase 1A.'
}
docker compose --profile tools run --rm --no-deps runtime
```

Lệnh trên chạy bài smoke test **hạ tầng hiện có**. Sau khi xây CLI ingestion, dùng cùng service `runtime` để gọi `python -m src.ingestion.cli` bên trong container, với lake và schema thử nêu trên.

## 2. Xây CLI, adapters và luồng ghi

| Thứ tự | Hạng mục | Kết quả cần có |
|---|---|---|
| **1** | CLI và cấu hình | Có chế độ `hourly`, `daily`, backfill theo khoảng ngày và `replay-from-raw`. Gắn `run_id` cho mỗi lượt và `tick_id` cho cửa sổ. Khóa ghi theo project để các lượt CLI ghi tuần tự. |
| **2** | Binance và OKX | Binance kiểm `exchangeInfo`, kéo nến `1h`/`1d` trong một tiến trình tối đa 6 luồng, giới hạn request và tôn trọng `Retry-After`. Chỉ nhận nến `close_time < ingest_ts`. OKX dùng `1Dutc`, lọc `confirm=1` và ghi dataset riêng. Gắn trạng thái cho mã thiếu mapping hoặc stale. |
| **3** | DefiLlama | Gọi `/protocols`, `/v2/chains` và `/overview/fees` hai lần cho `dailyFees` và `dailyRevenue`. Gộp theo `parentProtocol`, kiểm tra tổng cấp cha trước khi cộng các bản ghi con và giữ `NULL` nếu thiếu mapping. Ngày snapshot lấy từ thời điểm thu thập UTC. |
| **4** | Raw, Bronze và quarantine | Raw lưu payload gốc trong JSONL.gz kèm SHA-256 và metadata để replay. Validator dùng `Decimal`, kiểm OHLC và chuyển dòng sai schema vào `_quarantine` kèm lý do. Bronze ghi Parquet ZSTD theo `dt = date(bar_ts)` UTC đối với nến, hoặc ngày snapshot đối với DefiLlama. |
| **5** | Merge và state | Merge partition theo `(symbol, interval, bar_ts)` trong từng dataset nến và theo định danh protocol/chain cùng ngày UTC với DefiLlama. Ghi file tạm, `fsync` rồi thay thế nguyên tử. Commit watermark của mã/dataset sau khi các partition tương ứng đã ghi thành công, dùng `GREATEST` để mốc không lùi. Lưu trạng thái từng mã và số dòng. |

Giữ lookback **3 giờ cho `1h`** và **5 ngày cho `1d`**. Mặc định khởi tạo theo thiết kế là **168 giờ** và **365 ngày** tương ứng. Lượt thử dùng cửa sổ ngắn cố định. Nếu cửa sổ vượt giới hạn mỗi request, phân trang theo timestamp và kiểm tra vùng dữ liệu đã bù.

## 3. Kiểm chứng trên dữ liệu thật

1. **Chạy fixtures trước.** Bao phủ nến mở, stale, sai OHLC hoặc Decimal, tổng cấp cha DefiLlama, phân vùng qua nửa đêm và lỗi ghi file. Chạy `pytest` và Ruff trong môi trường dev.
2. **Chạy thử 5 mã.** Bắt đầu với BTC, ETH, SOL, AAVE và UNI. Với nến giờ dùng cửa sổ từ `2026-11-28T22:00:00Z` đến trước `2026-11-29T03:00:00Z` để có hai partition UTC. Với nến ngày, chốt một cửa sổ ngắn gồm các ngày đã đóng và dùng lại cho các lượt đối soát. Lưu snapshot DefiLlama thu được cùng ngày chạy.
3. **Chạy lần đầu và đo mốc.** Liệt kê Raw theo nguồn, xác minh SHA-256, đọc tất cả file Parquet của các partition liên quan bằng DuckDB và lưu số dòng, số khóa, checksum, watermark theo mã/dataset.
4. **Chạy lại từ API với lookback chồng lấn.** Dùng cùng cửa sổ và cùng state để kiểm merge. Nếu nhà cung cấp chỉnh sửa dữ liệu, báo số khóa có giá trị đổi và xác nhận mỗi khóa vẫn có đúng một dòng. Nếu DefiLlama trả snapshot mới trong cùng ngày UTC, kiểm tra merge theo khóa snapshot.
5. **Replay cùng bộ Raw ở chế độ offline.** Dùng timestamp thu thập đã lưu để đánh giá lại nến đóng, kiểm toàn bộ SHA-256 rồi chạy cùng validator. So checksum các cột nghiệp vụ đã sắp theo khóa, bỏ metadata thay đổi giữa lượt chạy. Kiểm tra replay lịch sử không ghi đè giá trị mới hơn đang có. Để kiểm chứng 0 request API, chạy replay trên lake thử với kết nối HTTP nguồn bị vô hiệu hóa và kiểm số lần gọi từ adapter.
6. **Thử hồi phục và mở rộng.** Chủ động chèn lỗi trước khi ghi xong Bronze, rồi thử tình huống file đã thay thế nhưng PostgreSQL chưa commit. Chạy lại và xác nhận dữ liệu hợp lệ, đúng partition và không trùng. Khi 5 mã đạt, chạy danh mục 50 mã và báo độ phủ riêng của từng nguồn.

## 4. Tiêu chí nghiệm thu và kết quả cần lưu

| Kiểm tra | Đạt khi |
|---|---|
| **Raw** | Có payload thật của cả ba nguồn với checksum xác minh được và metadata đủ để replay. |
| **Bronze** | DuckDB đọc được mọi Parquet trong các partition đã ghi. Nến hợp lệ đúng `dt` UTC. Nến mở bị loại và dòng sai schema có lý do trong quarantine. |
| **Khóa trùng** | Số khóa xuất hiện hơn một lần trong toàn bộ partition là **0** sau cả lượt đầu và lượt chạy lại. Cùng cửa sổ có cùng số dòng nếu nguồn giữ nguyên tập khóa. |
| **Watermark** | Mốc tăng tới nến đã đóng mới nhất ghi thành công, không lùi khi replay dữ liệu cũ. Nến mở hoặc partition ghi lỗi không nâng mốc của mã/dataset liên quan. |
| **Replay** | So sánh cùng bộ Raw trên đích tương đương cho cùng số dòng, cùng tập khóa và cùng checksum nghiệp vụ, với **0 request API**. |
| **Hồi phục** | Chạy lại sau lỗi ở cả hai điểm ghi/commit cho kết quả không trùng. Lượt bù qua nửa đêm ghi dữ liệu vào đúng hai ngày UTC. |
| **Cách ly công việc** | Scheduler chung tắt ở cả hai lần kiểm tra. Lượt live và fixtures chỉ ghi vào lake cùng schema thử của Crypto. |

Lưu báo cáo chạy thử tại `.local/phase1a/report.json` với cửa sổ UTC, `run_id`, HTTP status, độ phủ nguồn, số dòng và số khóa trùng, checksum trước/sau, watermark trước/sau và kết quả từng phép thử. Ghi riêng lỗi nguồn, mã thiếu mapping hoặc bước chưa hoàn thành để lượt sau có thể tiếp tục từ đúng mốc.

**Bàn giao cuối buổi.** CLI, migration state, fixtures và báo cáo kiểm thử là đầu vào cho Phase 1B. Triển khai DAG nghiệp vụ, mô hình Silver/Gold và radar thuộc các phase tiếp theo.
