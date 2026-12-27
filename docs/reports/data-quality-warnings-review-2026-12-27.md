# Báo cáo rà soát 2 cảnh báo chất lượng dữ liệu (`main_audit` · 27/12/2026)

[Nhật ký triển khai](../../HISTORY.md) · [Lộ trình](../../tasks/roadmap.md) · [Test lệch giá liên sàn](../../dbt/tests/assert_binance_okx_close_diff.sql) · [Test khoảng trống snapshot DeFi](../../dbt/tests/assert_defillama_snapshot_gaps.sql)

Báo cáo ghi nhận kết quả đối chiếu **chỉ đọc (`read_only=True`, 0 HTTP, không sửa lake/state/Serving)** đối với hai cảnh báo `severity=warn` đang lưu trong `main_audit` của `.local/duckdb/crypto_quant_gold.duckdb` và `.local/phase1a/2026-12-05/lake/` tại mốc **27/12/2026**.

---

## 1. Cảnh báo 1 · Lệch giá đóng cửa Binance vs OKX `> 1%` (`assert_binance_okx_close_diff`)

- **Phạm vi đối chiếu hiện hành:** `15 / 17.982` cặp mã–ngày có đối soát OKX (`0,083%`, khoảng `2025-12-05` → `2026-12-26`).
  - **2 cặp `RECENT` (`age_days <= 4`):** đều thuộc **`METIS`** — ngày `2026-12-26` (lệch **`5,731%`**) và `2026-12-24` (lệch **`1,034%`**).
  - **13 cặp `HISTORICAL`:** `10` ngày `METIS` (`2026-01-06` → `2026-12-20`), `2` ngày `TRX` (`2026-10-29`, `2026-10-30`), và `1` ngày `ZK` (`2026-02-01`). Tổng cộng **`12/15` cảnh báo thuộc `METIS`**.

### Bằng chứng đối soát trực tiếp từ Raw `.jsonl.gz` & Rollup `1h` (`METIS`)

| Ngày UTC | Sàn & ánh xạ (`dim_asset`) | Open / High / Low / Close (USDT) | Quote Volume (USDT) | Kiểm chứng Raw & Rollup |
|---|---|---|---:|---|
| `2026-12-26` | Binance `METISUSDT` (`1d`, `timeZone=0`) | `1.710` / `1.740` / `1.640` / **`1.710`** | `449,133.89` | Raw SHA-256 `b924cb02894dd920` khớp 100%; gộp 24 nến `1h` khớp từng chữ số (`1.710` / `1.740` / `1.640` / `1.710`, vol `266,111.635`). |
| `2026-12-26` | OKX `METIS-USDT` (`1Dutc`, `confirm='1'`) | `1.719` / `1.808` / `1.649` / **`1.808`** | `30,736.15` | Raw SHA-256 `5fd4872401a1b2e2` khớp 100%; thanh khoản mỏng hơn Binance **14,6×**, giá đóng cửa khớp đúng đỉnh ngày (`close == high = 1.808`). |
| `2026-12-24` | Binance `METISUSDT` (`1d`, `timeZone=0`) | `1.750` / `1.790` / `1.690` / **`1.740`** | `386,342.39` | Raw SHA-256 `b924cb02894dd920` khớp 100%; gộp 24 nến `1h` khớp từng chữ số (`1.740`, vol `223,542.369`). |
| `2026-12-24` | OKX `METIS-USDT` (`1Dutc`, `confirm='1'`) | `1.752` / `1.790` / `1.707` / **`1.758`** | `49,598.77` | Raw SHA-256 `5fd4872401a1b2e2` khớp 100%; thanh khoản mỏng hơn Binance **7,8×**. |

### Kết luận & xử lý
- **Không có lỗi ánh xạ, lỗi múi giờ UTC, lỗi nến mở hay lỗi ingestion/dbt:** cả hai sàn cùng phản hồi cặp spot `METIS/USDT` tại mốc `openTime = 00:00:00Z` đã đóng (`closeTime = 23:59:59.999Z` trên Binance, `confirm = "1"` trên OKX), checksum SHA-256 Raw khớp tuyệt đối.
- **Nguyên nhân:** chênh lệch giá thị trường thực giữa hai sàn khi sổ lệnh `METIS-USDT` trên OKX mỏng hơn Binance từ `8×` đến `15×` quanh mốc đóng nến `00:00 UTC`.
- **Quyết định giữ nguyên:** tiếp tục dùng **Binance** làm nguồn chính tính lợi suất/kỹ thuật, lưu giữ cả hai giá trong `fact_price_daily`, giữ nguyên ngưỡng cảnh báo `> 1%` (`severity=warn`) trong `main_audit` và hiển thị minh bạch trên màn hình Data Quality của QuantVision — **không nâng ngưỡng để làm xanh giả**.

---

## 2. Cảnh báo 2 · `18` ngày thiếu snapshot DefiLlama thực thu (`assert_defillama_snapshot_gaps`)

- **Các khoảng trống ghi nhận trong `main_audit.assert_defillama_snapshot_gaps`:**
  - `2026-12-06` → `2026-12-11` (`6` ngày)
  - `2026-12-13` → `2026-12-23` (`11` ngày)
  - `2026-12-25` (`1` ngày)
  - **Tổng cộng:** `18` ngày thiếu giữa các lần thu thực tế.
- **Kiểm kê kho Raw & Pending trên máy local:**
  - `.local/phase1a/2026-12-05/lake/raw/source=defillama/` có đúng `32` tệp Raw thuộc **5 ngày thu thực tế**: `2026-12-05`, `2026-12-12`, `2026-12-24`, `2026-12-26`, `2026-12-27` (`250` dòng trong `fact_protocol_fundamental`).
  - Các thư mục chờ nhập (`.local/defillama-pending`, `lake/pending`, `.local/defillama-snapshots`) **không tồn tại / có `0` bản thu chưa nhập**.

### Kết luận & xử lý
- **Không thể khôi phục hồi cứu cho 18 ngày đã qua** vì máy local và stack Docker tắt vào các ngày đó; không tồn tại payload Raw hay pending snapshot có provenance hợp lệ.
- **Quyết định giữ nguyên:**
  - Giữ nguyên khoảng trống và giá trị `NULL` cho 18 ngày đó; **tuyệt đối không** chép ngược dữ liệu hồi cứu `fact_defillama_history` vào `fact_protocol_fundamental` (tránh trộn dữ liệu đã điều chỉnh sau với snapshot point-in-time).
  - Bảng điểm `screener_score` tiếp tục dùng cờ `fundamental_freshness` (`FRESH` / `STALE` / `NOT_APPLICABLE`) và hạ xuống `PARTIAL` thay vì gán `0 USD`.
  - **Phòng ngừa khoảng trống mới:** duy trì chụp hằng ngày `00:15 UTC` qua [scripts/defillama_task.ps1](../../scripts/defillama_task.ps1) khi chạy local hoặc đưa Daily job lên host luôn bật ở Phase 3 Cloud.
