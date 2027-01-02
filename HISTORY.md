# HISTORY — Triển khai và chất lượng dữ liệu

Nhật ký triển khai Crypto & DeFi Quantamental Lakehouse, gồm thay đổi đã làm, phạm vi dữ liệu đã thử, kết quả đo và công việc còn mở. Các mục mới được thêm ở đầu phần lịch sử, giữ nguyên kết quả cũ để đối chiếu giữa các lần chạy.

Ngày ghi theo `YYYY-MM-DD`. Cửa sổ dữ liệu và timestamp API dùng UTC, khoảng thời gian theo quy ước `[start, end)`. Giờ làm việc local dùng UTC+07:00.

## Quy tắc ghi nhận

- Phân biệt **đã triển khai**, **đã kiểm chứng**, **cần review** và **chưa thực hiện**. HTTP 200 hoặc test hạ tầng đạt chưa đủ để kết luận dữ liệu nghiệp vụ đạt.
- Mỗi lần chạy ghi nguồn, danh mục, grain/key, cửa sổ, môi trường, số dòng/khóa, độ phủ, lỗi, kiểm thử và đường dẫn bằng chứng.
- Ghi kết quả trước/sau khi sửa lỗi hoặc chạy lại. Nếu sửa kết luận cũ, thêm mục đính chính có ngày và lý do.
- Chỉ ghi số đo thực tế. Kết quả lịch sử không đại diện cho trạng thái hiện tại của API, Docker hay scheduler.
- Giữ credentials và payload đầy đủ ngoài Git. Artifact dưới `.local/` chỉ có trên máy đã chạy; báo cáo diễn giải trong `docs/` có thể theo dõi bằng Git.

## 2027-01-02 — v0.0.6 · Tối ưu công bố Hourly, kiểm chứng local

[Đo trước và sau](docs/reports/hourly-publish.md) · [Roadmap](tasks/roadmap.md#hourly-publish) · [Hướng dẫn nghiệm thu](docs/operations.md#hourly-publish)

- PostgreSQL 16.16 ước lượng thấp số hàng của ID mới. Trên 11.650 nến, kế hoạch cũ loại gần 68 triệu cặp khi nối giá và order flow. Bản mới tìm theo toàn bộ khóa chính ngay trong staging.
- Với 20 cặp thử tổng hợp, p95 hàm công bố giảm từ 15,862 xuống 1,477 giây. Chạy CLI mới trên cửa sổ trượt 16.800 nến, giữ 5 bản, p95 là 2,621 giây sau 5 lượt thiết lập.
- Giữ nguyên hợp đồng dữ liệu, retry, khóa ghi và giao dịch công bố. Thêm kiểm tra chi phí truy vấn, chênh lệch volume theo khóa và lỗi giữa lúc đổi phiên bản. Chưa phát hành hoặc đo p95 Airflow với bản mới.

## 2027-01-01 — v0.0.5.2 · Phục hồi theo từng nến, kiểm chứng local

[Roadmap R29–R36](tasks/roadmap.md#reliability) · [Thiết kế ingestion](docs/ingestion_design.md#gap-repair) · [Điều kiện phát hành](docs/operations.md#r36)

- **R29–R31** · Migration giữ nguyên `complete_watermark` chưa xác định nếu tồn tại gap đầu chuỗi. Sửa đúng giao diện replay. Khi API bị chặn, Raw khôi phục nến ETH 06:00 UTC ngày 20/12/2026, đối chiếu lại đủ 300 khóa và giá đóng từ 50 mã × 6 giờ. Khi 6 mã lỗi và sửa được 1, số gap mở giảm còn 5 và lần nạp toàn danh mục gần nhất vẫn là `FAILED` với 44/50.
- **R32–R34** · Repair chạy trước ingestion trong định nghĩa Hourly, theo tuổi gap 1/3/6/24 giờ. WAP lưu mã release và giá đóng đã xác nhận, có kiểm riêng giá OKX ngày. Backup giữ tệp cũ. Task riêng dọn `_quarantine` quá 90 ngày sau xác minh bản sao.
- **R35–R36** · CI có test PostgreSQL cho recovery và schema. Script CD yêu cầu xác nhận theo SHA khi thay SQL state, rồi kiểm schema trong transaction chỉ đọc trước checkout. Đã diễn tập DDL lỗi rồi nâng cấp lại, rollback con trỏ WAP rồi xuất bản mới trên PostgreSQL tạm.
- **Bằng chứng** · Các lượt local gồm 217 bài Python và API, 63 bài integration ingestion/dbt/freshness, sau đó 64 bài tập trung sau khi bổ sung kiểm tra hai sàn. Các nhóm có phần trùng nhau. Ruff, Actionlint và mô phỏng CD bằng Git Bash đạt. Một cảnh báo tương thích TestClient. Dữ liệu sàn giả lập, PostgreSQL 16 và DuckDB/dbt thật. Chưa chạy scheduler, GitHub Actions, AWS, restore S3 hay kiểm lại tập BTC ba năm.

## 2027-01-01 — v0.0.5 & v0.0.5.1 (nhánh `dev-v005-resilience`) · Pipeline Reliability & Resilience `R11–R28` (đã kiểm chứng PG16 cô lập, chưa commit/lên AWS)

- **Cô lập lỗi & Dual Watermark (`R11–R12`, `R21`, `R24`):** Triển khai chính sách 3 trạng thái `HEALTHY` / `DEGRADED` (`>= 90%`, giữ chặn `BTC` benchmark ở Daily) / `FAILED` (`< 90%` hoặc lỗi nghiêm trọng); hỗ trợ `listed_at` cho cả Binance và OKX; cô lập mã `delisted` (`BREAK`/`HALT`). Bổ sung [004_resilience_gaps_and_dual_watermark.sql](sql/state/004_resilience_gaps_and_dual_watermark.sql) (`state.{prefix}known_gaps`, `observed_watermark` vs `complete_watermark`); cố định `complete_watermark` trước gap mở sớm nhất qua nhiều kỳ liên tiếp (`+0h..+4h` đã kiểm trên PG16 thật) và chuẩn hóa toàn bộ timestamp đọc từ PostgreSQL về UTC (đã kiểm dưới session `SET TIME ZONE 'Asia/Ho_Chi_Minh'`).
- **Tự phục hồi gap thật (`R13`, `R22`):** Hoàn thiện [gap_repair.py](src/ingestion/gap_repair.py) với `build_default_repair_fn` (Raw-first replay → bounded single-slot API backfill → xác minh vật lý trong Bronze Parquet qua `verify_bar_in_bronze` trước khi `RESOLVED` & đẩy `complete_watermark`), `build_default_listing_check_fn` cho gap ≥ 24h và gắn task `repair_known_gaps` (`mode="options"`, timeout 4 phút) vào [crypto_quant_maintenance.py](infra/dags/crypto_quant_maintenance.py).
- **Degraded WAP Publish & Readiness (`R14`, `R18`, `R23`, `R25`):** Bổ sung [007_release_health.sql](sql/serving/007_release_health.sql) với 2 view chỉ đọc tách biệt `serving.release_health` và `serving.ingestion_health` (idempotent khi chạy lặp `001..007`). Sửa `_market_gate` trong [wap.py](src/load/wap.py) so theo cửa sổ cohort `min(lo)..max(hi)`, universe và `known_gaps` để bắt đúng cả nến thiếu đầu chuỗi (`06:00Z` → `98% DEGRADED`). Giữ `/api/health` làm liveness, siết `/api/ready` trả `503` khi mất DB hoặc thiếu release bắt buộc (`hourly`+`daily`), thêm kiểm `/api/ready` vào [deploy_remote.sh](infra/aws/deploy_remote.sh) và chặn `/metrics` `403` trong [Caddyfile](infra/aws/Caddyfile).
- **Cảnh báo, Migration & Chất lượng trước ML (`R15–R17`, `R19–R20`, `R26–R28`):** Xuất thêm metric `quant_release_degraded`, `quant_release_coverage_ratio`, `quant_ingestion_coverage_ratio`, `quant_open_gaps_over_3h/6h/24h`, `quant_resolved_gaps_24h` trong [exporter.py](infra/compact/exporter.py); bổ sung 7 rule mới (tổng `17/17` rule `promtool` PASS), provisioning Grafana Unified Alerting ([alerting-rules.yml](infra/compact/alerting-rules.yml), mẫu kênh Telegram có resolve [alerting-contactpoints.yml.example](infra/compact/alerting-contactpoints.yml.example)). Chuyển cửa sổ rolling dbt sang `RANGE BETWEEN INTERVAL`, tách `sector_rank` theo `ranking_status`, ghi chú ước tính 5M, tách `StateStore.migrate()` khỏi `acquire(auto_migrate=False)` và thực thi `prune_quarantine` 90 ngày.
- **Bằng chứng kiểm chứng cô lập (`0` commit, chưa lên AWS):** `ruff` + `compileall` + `scripts.lineage --check --base origin/main` (0 breaking) + `docker compose config` + `promtool` (`17/17` rule) PASS; **59/59** test PostgreSQL 16 thật + DAG (`15/15`) + resilience (`R11–R27`) + WAP (`11/11`) + FastAPI (`11/11`) PASS; **43/43** Vitest + **110/110** Playwright E2E PASS. Benchmark đa quy mô [benchmark_bronze_silver.py](scripts/benchmark_bronze_silver.py) (50 mã, DuckDB `RANGE`): `30d` (`103,6 → 25,3 ms`, `4,1x`), `180d` (`43,5 → 14,2 ms`, `3,1x`), `365d` (`50,1 → 15,9 ms`, `3,2x`), `1095d / 3 năm` (`139,0 → 23,7 ms`, `5,9x`, `19,2 MiB`).

## 2027-01-01 — v0.0.4 · Nghiên cứu BTC và kiểm định trước công bố (local)

- [R1–R10](tasks/roadmap.md#btc-readiness) nối replay với dbt và WAP, chuẩn hóa watermark về UTC, kiểm dữ liệu trước khi công bố, lưu phiên bản BTC sau công bố. Bổ sung mô tả cho 66 trường catalog và kiểm thay đổi hợp đồng với commit gốc trong CI.
- [Báo cáo dữ liệu thật](docs/reports/v004-btc-readiness.md) · Binance Spot BTC/USDT 1H từ 01/01/2024 đến hết 31/12/2026 UTC. 26.304 khóa, không thiếu, trùng hoặc sai lệch giữa các tầng. 1.094 cặp đặc trưng và nhãn theo ngày, 0 mẫu chứng minh đã khả dụng tại T. Lưu 6.004.188 byte trong `.local/ml/btc-2024-26/`. Chạy lại offline cho cùng SHA-256 các file dữ liệu và báo cáo.
- dbt trên dữ liệu thật đạt 92/92 bước. Kiểm tra Python, API, dbt và PostgreSQL 16.16 cô lập đạt 270/270, có một cảnh báo thư viện TestClient. Chạy lại nhóm 8 kiểm thử trọng tâm đạt. Vitest 43/43 và build web đạt. Replay đến PostgreSQL dùng fixture BTC và ETH, không công bố dữ liệu thật.
- Chưa huấn luyện, commit, push hoặc deploy bản này. Không đổi lịch, dịch vụ dùng chung hay dữ liệu AWS.

## 2027-01-01 — Cập nhật phát hành v0.0.3

[PR #58](https://github.com/PhucTruong11/crypto-quantamental-pipeline/pull/58) đã merge tại `5284f0d`. [CI #126](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/53086823779) và [deploy #10](https://github.com/PhucTruong11/crypto-quantamental-pipeline/actions/runs/53087219094) thành công. Lần kiểm tra trước lúc 07:08 UTC ghi nhận 186 mục fresh, 14 mục chưa cấu hình và 0 cảnh báo. Đây là kết quả lịch sử của v0.0.3. Mục bên dưới giữ nguyên trạng thái trước merge.

## 2027-01-01 — v0.0.3 (nhánh `dev-v003-governance`) · Quản trị dữ liệu G1–G10 (đã kiểm chứng cô lập, chưa lên AWS)

- **G1–G2 · Ingestion Task Tracking:** Thêm migration additive [003_ingestion_task_tracking.sql](sql/state/003_ingestion_task_tracking.sql) (`state.{prefix}ingestion_task_events`, `state.{prefix}replay_runs`) và mở rộng [state_store.py](src/ingestion/state_store.py) + [batch_runner.py](src/ingestion/batch_runner.py) ghi vòng đời append-only (`running → success/skipped/partial/failed`), ngữ cảnh Airflow, watermark trước/sau, số dòng nhận/ghi/loại, liên kết release, phát hiện task treo (`detect_stuck_tasks`) và chống nhân đôi dòng khi retry (`summarize_attempt_rows`).
- **G3–G4 · Selective Replay:** Tạo [replay.py](src/ingestion/replay.py) hỗ trợ dry-run planner (`plan_replay`), guardrail cửa sổ UTC/mã (`validate_replay_window`), thực thi Raw-first đơn luồng idempotent (`execute_replay`), không lùi watermark, checksum cửa sổ xác định và móc atomic publish sau khi kiểm định đạt.
- **G5–G6 · Metadata Catalog, Column Lineage & Schema Breaking-Change:** Mở rộng [lineage.py](scripts/lineage.py) và sinh lại [catalog.ts](web/frontend/src/catalog.ts) gồm `owner`, `grain`, `timezone`, `sla_hours`, `schema_version`, `schema_hash`, danh mục cột (`name`, `unit`, `glossary`, `source`), phân tích tác động `downstream_impact` và `detect_breaking_changes`.
- **G7–G8 · Năm trụ cột Data Quality & Point-in-Time Correctness:** Tạo [quality_governance.py](src/ops/quality_governance.py) kiểm Schema & Contract, Completeness (`present`/`zero_value`/`missing`/`pre_listing`/`not_applicable`), Accuracy (trùng khóa, nến chưa đóng, biên OHLCV, lệch sàn), Late Data & Point-in-Time chống rò rỉ dữ liệu tương lai (`as_of_point_in_time`, `detect_late_revisions`), cùng Quality Governance (`GOVERNANCE_RULES`, `QualityIncident`, `evaluate_quality_gate`).
- **G9–G10 · Giao diện Data Operations chỉ đọc & Diễn tập sự cố 9 bước:** Mở rộng [ReleaseLineage.tsx](web/frontend/src/ReleaseLineage.tsx) và [Signals.tsx](web/frontend/src/Signals.tsx) hiển thị Owner/SLA/Grain/Schema, tác động downstream, **Danh mục cột & Glossary** (`#pipeline`) và thẻ chỉ đọc **Quản trị dữ liệu & Catalog** (`#operations`). Xác minh trên môi trường cô lập ([test_governance_g1_g4.py](tests/unit/test_governance_g1_g4.py), [test_governance_g5_g10.py](tests/unit/test_governance_g5_g10.py)): `ruff` + `compileall` + `scripts.lineage --check` PASS, **240 passed** (`pytest` Unit + G1–G10 + `test_phase1a_pipeline` + PostgreSQL 16 WAP + FastAPI), **43/43** Vitest, **110/110** Playwright E2E desktop + mobile. **Chưa merge vào `main`, chưa chạy DDL hay deploy lên AWS production** (cần duyệt PR và áp dụng DDL additive `003_ingestion_task_tracking.sql` qua cổng `P8.11.6`).

## 2027-01-01 — P8.7–P8.13 · Triển khai GHCR/CD (`2090d1e`), diễn tập S3 3 lượt & benchmark HTTPS

- **CI/CD & GHCR thực tế (`P8.11` đạt trên GitHub Actions + AWS):** Đẩy 14 commit lên `main` (`2090d1e`). CI `#53081433347` xanh **6/6** job (gồm **110/110** Playwright E2E desktop + mobile trên fixture cô lập, build once → push 3 image lên GHCR kèm digest artifact và giữ 5 bản gần nhất). CD `#53081833721` deploy lên Lightsail trong **2 phút 34 giây** (kéo thẳng digest GHCR `web @ 2090d1e`, không build trên VM, dọn `:candidate`, giữ đủ 3 `:previous`, `verify_stack.py` xanh, `10/10` container, `0` OOM, `ACTIVE_ALERTS = 0`).
- **Diễn tập khôi phục 3 lượt trực tiếp từ S3 (`P8.3`, `P8.4` / `P8.12`):** Xác minh gói cron `2027-01-01 02:31Z` (`300 MB`, `SSE=AES256`, khớp SHA-256 metadata) và diễn tập 3 lượt trên Docker cô lập (tắt scheduler): Lần 1 máy trống (**RTO `65,69 s`**, `7.595` tệp + PG16 + Web), Lần 2 dựng toàn bộ stack Linux `4 GB / 2 vCPU` (**RTO `232,82 s`**, `9/9` container, `0` OOM, `0` lỗi DAG, `0` trùng khóa), Lần 3 làm hỏng `warehouse.dump` bị `verify-backup` từ chối → lùi gói `2026-12-31` thành công (**RTO `82,14 s`**). Tất cả đều đạt **RTO ≤ 60 phút** và **RPO ≤ 24 giờ**.
- **Độ phủ & hiệu năng (`P8.8`, `P8.9`, `P8.13`):** Đối soát bằng reader cho thấy TAO thiếu 182 ngày đầu so với Binance; snapshot DeFi thực thu có 3 ngày, lịch sử hồi cứu 90 ngày. Trên HTTPS thật (`https://quantvision.duckdns.org`, keep-alive VN → Mumbai), `?view=overview` giảm gzip `1.780.374 → 445.890 B` (`-74,96%`), Cold `1.281,4 ms`, Warm 1 conc `p50 183,8 / p95 306,5 ms`, HTTP 304 `p95 156,3–165,7 ms`, `5` và `10` đồng thời đều `0` 5xx (`10` conc `200 p50 522,5 / p95 1.103,6 ms`), `quant-aws-web-1` sau tải chỉ `78,83 / 224 MiB` (`OOM=false`). Benchmark cô lập 20 kết nối đồng thời trên DB S3 đạt `0` 5xx, Overview 200 `p95 = 89,65 ms`.
- Lệnh kiểm import trực tiếp trong processor AWS gây OOM và một lần restart; đã chuyển kiểm tra sang CLI tách biệt 512 MiB. Heartbeat phục hồi, không có lỗi import. [Bằng chứng, phương pháp và giới hạn](docs/reports/p87-p810.md).

## 2027-01-01 — Triển khai PR #57 & nghiệm thu vận hành AWS (tiến độ v0.0.2)

- **Phát hành lên AWS Lightsail (`main @ 4652156`, PR #57 · 6 commit):** Đã chạy trọn bộ CI (Python/dbt, PostgreSQL 16 WAP, Web/Playwright E2E, Prometheus rules, `deploy_retry.sh`, Gitleaks) và CD tự động lên `crypto-quant-aws-001` (`13.232.40.43`, `https://quantvision.duckdns.org/`). Cả 3 image (`runtime`, `web`, `airflow`) lên đúng SHA (`last-successful-deploy = 4652156ccd9b3a0b484fb59ef5feb3479fc18144`), `10/10` container `Up`, `0` OOM, `0` restart.
- **Collector, Prometheus & Grafana (`P8.5` đạt):** Xác nhận `crypto-quant-collector.service` chạy đúng 1 tiến trình duy nhất (`15s/lần`, đã dừng tiến trình cũ trùng lặp ngoài systemd). Cảnh báo `QuantTargetDown` xuất hiện ngắn lúc recreate (do chuỗi `up` cũ trước khi gắn `environment=aws` nằm trong cửa sổ staleness 5 phút) đã tự hết hạn: **`ACTIVE_ALERTS = 0`**, `10/10` rule Prometheus `inactive / health=ok`, `2/2` target `up = 1`. Grafana `v13.4.1` (`database: ok`) có đủ `10/10` panel (gồm thang 5xx `0..1`, RAM máy chủ `~49,5%` nghỉ / `58,4%` đỉnh khi chạy Hourly, đĩa trống `63,2 / 82,1 GB`, và hợp đồng Deribit).
- **Deribit BTC/ETH qua nhiều kỳ Hourly liên tiếp:** 5 kỳ `crypto_quant_batch_hourly` liên tiếp (`21:05Z`–`01:05Z`) đều `success`; riêng `deribit_options_hourly` chạy ổn định `23,4–25,0 s` (toàn DAG `194–200 s` ở kỳ thường; `381,1 s` ở kỳ `01:05Z` ngay sau build mới). Xác nhận slot tiến `2027-01-01T00:00:00Z → 01:00:00Z` trên cả `serving.option_chain` và web công khai (`1.722` hợp đồng: `978 BTC`, `744 ETH`).
- **Benchmark Web HTTPS (`P8.6` đạt, client VN → Mumbai):** `infra.aws.ops warmup --require-fresh` đạt (`cold 1.922 ms`, `304 453 ms`). Đo trực tiếp `GET /api/dashboard` (`gzip`, JSON `6,73 MB`): lượt refresh cache sau publish `1.744,0 ms`; **HTTP 200 warm** (`n = 15`) đạt `p50 = 487,8 ms`, `p95 = 946,4 ms` (`357,5–1.229,4 ms`); **HTTP 304 ETag** (`n = 20`) đạt `p50 = 151,5 ms`, `p95 = 153,1 ms` (`149,0–153,2 ms`). Xác nhận web tự đổi ETag và hiển thị bản mới `01:00Z` sau chu kỳ cache 60 giây.
- **Đối soát độ phủ & bảo mật (`P8.2` cơ bản, `P8.8` kiểm nhanh):** `186/186` chuỗi cấu hình `FRESH`, `14` `NOT_CONFIGURED`, `0` `WARN`/`STALE`, `0` trùng khóa trên `fact_price_1h` (`10.550`), `fact_price_daily` (`18.350`), `fact_defillama_history` (`4.500`), `fact_protocol_fundamental` (`150`). Host chỉ mở công khai cổng `22`/`80`/`443`; `8080`/`3012`/`9090` khóa `127.0.0.1`; S3 bucket `crypto-quant-dr-phuc-truong` chặn ẩn danh (`HTTP 403`); IAM user `crypto-quant-s3-backup` bị chặn `s3:ListAllMyBuckets` (`AccessDenied`); lịch cron S3 tại `/etc/cron.d/crypto-quant-dr-s3` (`02:30 UTC` / `09:30 VN`). Lưu ý `ufw` host hiện `inactive` (đang dựa vào Lightsail Firewall và loopback bind).
- **Còn lại trước khi gắn tag `v0.0.2`:** Hoàn tất theo dõi đủ 72 giờ (`P8.1`), rà 2 khuyến nghị Lightsail Console (`P8.2`), xác minh gói S3 hằng ngày (`P8.3`), diễn tập khôi phục 3 lượt trực tiếp từ S3 trên đích cô lập (`P8.4`) và kiểm đầy đủ độ phủ/lỗ hổng lịch sử (`P8.8`).

## 2026-12-31 → 2027-01-01 — PR #55 & PR #57 · Deribit, CI/CD, chất lượng, lineage, giao diện và gỡ bỏ Streamlit

- Web thay Amethyst và Jade bằng Eclipse và Seafoam, bổ sung biểu đồ giá 4H/1D (tối đa 53 nến giờ). Mở tab mới hoặc đặt lại dùng Noir, Mesh Drift và Kính. Kiểm chuyển động và giảm chuyển động trên Chrome desktop và mobile (`110/110` Playwright + `12/12` E2E fixture CI).
- AWS dùng khóa chung cho task, backup và deploy. Đã kiểm trong Linux cô lập với operator và PostgreSQL 16 (`250/250` Python/dbt/PG16/API), sau đó triển khai và xác minh trực tiếp trên AWS Lightsail ở mục `2027-01-01` phía trên.
- Đối soát đúng nội dung nến và TVL từ Raw theo mapping tại lúc thu thập (`scripts/trace_source.py`). Kiểm riêng trường hợp chênh 1 đơn vị ở chữ số thập phân thứ 18.
- CI kiểm catalog dbt (`scripts/lineage.py --check`), 10 rule Prometheus, web và mô phỏng lỗi deploy (`tests/ci/deploy_retry.sh`). CD kiểm SHA, giữ trạng thái lần thành công, thử lại sau lỗi và kiểm dữ liệu thực trước khi xác nhận.
- Kiểm OHLC, volume và Order Flow trước staging. Deribit báo lỗi cho Airflow khi không lấy được chain hợp lệ, đồng thời giữ bản đang phục vụ và bảo vệ tham chiếu Hourly của Daily.
- System bổ sung catalog dbt và bằng chứng phát hành (`ReleaseLineage`), thêm metric tài nguyên/quyền chọn cho Grafana (không cài Alertmanager).
- Gỡ bỏ giao diện Streamlit cũ (`infra/runtime/ui.py`, `dashboard/market.css`, `dashboard/market.js`, `dashboard/README.md`, `streamlit` trong `requirements.txt` và service `ui` trong `compose.yaml`), giữ lại [QuantVision](web/README.md) cùng hợp đồng đọc dùng chung [dashboard/data.py](dashboard/data.py).
- [Runbook và giới hạn](docs/operations.md).

### Chi tiết kiểm thử cô lập trước khi merge PR #55 (Deribit BTC và ETH)

- Thêm task sau publish Hourly, lưu bản chụp 90 ngày từ lúc bắt đầu thu thập. Mỗi giờ dựng Silver và Gold riêng rồi thay chuỗi quyền chọn cho cả hai đồng trong một giao dịch PostgreSQL. Bổ sung Max Pain, cảnh báo độ mới và nguồn trên System Map.
- Thử API thật trong slot 03:00 UTC ngày 31/12/2026 trên Windows, dbt và PostgreSQL 16 cô lập. Đã đối chiếu 1.668 hợp đồng, chạy lại cùng giờ giữ nguyên. Lần đầu 12,55 giây, đỉnh tổng RSS tiến trình và con 336 MiB, 9,78 giây CPU. Lần chạy lại 1,94 giây, 119 MiB và 1,55 giây CPU. Gồm import và kiểm migration, không tính máy chủ PostgreSQL, Airflow và Docker. (Số đo thực tế trên AWS ghi tại mục `2027-01-01` phía trên; độ phủ tích lũy 90 ngày tiếp tục theo dõi.)

## 2026-12-30 — QuantVision v0.0.1 · AWS Lightsail

- [Dashboard HTTPS](https://quantvision.duckdns.org/) trên Lightsail Mumbai. [Sơ đồ triển khai](docs/diagrams/aws-v0.0.1.svg) và [runbook](infra/aws/README.md). `0.01` trong các mốc P7 trước đây là tên bản thử. Phiên bản phát hành là `v0.0.1`.
- Kiểm tra công khai lúc 09:39 UTC. Trang chủ trả HTTP 200, `/api/health` trả `ok`, `/api/dashboard` trả `preview=false`, 50 mã, 18.250 dòng giá ngày và 4.500 dòng lịch sử DeFi. Cutoff UTC ngày 30/12 lần lượt là 09:00 cho Hourly/Ops, 06:00 cho Daily và 00:00 cho History.
- Sau nghiệm thu P7, ảnh vận hành cho thấy lịch Airflow hoạt động, Hourly mới nhất lúc 16:05 UTC+7 thành công, Platform Check tạm dừng và Grafana có dữ liệu. Lịch local độc lập. Các số đo P7.1 và P7.2 bên dưới thuộc lab.
- [PR #47](https://github.com/PhucTruong11/crypto-quantamental-pipeline/pull/47) thêm chính sách khởi động lại và [sao lưu S3](infra/aws/backup_s3.sh). Có bằng chứng về thư mục S3. Chưa xác minh lịch sao lưu hằng ngày hay phục hồi từ S3 trên máy trống. [v0.0.2](tasks/roadmap.md#versions) ưu tiên kiểm tra hai điểm này và vận hành 72 giờ.

## 2026-12-30 — P7 · Triển khai thực tế AWS 0.01 trên Lightsail Mumbai (`ap-south-1a`)

- Triển khai [gói Linux độc lập](infra/aws/README.md) (`main @ 7487ea7`, PR #44 + PR #45) trên máy ảo thực tế **AWS Lightsail** (`Ubuntu 24.04 LTS`, `4 GiB RAM / 2 vCPU / 80 GB SSD / 2 TB transfer`, `2 GiB` swap, gói `24 USD/tháng` trừ từ credit AWS Free Plan 180 ngày tại `ap-south-1a`). Không có dữ liệu LapLapTech, giữ **scheduler OFF**, **Kafka/Harness OFF**, và đặt 2 ngân sách cảnh báo AWS Budgets (`30 USD/tháng` loại trừ Credit ở mốc `50/80/100%` + `Zero-Spend Budget`).
- Kết nối trực tiếp cả 3 nguồn (`api.binance.com`, `www.okx.com`, `api.llama.fi`) đều trả `HTTP/2 200` từ Mumbai. Khởi chạy đủ `9/9` dịch vụ nền + `systemd` host collector [collector.py](infra/aws/collector.py) (`15s/lần`, không cấp `docker.sock` cho giám sát): tổng RAM nghỉ thực tế `~886–888 MiB / 4 GiB`, cụm giám sát 3 container (`grafana + prometheus + exporter`) chỉ `~274,2 MiB <= 350 MiB`, `grafana OOM=false`, `restarts=0`, Prometheus `2/2 targets UP`.
- Chạy kiểm chứng nối tiếp trên hạ tầng AWS thật (mốc `2026-12-30T06:00:00Z`, 50 mã):
  - `crypto_quant_platform_check`: **PASS** trong `63,6 s` (`PASS=1, WARN=0, ERROR=0`).
  - Bootstrap `src.ingestion.cli all` (`365` ngày daily + `7` ngày hourly + DefiLlama snapshot): `duplicate_keys = 0`, `wrong_partitions = 0`.
  - `crypto_quant_batch_daily`, `crypto_quant_batch_hourly` (`129,2 s`) và `crypto_quant_defillama_history`: **PASS** cả 3 DAG, công bố đủ `4/4` scope (`daily`, `hourly`, `ops` mốc `06:00 UTC`, `history` mốc `00:00 UTC`). Reader `serving.pipeline_health` xác nhận **`186 FRESH`, `14 NOT_CONFIGURED`, `0 WARN`, `0 STALE`**.
  - Warm-up Web (`infra.aws.ops warmup`): payload `6,04 MB` nén gzip `1,63 MB` mất **`2,78 s` cold** và **`2,64 ms` warm ETag `304`**. Mở chỉ đọc QuantVision Web qua Caddy cổng `80`, giữ nguyên khóa loopback `127.0.0.1` cho Airflow UI (`:8080`), Grafana (`:3012`), Prometheus (`:9090`) truy cập qua SSH tunnel `.pem`.
  - Sao lưu DR trọn bộ (`infra.aws.ops backup --keep-last 1` + `verify-backup` bằng `duckdb==2.0.0`): **PASS**, xác minh SHA-256 `1.889` tệp, phục hồi thử đủ `7` schema/`29` bảng DuckDB và `warehouse.dump` (`4,03 MB`), tổng dung lượng gói DR `127 MB`.
- **Chưa bật ở P7:** `scheduler` vẫn tắt và `6/6` DAG đang `Paused`; chưa bật chạy tự động 24/7, chưa gắn tên miền HTTPS và chưa chạy lịch sao lưu tự động ngoài VM (thuộc phạm vi **P8**).

## 2026-12-30 — P7.2 · Hourly và Daily trên bản sao Linux

[Hướng dẫn](infra/aws/README.md) dùng Docker Desktop Linux trên máy chung, giới hạn container 3.584 MiB / 1,98 CPU khi có CLI và một task, dành 512 MiB cho host trong ngân sách 4 GiB. Gồm 9 dịch vụ nền, không có scheduler, Kafka hay Harness. Không đo kernel, Docker daemon hoặc tải đồng thời từ người dùng. Đỉnh RAM cộng theo mẫu Docker khoảng 0,7 giây, trừ inactive_file. CPU 100% là một lõi. Bằng chứng riêng tại `.local/p72/`.

| Lượt | DAG (s) | Toàn lệnh (s) | Đỉnh MiB | CPU TB | CPU p95 |
|---|---:|---:|---:|---:|---:|
| Hourly 03 UTC | 122,8 | 157,3 | 1.407,6 | 65,3% | 118,8% |
| Daily | 151,0 | 188,2 | 1.590,7 | 60,5% | 113,7% |
| Hourly chạy lại 03 UTC | 102,8 | 136,4 | 1.535,2 | 56,5% | 112,3% |
| Hourly 04 UTC | 96,0 | 126,6 | 1.551,4 | 57,2% | 115,3% |
| Nghỉ sau tải | — | 15,6 | 1.023,5 | 7,8% | 15,2% |

- 4 lượt đạt 36/36 task ngay lần đầu. Chín dịch vụ nền không restart hoặc OOM trong lúc đo. Web lab trả Hourly/Ops 04 UTC, Daily 03 UTC và History 00 UTC. Phản hồi đầy đủ cuối 10,26 s, ETag 304 mất 22,83 ms.
- Reader xác nhận 186 FRESH, 14 NOT_CONFIGURED, 0 WARN/STALE. 16.800 khóa giờ và 19.500 khóa ngày duy nhất, đủ 50 mã. Daily tham chiếu Hourly 03 UTC. Chạy trước phút 05 lấy lại kỳ cũ, checksum release thay đổi. Khi dịch từ 03 sang 04 UTC, 16.750 dòng giá giao nhau khớp ngoài `_ingested_at`. Chưa xác nhận nguyên nhân duy nhất của thay đổi checksum cùng kỳ.
- dbt Daily còn 15 chênh lệch trên 1% và 3 khoảng thiếu snapshot DeFi (18 ngày). History riêng vẫn tới 27/12. Chưa đo máy ảo độc lập, chạy lịch dài hạn hoặc stress web.

## 2026-12-30 — P7.1 · Diễn tập Linux và khôi phục

- [Gói Linux](infra/aws/README.md) khởi tạo quyền bind mount cho PostgreSQL và runtime, bổ sung bước tạo pool, sửa đường dẫn DuckDB của bootstrap. DAG kiểm tra dùng image, mạng và đường dẫn của môi trường chạy. Cập nhật web local với System Map P6.3.
- [Backup](infra/aws/ops.py) giữ gói cũ đến khi xác minh xong gói mới, nhận cả đường dẫn claims mới và cũ. Kiểm thử lỗi dump với retention 1. Phục hồi trên volume Linux và PostgreSQL 16 mới, đối chiếu cả bốn checksum qua reader. Không thay đổi scheduler hay kho dùng chung.
- Bản sao P6.3 mốc 30/12/2026 00:00 UTC. Giá ngày 19.500 dòng (05/12/2025–29/12/2026), giá giờ 16.800, lịch sử DeFi 4.500. 186 chuỗi FRESH, 14 NOT_CONFIGURED ở mốc này. Bằng chứng cục bộ trong `.local/p71/`. Chưa triển khai trên AWS.

- Docker Desktop Linux, volume mới, giới hạn từng container theo rehearsal.yaml, scheduler tắt. Đỉnh RAM và CPU trung bình (100% là một lõi, lấy mẫu Docker, gồm CLI khi chạy DAG) lúc nghỉ 1.125,3 MiB / 10,3%, platform_check 1.578,9 MiB / 46,6% trong 114 s, warmup web 1.108 MiB / 25,7% trong 3,1 s. Ba dịch vụ giám sát đạt 458,5 MiB lúc nghỉ. Chưa đo trên VM 4 GiB riêng hay chạy tải Hourly/Daily với hạn mức này.

## 2026-12-30 — P6.3 · Event Kafka + Selective Claim-Check, System Map và benchmark A/B

- Triển khai chế độ [P6.3 Selective Claim-Check](docs/kafka_streaming_design.md) (`SERVING_SELECTIVE_CLAIMS=1` trong [src/load/outbox.py](src/load/outbox.py), [src/load/wap.py](src/load/wap.py), [infra/dags/_crypto_quant_common.py](infra/dags/_crypto_quant_common.py), service CLI `events` trong [compose.yaml](compose.yaml), và lab [infra/rehearsal/p63.yaml](infra/rehearsal/p63.yaml)): `Hourly` và `Ops` không tạo gói Parquet (consumer xác minh trực tiếp qua `to_release_id` trong PostgreSQL), chỉ `Daily` và `History` tạo gói ZSTD Parquet bất biến kèm manifest SHA-256 và TTL. Cập nhật System Map ([FlowMap.tsx](web/frontend/src/FlowMap.tsx), [i18n.ts](web/frontend/src/i18n.ts), [sections.spec.ts](web/frontend/e2e/sections.spec.ts)) với nhánh tương tác `P6.3 · Sự kiện sau Serving`.
- Benchmark A/B trên hai cụm Docker cô lập cùng mốc `2026-12-30T00:00:00Z` ([p6-local.md](docs/p6-local.md#p63)): `quant-p63a` (Batch) đạt `9/9` Hourly (`121,89 s`, RAM đỉnh `542,34 MiB`, `63,29` CPU-s) và `9/9` Daily (`162,87 s`, `642,42 MiB`, `73,36` CPU-s); `quant-p63b` (P6.3 Kafka) đạt `9/9` Hourly (`118,39 s`, `711,87 MiB`, `62,20` CPU-s) và `9/9` Daily (`179,51 s`, `805,63 MiB`, `88,56` CPU-s với `broker+events` chỉ chiếm `2,40–3,72` CPU-s và Redpanda `~168,8 MiB` RAM). `publish_daily` tăng `+1,91 s` / `+48,3 MiB` để xuất `4,39 MiB` Parquet; `publish_hourly` không tăng chi phí do bỏ qua Parquet.
- Đối soát `13/13` view Serving (A vs B) khớp 100% số dòng và SHA-256 cột nghiệp vụ (`186 FRESH`, `14 NOT_CONFIGURED`), chỉ khác dấu thời gian nạp/công bố. Thử lỗi thiếu thư mục claims cho `history` (`0,22 MiB`, `4.500` dòng) bắt đúng `MissingReleaseSnapshotError` → `serving.dlq.v1` (`dlq_offset = 0`) → `outbox-dlq --action replay` khôi phục sạch về `outbox-status = healthy` và `TOTAL-LAG = 0` (`offsets 1/1/1/2`). Cả hai cụm `quant-p63a`/`quant-p63b` đã dừng sạch; lịch Airflow chung vẫn tắt và `laplaptech_pipeline` giữ nguyên.
- Đóng gói bộ hạ tầng Linux độc lập cho `P7 · AWS 0.01` trong [infra/aws/](infra/aws/README.md) (`compose.yaml`, `Dockerfile.airflow`, `resources.json` `4.096 MiB / 2 CPU` chỉ chứa `crypto_quant`, `Caddyfile`, collector Linux [collector.py](infra/aws/collector.py) thay `sample.ps1` không cấp `docker.sock` cho container giám sát, và CLI [ops.py](infra/aws/ops.py) hỗ trợ `init` SCRAM-SHA-256, `warmup` cache + ETag `304`, cùng gói sao lưu DR `backup`/`verify-backup` ghép Backup v2 `lake + DuckDB` với `pg_dump -Fc`). Không ảnh hưởng hạ tầng Windows local hay project khác.

## 2026-12-29 — Xác minh lại Grafana local trên volume cũ

- Tái hiện lỗi trùng ID khi thay nội dung dashboard tại đường dẫn cũ. Tách [provider local](infra/compact/monitor-dashboards.yml) khỏi Compact, giữ nguyên volume và cấu hình batch.
- Sau khi tạo lại Grafana, tìm kiếm chỉ trả **Web & Freshness**, trang chủ đúng dashboard. Cả 10 truy vấn của 8 panel có kết quả, hai nguồn Prometheus hoạt động. RAM quan sát của ba container là 265,37 MiB. Hourly và Ops vẫn báo trễ.
- Dừng riêng giám sát sau kiểm tra. Không bật lịch, nạp dữ liệu hoặc đổi trạng thái LapLapTech. Xem [hướng dẫn kiểm tra](docs/p6-local.md).

## 2026-12-29 — P6.1 và P6.2 · Giám sát và phục hồi

- Ghi [kế hoạch AI Harness và ML Platform](docs/ai_ml_harness.md). Hai nhánh sau P8, chưa triển khai. [Kết quả và cách kiểm tra P6](docs/p6-local.md).
- Web chính đọc mốc UTC cùng phiên bản Serving, cảnh báo khi dữ liệu cũ kể cả sau 304. Giữ nguyên nội dung cũ khi đối chiếu hash ngoài trường mới. Thử 390 và 1.366 px, 39 test frontend, build và 100 test Python theo phạm vi.
- Kiểm 6 quy tắc Prometheus và 8 panel Grafana. RAM quan sát của ba container giảm từ khoảng 399 xuống 265–271 MiB. Hourly và Ops trễ. Đã dừng riêng cụm giám sát. Scheduler vẫn tắt.
- Phân tích lại log 18 task P5-D. 11 yêu cầu OKX bị giới hạn đều thử lại thành công. Thử mất reader trên bản sao, web tự phục hồi từ 503 sang 200 rồi 304. Không chạy lại DAG, ghi lake hay publish Serving.

## 2026-12-29 — P6 · Local, cache dashboard và stress test

- Đã tách chế độ Local và Simulation cho cụm Quant đã khởi tạo. Dừng riêng bản sao P5-D, RAM trung bình container khi nghỉ giảm từ 2.241 xuống 1.073 MiB. Scheduler tắt, 7 DAG paused, không thay đổi dịch vụ chung.
- Đã cập nhật web-serving. API kiểm lại release sau TTL 60 giây, tái sử dụng JSON và gzip khi dữ liệu giữ nguyên. Trình duyệt dùng ETag trong bộ nhớ. Kiểm thay đổi release và rollback bằng fixture.
- [Đo P6](docs/p6-local.md) trên bản sao không có writer. Hai lượt đều 130/130 và JSON trùng SHA-256. Sau TTL với 20 yêu cầu cùng release, p95 giảm từ 6.712 xuống 668 ms. Lượt ETag riêng đạt 60/60 HTTP 304. Cache trống vẫn mất gần 10 giây và p95 nhóm 5 nóng tăng. Chưa chạy AWS hoặc thử tải có scheduler.

## 2026-12-29 — P5.1–P5.3 · Hai DAG, Kafka và phục hồi trên 4 GiB, 2 CPU

- Sửa DLQ dùng nhầm bản tin trước, đồng bộ consumer khi nhiều scope về cùng lúc, tắt phát outbox mặc định nếu chưa cấu hình và xuất lại Claim-Check khi rollback. Không gỡ ghim các sự kiện đang chờ ACK. Bản sao v2 kèm dữ liệu lake, API tôn trọng `gzip;q=0`.
- [Đo toàn cụm P5](docs/rehearsal-p5-20261229.md) bằng hai DAG thủ công trên bản sao thật. Cả 18 task thành công, 8 sự kiện đã xác minh, lag 0. RAM đỉnh Hourly 1.756,23 MiB và Daily 1.707,52 MiB. Tổng thời gian kể cả bước phát và nhận sau DAG là 180,56 và 235,49 giây. API trả đúng 128/128 lượt, chậm nhất 9,48 giây khi cache hết hạn.
- Cùng mốc 04:00 UTC, 14/14 view khớp kho gốc, 186/186 chuỗi cấu hình đạt FRESH. Hai cảnh báo cũ về giá và snapshot DeFi còn tồn tại. Kiểm SHA-256 đủ 11.409 tệp lake và DuckDB. Thử thay một byte Raw và Bronze đều phát hiện lỗi. Phục hồi PostgreSQL sang database mới khớp cả 14 view và 4 release.
- Dừng riêng cụm thử. Không bật scheduler, không thay lịch của 7 DAG trên platform chung, không thay image hoặc dữ liệu LapLapTech.

## 2026-12-29 — P5-D Transactional Outbox + Claim-Check sau Serving, tối ưu Pre-GZip API và cập nhật C4 Posters

- Triển khai [Phương án D](docs/kafka_streaming_design.md) gồm migration [004_serving_outbox.sql](sql/serving/004_serving_outbox.sql) (6 bảng riêng trong `schema state`, không dùng `ON DELETE CASCADE` từ `serving_releases`, `crypto_quant_reader` bị từ chối truy cập), [src/load/outbox.py](src/load/outbox.py), tích hợp 1-TX vào [src/load/wap.py](src/load/wap.py) và các lệnh `outbox-relay` / `outbox-consume` / `outbox-status` / `outbox-dlq` trong [src/load/cli.py](src/load/cli.py). Đồng thời nâng ngữ cảnh `Decimal` của WAP và Claim-Check lên 38–50 chữ số để bảo toàn chính xác các cột `DECIMAL(38,18)` có tổng chữ số > 28 trên dữ liệu thật.
- Diễn tập E2E trên mạng Docker cô lập `quant-p5d-lab` (PostgreSQL 16 + Redpanda `v24.3.1` + `confluent-kafka 2.12.2` + bản sao chỉ đọc catalog Gold thật 50 mã / `19.450` khóa ngày): publish 4 scope kèm xuất 14 tệp ZSTD Parquet Claim-Check (`6,78 MiB`) trong `5,12s` ngay khi broker chưa kết nối; relay 4 partition (`hourly=0, daily=1, history=2, ops=3`) trong `886,5 ms`; consume + đối soát SHA-256 dòng/tệp và hội tụ `batch_complete` trong `3,08s`. Đạt đủ các ca tiêm lỗi giữa publish (`0` outbox rác), crash sau ACK, crash trước commit offset, phát trùng, rollback đánh dấu `INVALIDATED`, sửa 1 byte Parquet đẩy vào `serving.dlq.v1` tạm dừng riêng `daily` trong khi `hourly` vẫn tiến và gỡ tắc qua `outbox-dlq --action replay` về `TOTAL-LAG = 0`. Redpanda chiếm `101,9 MiB / 640 MiB` RAM; đã dọn toàn bộ container thử nghiệm và giữ broker/scheduler chung tắt.
- Tối ưu [web/backend/main.py](web/backend/main.py) nén sẵn `gzip` mức `1` một lần trong `_cache` 60 giây kèm `Vary: Accept-Encoding`: trên payload Serving thật `8.083.021 B`, thời gian nén cold giảm `116,0 → 70,1 ms` (`-39,6%`) và request warm qua TestClient giảm `139,98 → 26,89 ms` (`5,2×`, CPU nén phía server `< 1 ms`), `7/7` test FastAPI đạt. Đồng bộ toàn bộ 7 poster trong [docs/diagrams/c4-suite/](docs/diagrams/c4-suite/README.md).

## 2026-12-29 — P4 diễn tập phục hồi, sao lưu và benchmark 4 GiB / 2 CPU

- Dựng bản sao cô lập `quant-p4` ([báo cáo P4](docs/rehearsal-p4-20261229.md), [infra/rehearsal/compose.yaml](infra/rehearsal/compose.yaml)) gồm toàn bộ 10 container khép đúng trần cứng `4.096 MiB` (không swap) và `2,00` CPU, tách hẳn khỏi `laplaptech-lab`. Scheduler dùng chung giữ tắt và 7 DAG (gồm `laplaptech_pipeline`) vẫn `paused`.
- Kiểm chứng phục hồi đạt: chặn writer thứ 2 qua advisory lock, tiêm lỗi giữa publish `daily` giữ nguyên bản reader cũ, retry/replay idempotent và rollback đủ `19.450` khóa ngày ([recovery.py](infra/rehearsal/recovery.py)); vá lỗi kiểm tra manifest rỗng/trùng/traversal trong [maintenance.py](src/ops/maintenance.py), mở lại `7` schema DuckDB và phát hiện sửa 1 byte qua SHA-256; `pg_dump | pg_restore` sang DB mới mất `41,81s` (`49,70s` gồm đối soát MD5 `14` view + `4` con trỏ) ([restore.py](infra/rehearsal/restore.py)).
- Benchmark nối tiếp Compact 9 task/DAG tại `2026-12-29T04:00:00Z` kèm tải `/api/dashboard` mỗi 3 giây: Hourly `79,01s` (`138,38s` CLI, đỉnh 10 container `1.412,4 MiB`, `40/40` HTTP `200`, `p50=1,180s`, `p95=1,387s`, cold `12,0–12,7s`, thiếu ~35s mẫu khởi tạo đầu); Daily `140,78s` (`199,07s` CLI, đỉnh `1.558,7 MiB`, `50/51` HTTP `200` + `1` client timeout `>20s` khi `web` bị ghim `0,08 CPU`, warm `p50=1,098s`, `p95=1,272s`, cold `11,0–13,3s`). `0` OOM, `0` restart; `14/14` view khớp MD5 kho gốc; `186 FRESH / 0 WARN / 0 STALE / 14 NOT_CONFIGURED`; `10/10` panel Grafana có dữ liệu. Đã dừng `quant-p4` và bật lại 3 dịch vụ giám sát P3.

## 2026-12-29 — P3.1–P3.3, Compact và giám sát

- Đã thêm [profile Compact, Prometheus và Grafana](docs/compact.md). So Hourly rồi Daily trên lake thật tại H 04:00 và D 00:00 UTC, 50 mã. So cùng quota CLI/task, 103,9 → 75,6 giây và 136,3 → 128,3 giây. Giám sát tăng đỉnh RAM. Chưa thử VM độc lập.
- Hai lần publish giữ kết quả nghiệp vụ của 14 view, 16.800 khóa giá giờ và 19.450 khóa ngày. Kiểm 8.400 khóa Radar ở cả hai API, 10 panel Grafana qua datasource. Hai cảnh báo Daily giữ nguyên. Scheduler tắt và không kích hoạt History, Kafka hay dịch vụ cloud.

## 2026-12-29 — P1 kiểm Bronze và P2 tối ưu dbt/Cosmos

- [P1 lúc 03:00 UTC](docs/batch-runtime-20261229.md) giảm dữ liệu chuyển sang Python khi audit và gom kiểm tra các cột bắt buộc. [P2 lúc 04:00 UTC](docs/batch-runtime-p2-20261229.md) giữ Cosmos đến Bronze, chạy các model còn lại theo phụ thuộc trong dbt. Đo lại P1 và P2 cùng mốc trên Docker thật, Hourly 125,6 → 66,4 giây, Daily 199,9 → 138,6 giây.
- 50 mã, 16.800 khóa giá giờ đến 03:00 và 19.450 khóa giá ngày đến 28/12. 14 view khớp dữ liệu nghiệp vụ, 186 chuỗi FRESH, giữ hai cảnh báo Daily. 46 kiểm thử đạt. Lịch vẫn tắt, không chạy History. [Kafka D](docs/kafka_streaming_design.md), Harness và AWS mới ở bước thiết kế.

## 2026-12-29 — P0 kiểm tra phục hồi Bronze và bàn giao Kafka

- Tái hiện trên fixture BTC việc mất cả dataset, mất ngày cũ và cửa sổ nạp ngắn ghi lại một phần ngày bị mất. Khi có cache hợp lệ, writer dừng trước khi thay mốc kiểm kê và watermark. Sau khôi phục, nạp thêm một nến cho đúng 7 khóa giờ. [Giới hạn và cách phục hồi](docs/ingestion_design.md).
- Với snapshot DeFi, cho phép dựng lại ngày bị mất khi có đủ mã đã kiểm. Thử BTC và ETH, lô chỉ có BTC bị chặn, replay trọn archive khớp audit gốc và không gọi API. P5 từ chối ACK thiếu offset hoặc offset âm, chấp nhận offset 0.
- Ruff đạt. Sau khi sửa lỗi chặn khôi phục snapshot trong lần chạy toàn bộ đầu tiên, 61 test chọn lọc về ingestion, P5, DAG và độ mới đều đạt. Web có 6 test API, 37 test frontend và 102 ca trình duyệt trên preview đạt, build thành công. Không chạy DAG thật, broker hay publish lại trong đợt rà soát này.

## 2026-12-28 — Kiểm chứng bản sửa trên Serving lúc 12:00 UTC

- Đã tạo lại riêng API server và DAG processor của Airflow với seed chỉ đọc. Cosmos không còn cảnh báo checksum. Chạy lần lượt Hourly 15/15 và Daily 29/29 bằng CLI với scheduler tắt. Hai DAG dùng batch trực tiếp. Không chạy History.
- Hourly thêm 100 khóa Binance ở 10:00 và 11:00 UTC cho 50 mã, đạt 111.000 nến Bronze. Daily giữ nguyên giá trị nghiệp vụ đến 27/12 và dùng lại snapshot DeFi ngày 28/12. Bản Daily trỏ tới đúng bản Hourly. Reader đối chiếu 14 view Serving, 4/4 nguồn đạt freshness, 186 FRESH, 14 NOT_CONFIGURED, 0 WARN và 0 STALE.
- Daily còn hai cảnh báo dbt về 15 cặp giá chênh trên 1% và 18 ngày thiếu snapshot DeFi. Không dùng dữ liệu lịch sử hồi cứu để lấp ngày thiếu bản chụp.
- [Số đo và giới hạn](docs/batch-runtime-20261228.md#chạy-thật-sau-tối-ưu--1200-utc-ngày-28122026). Hourly từ 130,9 xuống 102,0 giây, Daily từ 225,4 xuống 221,8 giây. Lượt Hourly đầu bù 5 giờ, lượt sau bù 2 giờ. Mỗi mốc chỉ đo một lần.

## 2026-12-28 — Tối ưu Hourly và sửa độ trễ nến ngày

- [Đối chứng trên bản sao](docs/batch-runtime-20261228.md#kiểm-tra-bản-sửa-trên-bản-sao-sau-hai-lượt-thật) tại 10:00 UTC. Trung vị audit Bronze từ 14,94 xuống 3,39 giây, refresh Ops từ 7,82 xuống 4,71 giây. Hourly bỏ truy vấn metadata OKX, so SHA-256 từng file với kết quả ingest và dùng lại cache phân tích dbt. Daily giữ kiểm toán độc lập.
- Binance và OKX 1D tính tuổi từ lúc đóng. Trên bản sao của 200 chuỗi, 97 WARN về FRESH, 14 chuỗi ngoài cấu hình giữ nguyên. Giữ ngưỡng 30/48 giờ. Hai cảnh báo kiểm thử về giá và snapshot vẫn còn.
- Kiểm tra đạt 169 test offline và 5 test Serving trên PostgreSQL 16 tạm. Trên Docker, 4/4 nguồn đạt freshness, 107/107 test Hourly và 34/34 kiểm tra Ops đạt. Daily có 362 đạt và 2 cảnh báo. Manifest dbt 1.12.6 khớp code đóng gói. Parser Cosmos 1.15.1 thử với mount CSV chỉ đọc hết cảnh báo seed.
- Đã cập nhật image local riêng của Crypto. Khi quay lại bản cũ, dùng đồng bộ DAG, manifest và image vì CLI cũ chưa có `--verify-cache`. Chưa tạo lại các dịch vụ Airflow chung, chạy lại DAG thật hoặc cập nhật Serving. Scheduler vẫn tắt. P5 tiếp tục chạy thử trên kho riêng khi được yêu cầu.

## 2026-12-28 — Nghiệm thu Hourly và Daily với scheduler tắt

- [Báo cáo và giới hạn phép đo](docs/batch-runtime-20261228.md). DAG thật chạy nối tiếp trên Docker bằng CLI Airflow. Hourly 15/15 task trong 130,9 giây, Daily 29/29 trong 225,4 giây tính từ task đầu đến hết publish. CPU Windows trung bình 29,6% và 21,4%. RAM khả dụng thấp nhất 572 và 2.003 MiB. Giữ chạy tuần tự.
- Cutoff giờ 10:00 UTC, giá ngày đến hết 27/12. Thêm 250 khóa giờ, không thay đổi giá ngày, dùng lại snapshot 28/12. Cả 14 view khớp số dòng trong release, không trùng khóa. Daily trỏ đúng Hourly. Web nhận 8.400 dòng flow và 50 baseline READY.
- Daily còn hai cảnh báo dbt về 15 cặp giá và 18 ngày thiếu snapshot. Ops báo 97 WARN do tuổi nến ngày tính từ giờ mở, không có chuỗi STALE. Không bật scheduler hay thay trạng thái pause.
- Đã đo P5 riêng trên Docker và thử phục hồi trên kho cô lập. Hai DAG thật vẫn dùng batch trực tiếp. Chức năng xem P5 trên web chỉ minh họa. Cấu hình VS Code giới hạn dự án dbt trong `dbt/`, còn một bridge sau restart và sau lượt đo.

## 2026-12-28 — Dừng luồng 5 phút và chuyển hướng sang Batch + Kafka

- Bỏ ba worker và lệnh tạo topic nến khỏi runtime. Redpanda giữ profile tùy chọn `kafka`, không xóa volume. Không áp dụng DDL xóa bảng. Dữ liệu PostgreSQL cũ không còn là phụ thuộc của web.
- Radar dùng mức nền giờ 7 ngày. Quant giữ các trang batch. Kiểm tra 24 test Python, 3 test JavaScript, 36 test frontend và 12 test Chrome preview trên desktop/mobile.
- Mã thử nghiệm và migration 004 được lưu ngoài Git ở `.local/retired-5m-20261228/` trên máy thực hiện. Các mục P2/P3 dưới đây ghi nhận kết quả trước khi dọn.
- [Kế hoạch mới](tasks/batch-kafka-plan.md) ưu tiên Kafka cho batch trên fixture rồi mới thử AWS. Chưa chạy các bước này.

## 2026-12-28 — P3 local · Radar và Quant 5 phút

- Worker `src/streaming/radar.py` đọc Parquet riêng, ghi qua migration `004_radar_5m.sql`. Web Serving có `#radar` và `#pulse`. Giữ scheduler tắt. Không đổi dữ liệu batch, không gửi thông báo ngoài.
- Khởi tạo 4.032 dòng từ 21/12 06:55 đến 28/12 06:50 UTC, 135 cảnh báo lịch sử, chạy lại ghi thêm 0. Hai mốc đóng 07:00 và 07:05 UTC từ WebSocket thêm 4 dòng, 0 cảnh báo mới. Nhật ký sau commit cách giờ đóng 2,61 và 4,63 giây. Tổng 4.036 khóa, 6 mốc mỗi mã đủ nền 90D. Đối soát độc lập 20 trường/mã trên cả hai kỳ từ Parquet với Serving.
- Docker local, lấy mẫu khoảng 1 giây từ 06:57:20 đến 07:05:28 UTC. RAM trừ inactive file, CPU theo chênh lệch thời gian xử lý, 100% bằng một lõi. Đỉnh là giá trị quan sát. Tách web vì có build lại giữa phiên.

| Nhóm container | RAM TB / đỉnh (MiB) | CPU TB / đỉnh |
| --- | ---: | ---: |
| Redpanda + producer + consumer | 240,18 / 252,42 | 1,81% / 19,24% |
| Radar | 36,74 / 64,18 | 0,38% / 47,48% |
| Cả bốn cùng thời điểm | 276,93 / 304,45 | 2,19% / 48,45% |
| Web Serving riêng, 88 giây cuối | 84,70 / 104,90 | 3,70% / 46,78% |

31 kiểm thử Python liên quan, 37 kiểm thử frontend và build đạt. Chrome 390 và 1.440 px đọc 576 nến, 100 cảnh báo, đổi được các kỳ nền và chỉ số. Chưa đo tải dài hạn hay hiệu quả dự báo của ngưỡng.

## 2026-12-28 — P2 · Binance Spot BTCUSDT và ETHUSDT 5 phút

[Hợp đồng](docs/kafka_streaming_design.md) · [Runbook](docs/docker-local.md#broker-kafka-tùy-chọn). REST lấy 52 trang trong `[2026-09-29 06:35, 2026-12-28 06:35)` UTC. Đối chiếu SHA-256 phản hồi, từng khóa và 9 trường số của 51.840 nến. Gộp mỗi 12 nến theo giờ UTC khớp 2.158 nến 1H mỗi cặp trên phần giao với Bronze. Không đổi universe hay watermark batch.

Khi đóng lúc 06:40, producer từ chối frame. Ghi nhận đồng hồ Docker chậm khoảng 330 ms so với sự kiện Binance. REST tự bù hai nến. Đã thêm ca hồi quy và chờ qua biên cục bộ tối đa 2 giây. Sau khi tạo lại worker, kiểm 25.920 khóa mỗi cặp và không ghi trùng. Lúc 06:45 cả hai nến đi qua WS → Redpanda → Parquet, khớp REST và lag về 0. Tổng 51.844 khóa, khoảng 8,35 MB gồm Parquet và bằng chứng REST. 110 unit test Python đạt.

| Phạm vi Docker | Khoảng đo | Đỉnh RAM quan sát | CPU trung bình (% một lõi) |
|---|---:|---:|---:|
| Backfill, riêng container chạy một lần | 38 s | 99,67 MiB | 24,25% |
| Hai worker bản sửa + Redpanda đang chạy | 235 s | 283,60 MiB | 3,29% |
| Cùng lượt, bỏ 30 s đầu | 205 s | 282,05 MiB | 1,62% |

Lấy mẫu Docker khoảng mỗi giây, RAM trừ inactive file cache, CPU tính bằng chênh lệch CPU tích lũy chia thời gian. Có 220 mẫu đủ cả ba container trong lượt 235 giây, một số lần đọc thiếu mẫu. Số đo không gồm batch và web. Chưa đo tải chạy đồng thời, độ bền 24 giờ hoặc cảnh báo P3. Đã dừng hai worker và broker sau thử nghiệm, giữ volume và `.local/stream-5m/`. Scheduler tắt, sáu DAG Crypto và hai DAG LapLapTech paused.

## 2026-12-28 — Tách lịch sử DefiLlama và kiểm chứng sáu DAG local

**Phạm vi.** Airflow chạy thủ công Daily, History, Hourly và Watchdog qua Docker. Scheduler giữ tắt, cả sáu DAG Crypto vẫn paused. Số liệu dưới đây thuộc các lượt chạy trước khi siết kiểm tra khóa snapshot và tên ràng buộc SQL trong lần rà soát code.

- **Daily.** Các lượt trước gặp lỗi đọc quá hạn ở API bulk. Lượt 03:22 UTC đạt 29/29 task, dùng lại snapshot ngày 28/12 có 50 mã. Kiểm độc lập trong container tạm nhận đủ bốn phản hồi HTTP 200 ngay lần đầu. dbt đạt 362/364, còn 15 cặp giá lệch trên 1% và ba khoảng thiếu snapshot thực thu (18 ngày). Freshness nguồn giờ lúc này còn WARN.
- **History.** [DAG riêng](infra/dags/crypto_quant_defillama_history.py) đạt 3/3 task cho D = 28/12, dùng lại bộ đã kiểm 236 checksum. Lượt tải mới cô lập nhận 117 phản hồi trong 244,76 giây, không retry. 5.950 khóa đầu vào gồm 29 ngày đệm. Serving và web có 4.500 khóa `(symbol, metric_date)` trong `[2026-09-29, 2026-12-28)`, 3.510 có ít nhất một chỉ số và 3.317 đủ cả ba. Tổng TVL ngày cuối, phí và doanh thu trong cửa sổ khớp lake.
- **Hourly.** Cắt tại 03:00 UTC, đạt 15/15 task. Trong 300 nến đọc lại có 100 khóa mới (01 và 02 giờ × 50 mã), 200 khóa cập nhật metadata. Giá đóng, giá trị giao dịch và dòng ròng của 100 nến mới khớp Serving. 107 kiểm thử giờ và 34 mục Ops đạt. Baseline đủ 168 giờ cho 50 mã.
- **Watchdog.** Lúc 03:35 UTC, bốn nguồn đạt freshness, 186 chuỗi FRESH, 0 WARN, 0 STALE, 14 ngoài cấu hình (3 OKX, 11 DeFi). QuantVision trả HTTP 200, có 50 nến mở lúc 02:00 UTC. [Cách đối chiếu](docs/docker-local.md) và [giới hạn khi chạy lại](docs/airflow_orchestration_design.md). Bằng chứng local nằm trong `.local/airflow-test/` và báo cáo ingestion `20261228T033252-41a87b9e8c`.

## 2026-12-27 — Rà soát 2 cảnh báo `main_audit`, bổ sung CI Silver/Gold/Idempotency & dọn tài liệu

**Đã đối soát chỉ đọc (0 HTTP, không sửa lake/state/Serving) và khóa kiểm thử hồi quy CI.** Chi tiết bằng chứng trong [báo cáo rà soát cảnh báo 27/12](docs/reports/data-quality-warnings-review-2026-12-27.md).

- **Lệch giá Binance/OKX (`assert_binance_okx_close_diff`)** · Hiện ghi nhận `15 / 17.982` cặp (`0,083%`) vượt `1%` (`12` `METIS`, `2` `TRX`, `1` `ZK`), gồm 2 cặp `RECENT` của `METIS` ngày `26/12` (`5,731%`: Binance `1.710` vs OKX `1.808`) và `24/12` (`1,034%`: Binance `1.740` vs OKX `1.758`). Kiểm tra trực tiếp Raw `.jsonl.gz` (`SHA-256` khớp 100%) và rollup 24 nến `1h` Binance khớp từng chữ số; chênh lệch do sổ lệnh `METIS-USDT` trên OKX mỏng hơn `8×–15×` quanh mốc đóng `00:00 UTC`. Giữ Binance làm nguồn chính và giữ cảnh báo minh bạch (`severity=warn`).
- **Khoảng trống snapshot DefiLlama (`assert_defillama_snapshot_gaps`)** · Xác nhận 5 ngày thu thực (`05, 12, 24, 26, 27/12`, `32` tệp Raw, `250` dòng) và `0` bản chụp chờ nhập cho `18` ngày thiếu (`06–11`, `13–23`, `25/12`). Giữ nguyên `NULL`/gap, không chép ngược `fact_defillama_history` vào `fact_protocol_fundamental`.
- **Kiểm thử hồi quy CI & Idempotency** · Bổ sung [test_dbt_silver.py](tests/integration/test_dbt_silver.py), [test_dbt_gold_and_freshness.py](tests/integration/test_dbt_gold_and_freshness.py) và [scripts/check_idempotency.py](scripts/check_idempotency.py) (đối chiếu 2 lượt full-refresh + 1 lượt incremental và phát hiện tráo/thiếu/lệch `invocation_id` trên manifest). Đồng bộ [tasks/roadmap.md](tasks/roadmap.md), [tasks/todo.md](tasks/todo.md) và lập kế hoạch [tasks/phase2-streaming-plan.md](tasks/phase2-streaming-plan.md).

## 2026-12-27 — Lịch sử DefiLlama 90 ngày trong DAG Daily

**Đã triển khai và kiểm chứng trên Docker local.** [Daily](infra/dags/crypto_quant_batch_daily.py) chạy `ingest_defillama_history` sau `dbt_daily_tests`, rồi `dbt_defillama_history` trước `publish_daily`. Lượt này chạy riêng ba task đó bằng Airflow, giữ scheduler tắt và các DAG Crypto tạm dừng. Cron Daily vẫn là 00:15 UTC.

- **Nguồn và kỳ dữ liệu** · [Bước nạp](src/ingestion/defillama_history.py) thu 117 phản hồi DefiLlama cho TVL, phí và doanh thu bằng USD. Đã kiểm checksum 236 tệp theo `.local/phase1a/2026-12-05/lake/history/defillama/2026-12-27/manifest.json`. Đầu vào có 5.950 khóa `(symbol, metric_date)` trong 119 ngày, gồm 29 ngày để tính tổng trượt. Cả 5.900 khóa giao với bản trước giữ nguyên.
- **Gold và Serving** · [Kiểm tra dbt](dbt/tests/assert_defillama_history.sql) đạt. Đã đối chiếu 18.000 tổng trượt 7 và 30 ngày. Bản Daily `daily-20261227T040000Z-d27feb7a9d23` có 4.500 khóa duy nhất trong khoảng UTC `[2026-09-28, 2026-12-27)`, giữ nguyên 4.450 dòng cũ và thêm 50 dòng ngày 26/12. Có 3.510 khóa có ít nhất một chỉ số và 3.321 khóa đủ cả ba. Hourly và Ops giữ nguyên phiên bản.
- **Độ phủ** · Ngày 26/12 có 37 mã đủ ba chỉ số, ONDO thiếu TVL, METIS thiếu doanh thu và 11 mã chưa ánh xạ. Giữ NULL cho chỉ số thiếu. Lịch sử hồi cứu tách riêng với 250 dòng snapshot thực thu trong 5 ngày, vẫn còn 18 ngày thiếu snapshot. Khi chuyển ngày, các dòng cũ có cùng ánh xạ được giữ nguyên nên dữ liệu nguồn cập nhật muộn chưa tự thay thế giá trị đã lưu.
- **Kiểm chứng** · 142 kiểm thử Python đạt, 4 bỏ qua. Chạy lại 13 kiểm thử liên quan khi rà soát, tất cả đạt. Đối chiếu khóa và các cột chung của 14 view Serving với Gold và Ops, không phát hiện sai khác. QuantVision hiển thị 90 ngày và số liệu ngày đầu, ngày cuối khớp API. Xem [quy trình chạy lại](docs/airflow_orchestration_design.md#lịch-sử-defillama-chạy-riêng-lúc-0145-utc).

## 2026-12-26 — Chốt sổ lúc 14:55 giờ Việt Nam

**Đã kiểm chứng đến 07:00 UTC, không bao gồm nến mở lúc 07:00.** Lượt Hourly 07:05 đã nạp đủ 50 mã. Không gọi lại API nguồn, không ghi lại snapshot DeFi và không thay đổi watermark. DAG thủ công `crypto_quant_close_20261226` chạy qua Docker từ 07:53:47 đến 07:55:33 UTC. Ba bước audit Bronze, kiểm độ mới và dựng lại Gold đều đạt ngay lần đầu. Đã tạm dừng và đưa DAG này ra khỏi thư mục quét, giữ nguyên lịch hiện hữu.

- **Raw và Bronze** · Kiểm checksum 1.602 tệp Raw và tham chiếu từ Bronze. Cả 4 dataset không trùng khóa, không sai phân vùng. Toàn bộ 4.392 tệp lake giữ nguyên checksum trước và sau lượt chốt.
- **Giá** · Binance 1H có 108.350 nến, gồm 108.000 nến trong 90 ngày đã đóng và 350 nến mở từ 00:00 đến 06:00 UTC ngày 26/12. Đối chiếu hai chiều với Bronze không có sai khác. Gộp giờ khớp 4.500/4.500 cặp mã–ngày. Binance 1D có 19.300 nến, OKX 1D có 17.935 nến đến hết 25/12.
- **DeFi** · Giữ 200 snapshot thực thu riêng với 4.500 dòng lịch sử hồi cứu. Trong 3.510 cặp mã–ngày có dữ liệu, 3.320 cặp đủ TVL, phí và doanh thu. Đối chiếu đạt 18.000 tổng cuộn 7/30 ngày.
- **dbt và Ops** · Chạy `dbt build --full-refresh` trên bản sao dưới khóa ghi, kiểm trước khi thay Gold. 403/405 mục đạt, 2 cảnh báo, 0 lỗi hoặc bỏ qua. Có 14 cặp giá lệch trên 1% và 3 khoảng thiếu snapshot thực thu tổng cộng 18 ngày. Cả 4 nguồn đạt kiểm tra theo thời điểm nạp. Ops `HEALTHY`, 89 chuỗi fresh, 97 warn, 0 stale và 14 ngoài cấu hình. Cả 97 chuỗi ngày đều có nến 25/12, tuổi tính từ giờ mở là 31 giờ, vượt ngưỡng cảnh báo 30 giờ.
- **Nghiệm thu** · 119 kiểm thử Python đạt. 12 tập dữ liệu lấy từ Gold trên QuantVision khớp bản vừa dựng. Không publish sang Serving. Lake và catalog Gold sau rebuild chiếm 294,34 MB (209,66 + 84,68 MB), chưa tính backup. Bằng chứng nằm trong `.local/close-20261226/proof/`, bản sao trước lượt chốt nằm tại `.local/close-20261226/before/` và `.local/close-20261226/crypto_quant_gold.duckdb`.

## 2026-12-26 — P1 · Binance 1H và lịch sử DefiLlama trong 90 ngày UTC

**Nghiệm thu đạt với 2 cảnh báo dbt.** Cửa sổ `[2026-09-27, 2026-12-26)` gồm 90 ngày đã đóng. Chốt kiểm tra lúc 06:00 UTC ngày 26/12. Lake và DuckDB Gold tăng từ **180,57 lên 271,16 MB** (+90,58 MB tính trên số byte gốc, 1 MB = 1.000.000 byte). Lake chiếm 207,70 MB, gồm 39,51 MB lịch sử DeFi riêng. Gold chiếm 63,45 MB. Loại trừ backup, fixture, catalog Silver riêng và dung lượng dịch vụ dùng chung.

| Nguồn | Kết quả đối soát |
|---|---|
| Binance 1H | Bù `[2026-09-27 00:00, 2026-11-28 02:00)` thêm 1.490 giờ × 50 mã = **74.500** nến. Giữ nguyên 33.800 dòng cũ và watermark 05:00 UTC ngày 26/12 của cả 50 mã. Đủ 108.000 nến trong 90 ngày và 300 nến sau cửa sổ, tổng 108.300. |
| Binance 1D | 19.300 nến của 50 mã, 386 ngày từ 05/12/2025 đến 25/12/2026. Gộp 24 nến giờ khớp cả 4.500 cặp mã–ngày về OHLC, hai loại volume và số giao dịch. |
| OKX 1D | 17.935 nến. 46 mã đủ 386 ngày, TAO có 179 ngày từ 30/06/2026, 3 mã ngoài cấu hình. Cả hai nguồn 1D giữ nguyên SHA-256 của 1.658 tệp Raw/Bronze. So sánh hai chiều ở Silver và bảng Gold giá ngày đều không có dòng khác biệt. |
| DefiLlama snapshot | Giữ nguyên 200 dòng của 50 mã ngày 05, 12, 24 và 26/12, cả 32 tệp Raw/Bronze và bảng Gold snapshot. |

### Lịch sử DeFi phục vụ nghiên cứu

- Thu 117 phản hồi từ `api.llama.fi` theo seed. TVL lấy theo chain hoặc protocol, phí và doanh thu dùng `dailyFees` và `dailyRevenue`. Ngày chỉ số là `metric_date` UTC. Dữ liệu được tải hồi cứu ngày 26/12, có thể đã được nguồn điều chỉnh. Không ghép vào snapshot hay điểm screener tại thời điểm quá khứ.
- `lake/history/defillama/2026-12-26/` lưu phản hồi nén, thông tin nguồn, checksum, seed và Parquet 5.950 dòng, gồm 29 ngày từ 29/08 để tính tổng cuộn. Model [fact_defillama_history](dbt/models/gold/fact_defillama_history.sql) và [test đi kèm](dbt/tests/assert_defillama_history.sql) bật khi truyền biến dbt `defillama_history_end` bằng chuỗi `2026-12-26`. Lịch thường ngày không tự chạy lại phần này.
- `main_gold.fact_defillama_history` có **4.500 khóa** `(symbol, metric_date)`. 39 mã có quan sát mỗi ngày (3.510 khóa), 11 mã chưa có mapping (990 khóa `unmapped`). 3.320 khóa đủ cả 3 chỉ số, tương ứng 33 mã đủ bộ suốt 90 ngày và một số ngày của các mã khác. TVL có 3.420 giá trị, phí 3.507 và doanh thu 3.410.
- ONDO trả chuỗi TVL rỗng, METIS trả HTTP 400 cho doanh thu. Thiếu phí và doanh thu ở DOT ngày 25/12, ATOM ngày 01/12 và FIL ngày 20/10. IMX thiếu doanh thu 27/09–03/10. Giữ NULL kèm lý do, giữ nguyên TVL 0 do nguồn trả về cho DOT. Khi dùng RUNE cần phân biệt TVL của `thorchain-dex` với phí của `thorchain`.
- Replay từ bản thu cho ra Parquet giống từng byte. Đã đối chiếu độc lập 18.000 kết quả tổng 7/30 ngày của phí và doanh thu, kể cả NULL khi thiếu ngày.

### Chạy và nghiệm thu

- Hai DAG thủ công `crypto_quant_p1_candles` và `crypto_quant_p1_build` chạy thành công qua pool Airflow trên Docker. Ingestion `20261226T064222-326eb9470a`, prefix `p1a50_`, 50/50 mã OK. Đã dừng và đưa hai DAG tạm ra khỏi thư mục quét. Giữ nguyên lịch chung và trạng thái các DAG đang dùng. Không publish sang Serving.
- Xác minh checksum 1.550 tệp Raw của pipeline chính và đối chiếu tham chiếu từ Bronze. Audit cả 4 dataset không có khóa trùng hay sai phân vùng. Freshness đạt, Ops `HEALTHY` với 186 chuỗi fresh, 14 ngoài cấu hình. Giá giờ và order flow đều 108.300 dòng, không thiếu giờ hay sai lợi suất ở điểm nối.
- `dbt build --full-refresh` trên bản sao catalog dưới khóa ghi, kiểm tra trước khi thay Gold. **403 đạt, 2 cảnh báo, 0 lỗi, 0 bỏ qua** trong 405 mục. Hai cảnh báo gồm 14/17.935 cặp giá lệch trên 1% (gần nhất METIS ngày 24/12, 1,034%) và 18 ngày thiếu snapshot thực thu (06–11/12, 13–23/12, 25/12). Kiểm thử Python `tests/unit` và `tests/integration` đạt 118/118, 1 cảnh báo.
- Bằng chứng local tại `.local/p1-20261226/proof/` gồm `audit.json`, `reconciliation.json`, `run_results.json`, `verified.json`, `acceptance.json` và `tests.txt`. Bản sao trước P1 trong `.local/p1-20261226/before/` và `.local/p1-20261226/crypto_quant_gold.duckdb`. Đây là bản sao tệp, không bao gồm state PostgreSQL.

## 2026-12-24 — Bù nến cho 50 mã và build lại đến Gold

**Bronze tăng từ 53.177 lên 68.491 dòng.** Đã rà từng mã từ đầu lịch sử trong lake. Nến liên tục trong phạm vi niêm yết và ánh xạ của từng sàn. Mốc chốt là 04:00 UTC ngày 24/12 (11:00 giờ Việt Nam). Docker CLI dùng database `crypto_quant_dev`, prefix `p1a50_`, scheduler chung giữ tắt và DAG Crypto vẫn paused.

| Nguồn | Khoảng bổ sung UTC | Thêm | Tổng dòng | Độ phủ |
|---|---|---:|---:|---|
| Binance 1h | [12/12 10:00, 24/12 04:00) | 14.100 | 31.300 | 50 mã từ 28/11/2026 02:00 |
| Binance 1d | [12/12, 24/12) | 600 | 19.200 | 50 mã từ 05/12/2025 |
| OKX 1d | [12/12, 24/12) | 564 | 17.841 | 47 mã, TAO từ lúc niêm yết. CAKE, FET, RUNE chưa cấu hình |
| DefiLlama | 24/12 | 50 | 150 | Chỉ có snapshot ngày 05, 12 và 24/12/2026 |

- **Ingestion.** Run giờ `20261224T044357-d493b25c92` và ngày `20261224T044444-2414f079f6`. 11 phản hồi HTTP 429 đều được thử lại thành công. Kiểm SHA-256 của 849 payload Raw. Cả 197 watermark khớp dữ liệu. Hai lượt replay cô lập từ Raw khớp kết quả, lượt hai không thêm hay đổi dòng. Cả 1.250 nhóm đủ 24 nến giờ khớp nến ngày, gồm 600 nhóm mới.
- **dbt và DuckDB.** 30 test tích hợp và 7 unit test dbt đạt. Sau khi đồng bộ `fundamental_freshness`, mốc ngày đóng `< utc_date(reference_utc())` cho correlation, mốc giờ đóng cho `asset_baseline_7d` và schema `main_audit`, hai lần full build cùng một lần incremental đều đạt 374/376 mục xanh, 2 cảnh báo lưu trong `main_audit`, 0 lỗi, khớp từng dòng qua 18 bảng vật lý. Đã cập nhật `.local/duckdb/crypto_quant_gold.duckdb` (798 file Parquet Bronze giữ nguyên SHA-256). Cả 50 baseline đều đủ 168 giờ (`READY`). Chưa xuất sang Serving.
- **Cần theo dõi.** `main_audit.assert_binance_okx_close_diff` ghi 13/17.841 cặp lệch giá đóng cửa trên 1%, trong đó nhóm `RECENT` (5 ngày cuối) có 1 cặp là METIS ngày 20/12, Binance 1,670 và OKX 1,688 (1,08%, `higher_close_venue=OKX`). Giữ nguyên giá của từng sàn.
- **Giới hạn DeFi.** `main_audit.assert_defillama_snapshot_gaps` ghi 2 khoảng trống (06–11/12 gồm 6 ngày và 13–23/12 gồm 11 ngày, tổng 17 ngày). API snapshot hiện tại không khôi phục được trạng thái đã bỏ lỡ. Ngày 24/12 có 30 mã `FULL`, 8 `PARTIAL`, 1 `UNAVAILABLE` và 11 `NON_DEFI_OR_UNMAPPED`. Tại ngày chốt 23/12, `screener_score` (32 cột) gắn `STALE` cho 39 mã dùng snapshot 12/12 cũ 11 ngày (`> fundamental_max_age_days=1`) và `NOT_APPLICABLE` cho 11 mã ngoài DeFi, nên loại metric DeFi cũ khỏi điểm và tổng ngành (`0 RANKED`, `50 PARTIAL`); kiểm chứng replay tại `as_of_utc=2026-12-13T04:00:00Z` khớp ngày đóng 12/12 với đủ 50/50 beta & alpha, `39 FRESH`, `30 RANKED` và `20 PARTIAL`.

Bằng chứng local trong `.local/catchup-20261224/` gồm `reconciliation.txt`, `replay.log`, `build-1.log` đến `build-3.log` và bản sao Gold trước khi cập nhật `original.duckdb`. Lake nằm tại `.local/phase1a/2026-12-05/lake`.

## 2026-12-12 — Bù tiếp từ 08/12 đến nến đã đóng lúc 10:00 UTC

**Thêm 5.588 nến và 50 snapshot, nâng tổng số lên 53.177 dòng Bronze.** Docker CLI chạy trên lake `.local/phase1a/2026-12-05/lake`, database `crypto_quant_dev`, prefix `p1a50_`. Scheduler chung giữ tắt, DAG Crypto vẫn paused. Hai lượt dùng `--from` ngay sau watermark và `--to 2026-12-12T10:00:00Z`. Không lấy nến đang mở.

| Dataset | Dữ liệu mới theo UTC | Mã | Trước | Thêm | Sau |
|---|---|---:|---:|---:|---:|
| Binance 1h | 08/12 02:00 đến hết nến mở 12/12 09:00 | 50 | 12.000 | 5.200 | 17.200 |
| Binance 1d | 08–11/12 | 50 | 18.400 | 200 | 18.600 |
| OKX 1Dutc | 08–11/12 | 47 | 17.089 | 188 | 17.277 |
| DefiLlama | Snapshot nhận 12/12 | 50 | 50 | 50 | 100 |

- **Thực thi.** `hourly` chạy với ID `20261212T104401-9fea9c5e58`, `daily` với ID `20261212T104427-c5fe8d774c`. 197 tác vụ thành công, 3 mã OKX chưa cấu hình là CAKE, RUNE và FET. Trong 164 phản hồi mới có 155 HTTP 200 và 9 HTTP 429 của OKX. Các lần thử lại đều thành công.
- **Raw và Bronze.** 683/683 Raw khớp SHA-256. Đối chiếu 407.339 giá trị giá và khối lượng trực tiếp với Raw, 197/197 watermark khớp mốc cuối. Không có khóa trùng, sai partition, đứt chuỗi nến hay dòng cũ bị thay đổi. Không có dòng mới bị cách ly.
- **Giá.** Cả 650 ngày-mã đủ 24 giờ trên Binance, gồm 200 ngày-mã mới, khớp nến ngày trong sai số tuyệt đối `1e-8`. Không cặp nào trong 188 cặp mới lệch trên 1% giữa hai sàn. Lớn nhất là METIS ngày 09/12, lệch 0,452% so với Binance. Toàn kỳ vẫn còn 12/17.277 cặp vượt ngưỡng.
- **DefiLlama.** Lượt ngày vẫn ở mức `review_required`. Snapshot 12/12 có 243/350 chỉ số đầy đủ, 77 chưa cấu hình, 25 thiếu một phần, 4 thiếu nguồn (TVL DOT và ba kỳ doanh thu METIS), 1 không có giá trị (TVL ONDO). Giữ NULL cho tổng thiếu. Lake có hai ngày nhận 05/12 và 12/12, thiếu 06–11/12. Không gán ngược snapshot mới.
- **Kiểm thử.** Ruff đạt, 63/63 pytest đạt. Hai lần `dbt build --target dev --select tag:bronze` trên Windows đều đạt 4 view và 39 test. So toàn bộ cột theo hai chiều với Parquet không lệch dòng, hash 761 file không đổi. Replay hai archive trên bản sao, dùng state trong bộ nhớ và chặn HTTP. Lần đầu khớp hash nghiệp vụ cùng watermark thật, lần hai không thêm hoặc sửa dòng.

Bằng chứng trên máy nằm trong `.local/catchup-20261212/` gồm `reconciliation.txt`, `replay.log`, `target-1/run_results.json`, `target-2/run_results.json` và bản sao Bronze trước khi bù trong `before/`. Raw, Parquet, DuckDB và thông tin đăng nhập nằm ngoài Git.

## 2026-12-12 — Bù 72 giờ nến và đối soát Raw → Bronze → dbt

**Đạt kiểm tra kỹ thuật, còn một chênh giá mới cần xem xét.** *(Sơ đồ Excalidraw cũ của mốc 12/12 đã gỡ; xem [thư viện sơ đồ hiện hành](docs/diagrams/c4-suite/README.md)).* CLI Docker chạy tuần tự trên lake `.local/phase1a/2026-12-05/lake`, PostgreSQL `crypto_quant_dev`, prefix `p1a50_`. Scheduler chung tắt. Ba lượt `backfill` bắt đầu ngay sau nến cuối từng chuỗi và dừng đúng ba ngày sau đó.

| Dataset | Khoảng UTC tháng 12/2026, không gồm mốc cuối | Mã | Trước | Thêm | Sau | Run ID |
|---|---|---:|---:|---:|---:|---|
| Binance 1h | 05/12 02:00 → 08/12 02:00 | 50 | 8.400 | 3.600 | 12.000 | `20261212T102932-817d2b4166` |
| Binance 1d | 05/12 00:00 → 08/12 00:00 | 50 | 18.250 | 150 | 18.400 | `20261212T103000-627553282f` |
| OKX 1Dutc | 05/12 00:00 → 08/12 00:00 | 47 | 16.948 | 141 | 17.089 | `20261212T103027-0cb36bab1b` |
| DefiLlama | Snapshot nhận ngày 05/12 | 50 | 50 | 0 | 50 | Giữ nguyên |

- **Nguồn.** 147/147 chuỗi cấu hình đủ nến đóng. OKX không cấu hình CAKE, RUNE, FET. Trong 163 phản hồi mới có 153 HTTP 200 và 10 HTTP 429 từ OKX, retry thành công. Cả 519 Raw khớp SHA-256 với manifest. Raw chia theo ngày nhận 12/12, nến Bronze theo ngày mở UTC.
- **Toàn lake.** 47.489 nến và 50 snapshot. Đối chiếu 362.823 giá trị giá và khối lượng với Raw, 0 sai khác. Không trùng khóa, sai partition hay đứt chuỗi từ nến đầu đến nến cuối từng mã. 197/197 watermark khớp mốc cuối tương ứng. Mọi dòng trước backfill còn nguyên.
- **Chất lượng.** Tổng hợp Binance 1h → 1d khớp cả 450 ngày-mã đủ 24 giờ, gồm 150 ngày-mã vừa hoàn thành, sai số tuyệt đối tối đa cho phép `1e-8`. Trong 141 cặp ngày mới có một cặp lệch trên 1% so với giá đóng Binance. METIS ngày 06/12 đóng ở 1,840 USDT trên Binance và 1,815 trên OKX, lệch 1,3587%. Giữ cả hai giá. Lũy kế 12/17.089 cặp vượt ngưỡng.
- **Kiểm thử.** 63/63 pytest đạt. Phát lại ba archive hai lần trên bản sao với state trong bộ nhớ và HTTP bị chặn. Lần đầu tái tạo đúng bốn hash nghiệp vụ, lần hai không thêm hoặc sửa dòng. Không replay vào PostgreSQL thật. `dbt build --target dev --select tag:bronze` chạy hai lần trên Windows và một lần trong Docker, mỗi lần đạt 4 view và 39 test. Đối soát hai chiều toàn bộ cột trên Windows không lệch dòng nào. Hash 748 file Parquet giữ nguyên qua hai lượt build.
- **Giới hạn.** DefiLlama chỉ phản ánh lúc nhận. Thiếu snapshot 06–07/12 trong ba ngày lịch đã bù, không lấy snapshot hiện tại để gán ngược. Bản 05/12 có 243/350 metric đầy đủ. Silver và Gold còn là file trống. Chưa kéo tiếp từ 08/12 02:00 cho nến giờ và từ 08/12 00:00 cho nến ngày.

Bằng chứng local nằm tại `.local/check-20261212/` gồm `before/`, `reconciliation.txt`, `replay.log`, `target-{1,2}/run_results.json` và `docker/target/run_results.json`. Lake lưu `.runs/<run_id>/` và `reports/<run_id>.json`. Script `verify_phase1a.py` đã đạt trước khi bù và chỉ kiểm bộ nghiệm thu cố định 05/12.

## 2026-12-06 — Nghiệm thu bốn view dbt Bronze

Commit `2518c7d` đạt 63 test offline. Hai lượt build trên lake đã lưu ngày 05/12 đều đạt 4 model và 39 test dbt. Đối soát toàn bộ cột theo hai chiều cho 8.400 nến Binance giờ, 18.250 nến Binance ngày, 16.948 nến OKX ngày và 50 snapshot DefiLlama có 0 dòng lệch. Checksum của 739 file Parquet giữ nguyên. Fixture bắt được venue NULL, trùng khóa, sai ngày partition và thiếu cột. [Lệnh kiểm và phạm vi](docs/dbt/README.md#2-bronze-đọc-parquet-như-thế-nào)

## 2026-12-06 — Version/lịch sử danh mục và hướng dẫn Raw, dbt Bronze/Silver

**Đã thêm version danh mục vào ingestion và kiểm ba case thành viên mới/rời/quay lại.** Không đổi seed 50 mã thật, không gọi API live hoặc sửa bộ Raw/Bronze thị trường ngày 05/12 trong lượt này.

### Hợp đồng và implementation

- `src/ingestion/universe.py` tạo snapshot `uv1_<SHA-256>` từ nội dung/mapping đã sort. Đảo thứ tự seed không tạo version mới; đổi nội dung tạo version mới. File snapshot ở `lake/universe/versions/<version>.json` bất biến và được dùng lại khi nội dung quay về bản cũ.
- Loader kiểm đủ 50 active **trước** filter `--symbols`; chạy riêng BTC vẫn lưu full snapshot 50. Snapshot thiếu/duplicate/tampered bị từ chối. CLI replay lấy scope từ archive, chọn được mã hiện đã inactive; không phụ thuộc current seed để xác nhận mã archive.
- Migration `002_universe_history.sql` thêm `state.<prefix>universe_version`, `universe_selection` và view `universe_membership`. Mỗi lần đổi version có một selection event; membership có khoảng `[effective_from, effective_to)` và mapping của phiên bản đó.
- Selection ghi transaction dưới writer lock **trước fetch**, biểu diễn danh mục dự định xử lý; không đồng nghĩa dữ liệu của run đã hoàn tất. Hiệu lực là lúc quan sát config, không lấy từ cutoff nến/backfill và không tự dựng lại membership quá khứ của archive legacy.
- Context/report và Raw metadata mới mang version. Replay kiểm version/checksum, dùng mapping cũ và **không kích hoạt lại universe cũ**. Row schema Bronze giữ nguyên; trace qua `_run_id` tới context. File version trên lake là bản lưu; selection PostgreSQL mới xác định phiên bản đã được kích hoạt.
- Mã rời danh sách giữ watermark/dữ liệu; mã quay lại cùng identity dùng watermark cũ để bù. Chưa thêm auto-ranking top 50, asset registry hay tự gộp token migration/ticker reuse. Backfill live vẫn giới hạn active seed; listing coverage cho mã Binance vừa niêm yết cần metadata riêng đã kiểm.

### Kiểm chứng

- **57 test local đạt**, Ruff/compile đạt. Test version ổn định, snapshot immutable, full-scope/subset, archive không phụ thuộc seed hiện tại, invalid/tampered snapshot, đổi danh mục và replay inactive đều đạt. Đảo điều kiện nhận diện returning bị regression test bắt; khôi phục code rồi full suite lại đạt.
- Chạy fixture HTTPX + **PostgreSQL thật** qua owner identity guard trong container `crypto-quant-universe-20261206`, caps 1 GiB / 1 CPU / 256 PID, không extra swap. Prefix riêng `uv_b3bee5b9_`, lake riêng `.local/universe-history/2026-12-06/lake`; không dùng admin.
- Fixture dùng cửa sổ nến tổng hợp năm 1970, không phải market history thật: 50 mã A → thay BTC bằng XYZ → trở về A, rồi replay XYZ inactive. Kết quả **2 version / 3 selection event / 150 membership row / 51 ticker lịch sử**, 2.604 nến fixture cuối, BTC 52 / XYZ 4, 0 duplicate. Watermark BTC giữ khi rời và tiếp tục đúng khi quay lại. `effective_from` vẫn là thời điểm quan sát năm 2026, không backdate về cửa sổ fixture.
- PostgreSQL chứng minh transaction rollback khi activation lỗi FK: không để lại version/event dở dang. Chạy lại cùng version không nhân event. Replay không đổi selection hiện hành hoặc watermark. Log/report/summary giữ trong `.local/universe-history/2026-12-06/`.
- Docker ban đầu tắt; bật Desktop để kiểm DB, warehouse hiện hữu tự trở lại healthy. Không bật scheduler/control plane hoặc đổi lịch/paused state. Scheduler quan sát vẫn `Running=false`.
- Rebuild `crypto-quant-runtime:local-v1` thành image `sha256:227e07bb7fd42b8627802618fdf930f24c5a2376d5e85be2ae08d9944805db1a`; kiểm import, full 50 snapshot và migration trong image không mount source, network none đạt. DB acceptance trước build dùng source/SQL bind read-only cùng code mới.
- Kiểm lại **203/203 Raw checksum thị trường ngày 05/12 vẫn đúng**. Chất lượng nguồn của bộ cũ vẫn `review_required`; không coi fixture mới là một lượt đánh giá lại Binance/OKX/DefiLlama live.

### Tài liệu tự triển khai

- [Raw/columns](docs/ingestion_design.md#xem-raw-btc): vị trí lake thật, envelope/body archive, map 12/9 field, schema Parquet và trace `_raw_file`/hash/context. Hai ví dụ đọc Raw/schema đã chạy read-only.
- [Quy ước dbt](docs/dbt/README.md): project/profile, folder config, `ref`/`source`, macro reader/UTC/safe ratio, YAML và generic test khóa ghép. Tham khảo tổ chức từ `laplaptech_pipeline`, giữ dialect DuckDB, UTC và Decimal của Crypto; không sửa/chạy database LapLapTech.
- [Bronze](docs/dbt/README.md#2-bronze-đọc-parquet-như-thế-nào) cập nhật macro + universe hiện có. [Silver](docs/dbt_medallion_design.md) bổ sung 4 mẫu incremental, status DefiLlama và đối soát. Không dùng global max event/receipt để bỏ qua khóa lịch sử mới; chưa lọc lịch sử bằng current active seed.
- Trích SQL/YAML/macro sang project tạm `.local/dbt-guide-validation/2026-12-06-m2h7_0pr/`: hai lượt trên lake thật đều đạt **8 model + 76 test**, row count và business hash ổn định, Decimal giữ `(38,18)`. Fixture riêng nạp được mã mới với event/receipt cũ, cập nhật correction, giữ BTC inactive và từ chối OHLC sai. Đây là kiểm mẫu, **chưa deploy model vào `dbt/` chính**.

## 2026-12-05 — Hoàn thiện ingestion local và nghiệm thu đủ 50 mã

**Đã triển khai và nghiệm thu Raw → Bronze → PostgreSQL State cho toàn danh mục. Chất lượng nguồn vẫn `review_required`.** [Báo cáo đủ 50 mã](docs/reports/phase-1a-acceptance-2026-12-05.md) có bảng coverage/metric từng mã và 11 chênh giá.

- Chốt `DECIMAL(38,18)` thay scale 9/10 không chứa đủ dữ liệu OKX; vượt precision bị reject, không làm tròn. Raw giữ HTTP-decoded bytes gốc, SHA-256 và provenance; merge partition ZSTD giữ receipt mới hơn, replay cũ không hoàn tác bản sửa mới.
- Viết common config/logger/token bucket/kernel lock/local writer; validator schema/closed/UTC/OHLC/stale/null; migration/state store với identity guard, PG advisory lock và lake UUID; runner/CLI/audit. Tái sử dụng provider đã kiểm chứng tại `src/providers/market.py`, giữ CLI probe tương thích.
- Bật Docker Desktop và **chỉ warehouse** cần thiết; shared scheduler trước/trong/sau vẫn `Running=false`, không thay paused/lịch DAG. Container `quant`, 1 GiB / 1 CPU / 256 PID, không OOM, không dùng admin.
- Binance 1h: `[2026-11-28T02:00Z, 2026-12-05T02:00Z)`; Binance/OKX 1d: `[2025-12-05T00:00Z, 2026-12-05T00:00Z)`; DefiLlama là snapshot nhận ngày 05/12 UTC.
- **8.400 Binance 1h + 18.250 Binance 1d + 16.948 OKX 1d + 50 snapshot**, 0 duplicate/partition sai/quarantine. TAO 158/158 ngày khả dụng, 207 ngày trước listing; OKX CAKE/RUNE/FET `not_configured`. 147 dataset nến đạt, 300 ngày rollup Binance không mismatch quá `1e-8`.
- Raw full có **203 response: 200 HTTP 200 và 3 HTTP 429**, retry phục hồi, 0 failure HTTP/parse cuối cùng. 203/203 checksum đúng, receipt `02:56:48.545571Z–02:57:09.021988Z`, 48.243.160 byte sau HTTP decoding. Container full khoảng 89 giây; chưa đo p95.
- **197 task ok và 197 watermark thực PostgreSQL**, 3 task không cấu hình. Rerun cùng cutoff chỉ kéo lookback (153 response), 4 business hash giữ nguyên. Replay vào lake rỗng và replay Raw cũ về lake đã rerun đều **0 HTTP**, hash/row count khớp; watermark không lùi/đổi ngoài dự kiến.
- Fault BTC 4h trước Bronze: 0 dòng, watermark NULL; sau Bronze trước commit: 4 dòng, watermark vẫn NULL. Hai lượt retry phục hồi 4 dòng duy nhất và commit state. DuckDB đọc độc lập xác minh đúng **331.836 ô số nến và 243 metric non-null** với trường nguồn.
- **50 test local đạt**, Ruff/compile đạt. Integration offline kiểm cross-midnight, corrected price, cửa sổ Binance/OKX độc lập, rerun/replay và fault recovery. Nghiệm thu StateStore PostgreSQL thực chạy local riêng; chưa có job StateStore integration thực trên GitHub cho code mới.
- Review kiểm thử: đảo điều kiện receipt cũ làm regression test thất bại đúng dự kiến; đã khôi phục code và full suite lại đạt 50/50. Gitleaks quét riêng các file thay đổi/untracked không phát hiện secret; 94 liên kết Markdown local hợp lệ. Audit resource cuối lượt đạt, không có runtime còn chạy; pool không đọc trực tiếp vì metadata đang tắt.
- Full window vẫn **11/16.948 cặp giá lệch >1%**: TRX 2, ZK 1, METIS 8. Fundamentals: **243 ok / 25 partial / 4 source_unavailable / 1 unavailable / 77 not_configured**; total thiếu giữ NULL, subtotal và lý do giữ trong metadata. Không coi nguồn đã sạch 100%.
- Evidence chính `.local/phase1a/2026-12-05/lake/`, prefix `p1a50_`; bản replay/fault riêng cùng evidence root. [Implementation/CLI](docs/ingestion_design.md) thay các slice cũ “chờ code”; README và hợp đồng precision được cập nhật.
- **Chưa làm:** TVL history, Silver/Gold nghiệp vụ, Serving publish, DAG tự động hoặc cloud. Atomic theo partition/task; chưa kiểm hard power-loss. Dữ liệu nghiệm thu nằm ở lake riêng, không tự chép sang `.local/lake` mặc định.

## 2026-12-04 — Dọn phạm vi và cấu trúc tài liệu

- Đổi ba file mang tên domain cũ thành `docs/architecture.md`, `docs/requirements.md`, `docs/deployment.md`; cập nhật mục lục và liên kết tương đối để đọc trên GitHub hoặc máy khác.
- Bỏ phần so sánh chứng khoán và lựa chọn công nghệ/dataset ngoài phạm vi hiện tại; giữ roadmap model quantamental, radar Phase 2 và cloud Phase 3 dưới trạng thái dự kiến.
- Thay template tự dựng Airflow/PostgreSQL riêng bằng tham chiếu tới runbook/config đang dùng. Maintenance Crypto chỉ xử lý dữ liệu project; quản trị metadata và service lifecycle vẫn thuộc shared platform.
- Giữ nguyên các báo cáo chất lượng, số đo lịch sử, tiêu chí dữ liệu chưa đạt và artifact ngoài Git. Lần dọn tài liệu không gọi API, chạy ingestion hoặc thay hạ tầng/lịch DAG.

## 2026-12-04 — Kiểm tra offline bộ mẫu 10 mã trước khi duyệt mở rộng

**Giữ kết luận `review_required`; chưa kéo 50 mã.** [Báo cáo chi tiết](docs/reports/api-review-10-2026-12-04.md) đối chiếu với ingestion design, implementation plan và requirements. Kiểm tra ngày 04/12 trên archive nhận ngày 03/12, không phải snapshot API mới.

- Bật Docker Desktop; scheduler chung trước/sau là `created`, `Running=false`. Không bật shared services hay đổi trạng thái paused của DAG. Effective Compose và audit resource platform đạt; pool/SQL không được kiểm trực tiếp khi metadata/warehouse tắt.
- Chạy lại trong runtime Docker, network `none`, không cấp credentials warehouse, archive mount chỉ đọc; container kết thúc exit code 0. **46/46 checksum đúng**, replay khớp report gốc, **8 CSV** khớp trường nguồn/metric/provenance; **28 test liên quan đạt**.
- Xác nhận lại **8.771 nến**, 0 duplicate/invalid, TAO 156/156 ngày khả dụng và 60 ngày rollup Binance không mismatch. Replay report không chứng minh idempotency của Bronze/state.
- Còn 11 cặp ngày lệch giá >1%, AAVE fees/revenue partial 6 metric, UNI TVL partial, METIS revenue source unavailable 3 metric, TAO/PEPE chưa cấu hình 14 metric. Tổng vẫn 46 ok / 7 partial / 3 source unavailable / 14 not configured.
- Phát hiện cần chốt schema: OKX có giá scale 10 và volume scale 11; **117 ô OHLC** và **394 ô quote volume** có chữ số khác 0 vượt scale 9 trong implementation plan. Raw/CSV giữ nguyên; chưa sửa schema hoặc làm tròn.
- Chưa có market cap đầy đủ theo asset; metadata nguồn AAVE/UNI có flag cần xác minh ý nghĩa trước khi dùng vào policy. Yêu cầu coverage 100% và phần Stablecoins trong requirements cần đối chiếu lại phạm vi.
- Bằng chứng mới ở `.local/api-quality/2026-12-04-ten-review/`. Chưa thực hiện TVL history, Raw/Bronze nghiệp vụ, PostgreSQL watermark, merge lookback hoặc crash recovery; vẫn chờ duyệt trước mở rộng 50.
- Sau khi người dùng chấp nhận báo cáo, dọn cấu trúc test: gộp hai file follow-up `test_source_quality.py` và `test_price_investigation.py` vào `test_api_probe.py`, giữ nguyên mọi assertion; xóa placeholder `test_slice2_common.py` đang trống. Các kiểm tra regression vẫn chạy trong CI, không xóa chỉ vì từng đạt.

## 2026-12-03 — Lấy mẫu 10 mã trong Docker, chờ duyệt mở rộng

**Đã lấy dữ liệu thật đúng 10 mã; chưa có xác nhận chạy 50 mã cho lượt này.** Kết quả tổng thể `review_required` do các chênh giá và giới hạn fundamentals được giữ rõ trong báo cáo.

### Phạm vi được yêu cầu

- Danh mục: **BTC, ETH, ATOM, TRX, AAVE, UNI, ZK, METIS, TAO, PEPE**, phủ 5 ngành và các case chất lượng đã xử lý.
- Binance `1h`: `[2026-11-26T10:00:00Z, 2026-12-03T10:00:00Z)`, 168 giờ/mã.
- Binance/OKX `1d`: `[2025-12-03T00:00:00Z, 2026-12-03T00:00:00Z)`, 365 ngày/mã trước điều chỉnh ngày niêm yết.
- DefiLlama dùng bốn request bulk theo thiết kế. Raw giữ response bulk đầy đủ; phần tổng hợp và CSV review chỉ chọn thành phần của 10 mã nêu trên.
- Việc mở rộng sang 50 mã cần người dùng xem bộ mẫu và xác nhận trước, không tự suy từ kết quả test.

### Môi trường và dữ liệu thực

- Bật Docker Desktop, xác nhận scheduler chung `Running=false` trước khi chạy. Các shared service khác không được bật cho lượt API này.
- Container `crypto-quant-api-review-10-20261203`, image `sha256:135e5dd74d68c97b7bae2e7d0725b978dfeed38fb0f00b2511e65640f2ea1fa7`, chạy bằng user `quant`.
- Caps thực tế đã đối chiếu: RAM **1.073.741.824 byte**, memory+swap cùng giá trị, **1.000.000.000 nanoCPU**, **256 PID**, network `laplaptech-lab`.
- Trong image đã import và kiểm phiên bản Python 3.13.17, HTTPX 0.28.1, Pydantic 2.14.4, PyYAML 6.0.3, PyArrow 25.0.1, DuckDB 2.0.0, dbt-core 1.12.6.
- Thu thập API trong Docker; xuất CSV và replay offline bằng Python trên host. Code/config/seed được mount đọc, đầu ra có bind mount riêng; không cấp credentials warehouse cho container này.
- Nhận response từ **2026-12-03T10:27:49Z đến 10:28:07Z**. **46/46 HTTP 200**, tổng body sau giải nén HTTP **42.875.142 byte**, 0 lỗi HTTP/parse.

| Dataset | Dòng hợp lệ | Khóa trùng | Dòng sai | Khoảng thiếu |
|---|---:|---:|---:|---|
| Binance 1h | 1.680 | 0 | 0 | 0 |
| Binance 1d | 3.650 | 0 | 0 | 0 |
| OKX 1d | 3.441 | 0 | 0 | 209 ngày TAO trước niêm yết; 0 gap bất thường sau niêm yết |

Tổng **8.771 nến** của 30 dataset đạt kiểm tra. TAO có **156/156 nến từ ngày niêm yết**, coverage khả dụng **100%**. Đối soát Binance giờ/ngày trên **60 ngày đầy đủ** không có mismatch quá `1e-8`.

Có **11/3.441 cặp giá vượt 1%**: TRX 2, ZK 1, METIS 8. Giữ giá hai sàn và cờ review. 70 metric DefiLlama gồm **46 ok, 7 partial, 3 source unavailable, 14 not configured**; phần total thiếu được giữ null.

### Bộ mẫu để duyệt

Thư mục cục bộ `.local/api-quality/2026-12-03-ten-docker/capture/`, giữ ngoài Git, có `run.json`, `manifest.jsonl`, `raw/`, `report.*`, `report-replay.*` và `review/`.

| File CSV trong `review/` | Dòng | Thông tin giữ lại |
|---|---:|---|
| `binance_1h.csv` | 1.680 | Toàn bộ 12 trường nguồn, gồm trade count, taker buy base/quote, cùng UTC và provenance |
| `binance_1d.csv` | 3.650 | Toàn bộ 12 trường nguồn, cùng UTC và provenance |
| `okx_1d.csv` | 3.441 | Toàn bộ 9 trường nguồn, gồm vol/volCcy/volCcyQuote/confirm, cùng provenance |
| `defillama_metrics.csv` | 70 | Total, subtotal, trạng thái, completeness, thành phần thiếu và provenance |
| `defillama_protocols.csv` | 13 | Các thành phần TVL khớp selector, giữ mọi trường nguồn có trong response, gồm mcap/category/chains/parentProtocol |
| `defillama_chains.csv` | 6 | Hàng chain khớp selector, giữ mọi trường nguồn |
| `defillama_fees.csv` | 14 | Thành phần fees, các kỳ 24h/7d/30d và mọi trường nguồn |
| `defillama_revenue.csv` | 13 | Thành phần revenue, các kỳ 24h/7d/30d và mọi trường nguồn |

[export_api_review.py](scripts/export_api_review.py) đọc archive, xác minh SHA-256, lọc đúng danh mục/cửa sổ và xuất bảng để kiểm tra thủ công. Giá/volume giữ các chữ số từ response. Không cộng mcap các phiên bản thành market cap mới. Bảng review không thay thế Bronze hoặc Serving.

### Kiểm chứng

- **37 test local đạt**, Ruff và compile đạt. Hai test export bao phủ Decimal/orderflow, scope thành phần bulk, null/zero, provenance, checksum lỗi và từ chối ghi đè.
- **46/46 checksum hợp lệ**; replay offline khớp report gốc.
- Đọc lại ba CSV nến, xác minh tập mã đúng 10 mã, khóa nghiệp vụ không trùng và các cột trade count/taker buy có đầy đủ.
- Raw baseline cũ được giữ nguyên. Lượt này chưa kiểm chứng Bronze merge, PostgreSQL watermark, backfill TVL lịch sử hoặc crash recovery.

## 2026-12-02 — Xử lý TAO, lệch giá hai sàn và DefiLlama

**Đã triển khai và kiểm thử lại logic xử lý ngoại lệ. Dữ liệu tổng thể vẫn `review_required`.** [Báo cáo follow-up](docs/reports/data-quality-followup-2026-12-02.md) giữ số đo trước/sau và hướng dẫn chạy lại.

### Thay đổi

- TAO dùng ngày niêm yết từ metadata OKX để tách 210 ngày trước niêm yết khỏi gap bất thường. Giữ coverage toàn cửa sổ 42,47%; bổ sung coverage sau niêm yết 155/155 nến, **100%**, không có gap bất thường.
- Sửa mapping ATOM sang `cosmoshub` cho chain TVL và fees/revenue, dựa trên identity hàng nguồn. Từ 0/7 lên **7/7 metric có tổng đầy đủ**.
- Metric DefiLlama có phần thiếu giữ total null, xuất `observed_partial_sum`, thành phần thiếu, coverage và `is_complete`. Toàn bộ con null giữ trạng thái `unavailable`.
- Ghi annotation có selector/ngày review cho DOT TVL và METIS revenue trong `config/source_quality.yaml`. Hàng nguồn xuất hiện trở lại có ưu tiên; lỗi HTTP/parse được phân biệt thành `source_error`.
- Thêm script kiểm tra lại 11 case giá bằng nến ngày và giờ của từng sàn. Giữ threshold 1%, Binance primary, giá hai sàn và cờ review; không tự chuyển nguồn vì giá chênh.
- Thêm `--reassess` tạo báo cáo mới từ Raw cũ bằng policy/seed hiện tại. Report cũ được giữ để đối chiếu.

### Phạm vi và kết quả mới

Giữ cùng cửa sổ baseline: 168 giờ từ `2026-11-25T09:00:00Z` đến trước `2026-12-02T09:00:00Z`; 365 ngày từ `2025-12-02T00:00:00Z` đến trước `2026-12-02T00:00:00Z`. Chạy Python trên host, lake khảo sát riêng. Kiểm tra cả trước và sau lượt chạy xác nhận scheduler chung ở trạng thái `created`, `Running=false`.

| Phép đo | Kết quả |
|---|---|
| Thu thập lại 50 mã | 200/200 HTTP 200, nhận response `09:56:52Z`–`09:57:48Z` |
| Binance 1h / 1d | Đủ 8.400 / 18.250 nến, 0 duplicate, 0 invalid |
| OKX 1d | 16.945 nến, 0 duplicate, 0 invalid, 0 gap bất thường sau niêm yết |
| Dataset nến | 147 đạt, 3 OKX chưa cấu hình |
| Audit 11 ngày lệch giá | 44/44 HTTP 200, nhận response `09:56:22Z`–`09:56:33Z` |
| Chênh giá tái hiện | 11/11; 0/22 giá close thay đổi so với baseline |
| Tổng hợp giờ → ngày của từng sàn | 22/22 khớp OHLC/base volume/quote volume trong sai số `1e-8` |
| Tổng hợp giờ → ngày Binance trong mẫu 168h | 300 ngày đầy đủ, 0 mismatch |
| Checksum | 200 body mới và 44 body audit hợp lệ |
| Kiểm thử | 35 test local đạt, Ruff/compile đạt, replay offline khớp report |

Trạng thái 350 metric DefiLlama từ **234 ok / 11 thiếu mapping / 28 thiếu metric / 77 chưa cấu hình** sang **241 ok / 4 source unavailable / 27 partial / 1 unavailable / 77 chưa cấu hình**. Không còn selector chưa được phân loại trong mẫu này, nhưng 32 metric có giới hạn nguồn/thiếu thành phần vẫn được giữ null ở trường total.

### Disposition các case

| ID | Kết quả xử lý | Phần tiếp tục theo dõi |
|---|---|---|
| DQ-001 | Đã xử lý coverage theo niêm yết TAO | Ngày giao dịch đầu là ngày một phần, cần giữ cờ khi phân tích volume |
| DQ-002 | Đã tái hiện và bổ sung policy giữ giá/cảnh báo | Nguyên nhân kinh tế của 11 chênh lệch chưa xác định; chưa kết luận sàn sai |
| DQ-003 | ATOM đã sửa mapping; DOT TVL vắng hàng nguồn đã được phân loại | Theo dõi khả năng cung cấp dữ liệu DOT, không cộng parachain thay thế |
| DQ-004 | METIS revenue được phân loại source unavailable có lý do | Tự ưu tiên hàng thật nếu API bổ sung |
| DQ-005 | Đã xử lý null/partial bằng metadata completeness và subtotal | Quyết định phạm vi kinh tế sản phẩm, metric chưa đủ vẫn null; ONDO TVL hiện toàn con null |
| DQ-006 | Giữ nguyên CAKE/RUNE/FET chưa cấu hình OKX | Chưa bổ sung instrument hoặc nguồn fallback trong lần này |

Artifact mới tại `.local/api-quality/2026-12-02-quality-v2/` và `.local/api-quality/2026-12-02-price-audit/`. Kiểm thử Bronze/watermark/commit recovery vẫn thuộc Phase 1A, chưa được phép suy từ replay report.

## 2026-12-02 — Thu thập mẫu API và đánh giá chất lượng

**Kết quả tổng thể: `review_required`.** Binance đủ nến trong cửa sổ thử; OKX và DefiLlama có ngoại lệ cần xử lý trước nghiệm thu ingestion.

### Đã triển khai

- Tạo [script probe API](scripts/probe_market_apis.py) lấy Binance spot OHLCV/orderflow `1h`, `1d`, OKX spot `1Dutc` và DefiLlama bulk TVL/fees/revenue.
- Đọc [config](config/pipeline.yaml) và [seed 50 mã](dbt/seeds/dim_asset_universe.csv), chạy smoke 5 mã BTC, ETH, SOL, AAVE, UNI trước khi mở rộng 50 mã.
- Lưu body API trước parse dưới `.json.gz`, metadata từng request và SHA-256 trên body đã giải nén ở tầng HTTP.
- Kiểm Decimal, OHLC, volume/trade count/taker volume, UTC, nến đóng, khóa trùng, khoảng thiếu và đối soát giá hai sàn.
- Thêm replay offline để đánh giá lại cùng bộ response, xuất báo cáo JSON/Markdown và [16 test probe](tests/unit/test_api_probe.py).

Đây là script khảo sát nguồn. Raw JSONL nghiệp vụ, Bronze Parquet và state PostgreSQL trong [kế hoạch Phase 1A](docs/ingestion_design.md) chưa được nghiệm thu bởi lần chạy này.

### Phạm vi đo

| Thuộc tính | Giá trị đã ghi nhận |
|---|---|
| Môi trường thực thi | Python trên host Windows, HTTPX 0.28.1, request tuần tự, nghỉ 150 ms giữa các request |
| Danh mục | 50 mã active trong seed; 47 mã có `okx_inst_id` |
| Khóa nến | `(venue, instrument, interval, open_time_utc)` |
| Nến giờ | `2026-11-25T09:00:00Z` → trước `2026-12-02T09:00:00Z`, 168 giờ/mã |
| Nến ngày | `2025-12-02T00:00:00Z` → trước `2026-12-02T00:00:00Z`, 365 ngày/mã |
| Thời điểm nhận response, lượt 50 mã | `2026-12-02T09:32:17Z` → `09:33:14Z`, khoảng 57 giây |
| Snapshot DefiLlama | Quan sát tại lúc thu thập; không phải lịch sử fundamentals point-in-time 365 ngày |
| SHA-256 seed | `08619ab688d448cb1072f4fe79a16c604c169aecab874f6fbc1efd25fe198675` |

Người dùng thông báo đã bật Docker lại ngày 2026-12-02 khi yêu cầu lập nhật ký. Đây là thông tin do người dùng cung cấp, chưa có kiểm tra container/scheduler mới trong lần tạo file này. Chính sách vận hành vẫn là giữ scheduler chung tắt khi thử ingestion để bảo vệ các project dùng chung.

### Đo HTTP và lưu trữ

| Nguồn | Request | HTTP 200 | Latency trung bình | Latency lớn nhất |
|---|---:|---:|---:|---:|
| Binance | 101 | 101 | 131,86 ms | 1.234,82 ms |
| OKX | 95 | 95 | 130,98 ms | 349,93 ms |
| DefiLlama | 4 | 4 | 371,70 ms | 823,76 ms |
| Tổng | 200 | 200 | — | — |

Tổng body sau giải nén HTTP **48.960.203 byte**, file Raw nén gzip **7.324.686 byte**, **200/200 checksum hợp lệ**. Binance used-weight lớn nhất quan sát được là **176**. Số đo chỉ tính lượt 50 mã, chưa cộng smoke và discovery.

### Đo chất lượng nến

| Dataset | Nến kỳ vọng trong phạm vi cấu hình | Nến hợp lệ duy nhất | Thiếu | Khóa trùng | Dòng sai |
|---|---:|---:|---:|---:|---:|
| Binance 1h — 50 mã | 8.400 | 8.400 | 0 | 0 | 0 |
| Binance 1d — 50 mã | 18.250 | 18.250 | 0 | 0 | 0 |
| OKX 1d — 47 mã | 17.155 | 16.945 | 210 | 0 | 0 |

- CAKE, RUNE, FET chưa cấu hình instrument OKX trong seed, được ghi `not_configured` và nằm ngoài mẫu 47 mã.
- TAO có 155/365 nến ngày, độ phủ **42,47%**. Ngày đầu có dữ liệu là 2026-06-30, cùng ngày niêm yết theo metadata OKX. Khoảng 210 ngày trước đó cần phân loại theo khả năng cung cấp lịch sử, chưa có bằng chứng là outage.
- Đối soát Binance 24 nến giờ với nến ngày trên **300 ngày đầy đủ** không có chênh OHLC/base volume/quote volume vượt sai số tuyệt đối `1e-8`.
- Khóa trùng bằng 0 là kết quả trên dữ liệu đầu vào của probe, chưa chứng minh merge Bronze hoặc rerun ingestion idempotent.

### Đối soát Binance–OKX

Chỉ so giá đóng cửa spot USDT cùng ngày UTC đã đóng. Chênh lệch tính bằng `abs(binance_close - okx_close) / binance_close * 100`, ngưỡng review **1%**.

| Mã | Số cặp vượt ngưỡng | Chênh lớn nhất | Ngày có chênh lớn nhất |
|---|---:|---:|---|
| TRX | 2 | 2,7476% | 2026-10-30 |
| ZK | 1 | 4,5839% | 2026-02-01 |
| METIS | 8 | 1,6588% | 2026-11-29 |
| Tổng | 11 / 16.945 cặp | — | — |

Nguyên nhân chưa xác định. Giữ giá từng sàn và cờ đối soát để khảo sát tiếp, chưa tự thay dữ liệu hoặc tăng ngưỡng để loại cảnh báo.

### Đo chất lượng fundamentals

| Metric | Hợp lệ | Thiếu mapping | Thiếu metric trong nhóm đã map | Chưa cấu hình |
|---|---:|---:|---:|---:|
| TVL | 31 | 2 | 6 | 11 |
| Fees 24h | 34 | 1 | 4 | 11 |
| Revenue 24h | 33 | 2 | 4 | 11 |

Tổng 350 tổ hợp mã/metric, gồm TVL và fees/revenue 24h, 7d, 30d: **234 `ok`**, **11 `missing_mapping`**, **28 `missing_metric`**, **77 `not_configured`**.

Giá trị thiếu được giữ `null`, số 0 thực tế được giữ là 0. Khi có tổng cha trực tiếp, probe ưu tiên hàng cha; nếu dùng các hàng con thì giữ danh sách nguồn và không đánh dấu tổng đầy đủ khi có con thiếu metric. `not_configured` chưa đồng nghĩa metric không áp dụng về mặt nghiệp vụ.

### Kiểm thử và sửa lỗi

- **16 test probe offline đạt**, gồm dữ liệu sai, phân trang, HTTP 200 chứa lỗi nghiệp vụ, schema drift, Retry-After, giới hạn weight, tổng cha/con, null/zero, checksum và replay.
- **Toàn suite local 25 test đạt**, gồm dbt smoke với DuckDB tạm. Ruff và compile Python đạt trong lượt triển khai script.
- Replay cả mẫu 5 và 50 mã cho report JSON giống bản gốc; test end-to-end chặn tạo HTTP client trong replay.
- Đã sửa lỗi so sánh `Decimal` trong bộ nhớ với chuỗi Decimal đã serialize trong report, có test tái hiện. Số liệu JSON gốc không đổi.
- Lần lập `HISTORY.md` đối chiếu lại artifact có sẵn; các kết quả test trên là bằng chứng của lượt triển khai script, không phải một lượt chạy mới.

### Vấn đề còn mở

| ID | Case | Hướng xử lý tiếp theo | Trạng thái |
|---|---|---|---|
| DQ-001 | TAO thiếu lịch sử trước niêm yết | Lưu `listed_at/available_from`, tách coverage toàn cửa sổ và sau niêm yết, nhận diện ngày đầu giao dịch một phần | Cần triển khai |
| DQ-002 | 11 cặp TRX/ZK/METIS lệch giá trên 1% | Kiểm tra thanh khoản, giao dịch cuối ngày, ngừng giao dịch hoặc sửa lịch sử trước khi kết luận nguồn sai | Cần điều tra |
| DQ-003 | DOT/ATOM thiếu mapping TVL; ATOM thiếu fees/revenue | Xác minh định danh chain/ecosystem và khả năng cung cấp dữ liệu của nguồn | Cần xác minh |
| DQ-004 | METIS chưa khớp revenue | Phân biệt mapping sai với metric không được nguồn hỗ trợ | Cần xác minh |
| DQ-005 | Nhóm con AAVE, UNI, JUP, RAY, CAKE, DYDX, GMX, ONDO có metric thiếu | Chốt phạm vi sản phẩm theo từng metric, lưu completeness/thành phần, cân nhắc tổng partial có nhãn | Cần chốt chính sách |
| DQ-006 | CAKE/RUNE/FET chưa cấu hình OKX | Ghi coverage dự kiến, xác minh instrument trước khi bổ sung mapping hay nguồn fallback | Theo dõi |

### Bằng chứng và bước tiếp theo

- [Báo cáo khảo sát chi tiết](docs/reports/api-quality-2026-12-02.md) giải thích số đo, ngoại lệ và cách chạy script.
- Mẫu cục bộ tại `.local/api-quality/{discovery,2026-12-02-smoke,2026-12-02-universe}/`.
- Lượt 50 mã có `run.json`, `manifest.jsonl`, `raw/`, `report.json`, `report.md` và `report-replay.*`.
- Tiếp theo cần kiểm chứng Raw JSONL/Bronze, watermark sau ghi bền vững, gap/lookback, lỗi ghi/commit và rerun trên dữ liệu chồng lấn theo [kế hoạch nghiệm thu Phase 1A](https://github.com/PhucTruong11/crypto-quantamental-pipeline/blob/35e46da8b7b3c973364972756e3c982690dc1c68/docs/phase-1a-plan-2026-11-30.md).

## 2026-12-01 — Cấu hình Phase 1A và nền tảng repository

**Đã triển khai Slice 1**, theo commit `c802340` và [kế hoạch các slice](docs/ingestion_design.md).

- Pin dependencies, bổ sung `src/config/sql` vào Docker context và cấu hình import/test.
- Tạo `config/pipeline.yaml`, danh mục 50 mã thuộc 5 ngành và test kiểm tra cấu hình/seed.
- Thiết lập CI Python/dbt fixture, Docker runtime với PostgreSQL tạm và quét secret; kết quả GitHub được dẫn tại [README](README.md).
- Bổ sung cấu trúc thư mục, README và MIT License. Các thay đổi scaffold đã được merge, mốc main `2b9c390` xuất hiện trong lịch sử local.

Slice 1 xác nhận cấu hình và danh mục. Logic LakeWriter, validator, PostgreSQL state, adapters và runner nghiệp vụ thuộc các slice sau; probe ngày 2026-12-02 là bằng chứng khảo sát bổ sung.

## 2026-11-29 — Kiểm chứng tích hợp local

**Kết quả lịch sử lấy từ [runbook Docker](docs/docker-local.md), chưa chạy lại khi lập nhật ký.**

- DAG thủ công `crypto_quant_platform_check` thành công qua `BudgetDockerOperator`, khoảng 21 giây, giới hạn 1 GiB RAM / 1 CPU.
- Kiểm identity/quyền PostgreSQL, rollback dữ liệu thử, dbt/DuckDB fixture và đọc lại Parquet.
- Reader đọc Serving, quyền INSERT/UPDATE/DELETE bị từ chối. Streamlit/Airflow API trả HTTP 200.
- Redpanda qua kiểm tra gửi/nhận payload trên topic tạm.
- Scheduler chung tắt, DAG Crypto paused tại thời điểm kiểm chứng được ghi trong runbook.

Đây là bằng chứng hạ tầng local, chưa phải bằng chứng ingestion dữ liệu thị trường vào các lớp nghiệp vụ.

## Mẫu ghi cho lần triển khai hoặc đo tiếp theo

```markdown
## YYYY-MM-DD — Tên thay đổi hoặc phép đo

- Trạng thái và mục tiêu thực tế
- Commit/run ID, môi trường, target/lake/schema
- Nguồn, danh mục, grain/key, cửa sổ UTC, timestamp quan sát
- Thay đổi và lý do
- Số dòng kỳ vọng/thực tế, số khóa, duplicate, null/invalid, coverage, freshness
- Đối soát giá/volume/tổng và ngưỡng dùng để đánh giá
- Watermark trước/sau, gap/lookback, kết quả rerun/replay nếu đã thử
- Kiểm thử đã chạy, kết quả, phần chưa kiểm chứng
- Lỗi/ngoại lệ và hướng xử lý, liên kết bằng chứng
- Trạng thái scheduler/DAG nếu đã kiểm tra hoặc thay đổi hạ tầng
```
