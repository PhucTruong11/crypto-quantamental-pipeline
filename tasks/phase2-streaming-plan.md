# Kế hoạch triển khai Phase 2 · Streaming Radar nến 5 phút & Redpanda

[Thiết kế Kafka/Redpanda](../docs/kafka_streaming_design.md) · [Lộ trình tổng thể](roadmap.md) · [Docker & ngân sách RAM](../docs/docker-local.md#profile-streaming-và-ram) · [Hợp đồng đọc Serving](../dashboard/data.py)

Tài liệu này chốt **cây thư mục, hợp đồng dữ liệu, luồng vận hành, kịch bản lỗi và thứ tự triển khai 4 lát cắt (S1–S4)** cho nhánh Streaming Radar 5 phút (Mini-Lambda Pattern: join nến đóng `5m` từ Binance WebSocket với `serving.asset_baseline_7d` do Batch Hourly công bố). Tài liệu chỉ lập kế hoạch — **chưa viết code** vào `src/streaming/` cho tới khi mở Phase 2.

---

## 1. Hiện trạng nền tảng đã có vs phần cần xây

| Hạng mục | Trạng thái | Vị trí đối chiếu |
|---|---|---|
| Broker Redpanda (`768 MiB`, `crypto-quant-redpanda:9092`) | **Đã cấu hình** (`profiles: [streaming]`) | [compose.yaml](../compose.yaml) |
| Script khởi tạo & kiểm tra 2 topic (`raw.kline_5m`, `dlq.kline_5m`) | **Đã có** | [infra/topics.ps1](../infra/topics.ps1) |
| Bảng nền 7 ngày (`asset_baseline_7d`, 168h, `READY`/`WARMUP`) | **Đã công bố qua Hourly khi DAG chạy** | [asset_baseline_7d.sql](../dbt/models/gold/asset_baseline_7d.sql) |
| Truy vấn đọc cảnh báo trên Web/Streamlit (`OPTIONAL["alerts"]`) | **Đã có sẵn SQL đọc `serving.realtime_alerts`** | [dashboard/data.py](../dashboard/data.py) |
| DDL `state.realtime_alerts` + outbox + view `serving.realtime_alerts` | **Chưa có** | `sql/serving/003_realtime_alerts.sql` |
| Producer, Consumer, 4 luật phát hiện, Outbox Notifier & CLI | **Chưa có** (`.gitkeep`) | `src/streaming/` |
| Worker services (`ws-producer`, `anomaly-detector`) & thư viện Kafka/WS | **Chưa có** | `compose.yaml`, `requirements.txt` |
| Bộ test chịu lỗi (duplicate, DLQ, crash, RBAC) | **Chưa có** | `tests/unit/`, `tests/integration/` |

---

## 2. Cây thư mục mục tiêu

```text
Stock_Prediction/
├── sql/serving/
│   └── 003_realtime_alerts.sql          # [MỚI] state.realtime_alerts (DECIMAL 38,18, PK chống trùng)
│                                        #       + state.alert_deliveries (outbox/cooldown webhook)
│                                        #       + view serving.realtime_alerts (SELECT RO cho reader)
│
├── src/streaming/
│   ├── __init__.py                      # [MỚI] Export contract & entrypoint
│   ├── schemas.py                       # [MỚI] Pydantic Decimal: RawKline5mEvent, DlqEnvelope, AlertSignal
│   ├── rules.py                         # [MỚI] Thuần logic (0 I/O): tính rvol/ret_5m/taker_buy,
│   │                                    #       guard READY/stale baseline, 4 luật VOL_BREAKOUT /
│   │                                    #       STEALTH_ACCUM / VOL_SPIKE / SELL_CLIMAX
│   ├── baseline.py                      # [MỚI] Đọc & cache serving.asset_baseline_7d (TTL 15m) +
│   │                                    #       mapping Binance symbol <-> canonical symbol từ universe
│   ├── sink.py                          # [MỚI] PG upsert ON CONFLICT (symbol, bar_ts, alert_type)
│   │                                    #       + ghi outbox state.alert_deliveries trong cùng 1 TX
│   ├── notifier.py                      # [MỚI] Worker gửi webhook Telegram/Discord từ outbox (cooldown 15m/mã,
│   │                                    #       không chặn consumer loop)
│   ├── ws_producer.py                   # [MỚI] 1 kết nối Binance WS gộp 50 @kline_5m, lọc k.x=true,
│   │                                    #       reconnect 24h có jitter, produce raw.kline_5m (acks=all, lz4)
│   ├── anomaly_consumer.py              # [MỚI] Consumer group anomaly-detector: poll -> validate ->
│   │                                    #       eval rules -> sink PG / đẩy dlq.kline_5m -> manual commit
│   └── cli.py                           # [MỚI] `python -m src.streaming.cli producer|consumer|notifier|dlq-inspect`
│
├── tests/
│   ├── unit/
│   │   ├── test_streaming_rules.py      # [MỚI] 4 luật, Decimal cực nhỏ, WARMUP/stale/0 baseline, symbol map
│   │   └── test_streaming_pipeline.py   # [MỚI] Mock broker: lọc k.x=false, poison pill -> DLQ,
│   │                                    #       crash trước/sau DB commit, outbox cooldown 15m
│   └── integration/
│       └── test_streaming_postgres.py   # [MỚI] PG 16 cô lập: migration 003, ON CONFLICT idempotent,
│                                        #       check crypto_quant_reader chỉ SELECT serving.realtime_alerts
│
├── requirements.txt                     # [CẬP NHẬT] Pin `confluent-kafka` + `websockets`
├── compose.yaml                         # [CẬP NHẬT] Thêm 2 service trong profiles:[streaming]:
│                                        #            `ws-producer` (128M) & `anomaly-detector` (192M)
└── src/ops/watchdog.py                  # [CẬP NHẬT] Tùy chọn `--check-streaming` kiểm tra lag / heartbeat
```

---

## 3. Luồng vận hành đầu-cuối (End-to-End Flow)

```mermaid
flowchart LR
    subgraph BATCH["Batch Hourly (ĐÃ CHẠY)"]
        B1["serving.asset_baseline_7d<br/>50 mã · 168h · READY/WARMUP"]
    end

    subgraph PROD["1 · ws-producer (128M · net: laplaptech-lab)"]
        WS["Binance WS :443<br/>50x @kline_5m"] -->|"tick ~2s"| FLT{"k.x == true?<br/>(nến 5m đóng)"}
        FLT -->|"false"| DROP["Bỏ tick nháp"]
        FLT -->|"true"| ENV["Đóng gói JSON v1.0<br/>(Decimal string + event_id)"]
    end

    subgraph BROKER["2 · Redpanda (:9092 · 768M · ĐÃ CÓ)"]
        T1[("raw.kline_5m<br/>3 partitions · 3d · lz4")]
        T2[("dlq.kline_5m<br/>1 partition · 14d · lz4")]
    end

    subgraph CONS["3 · anomaly-detector (192M · manual commit)"]
        POLL["Poll batch<br/>auto.commit=false"] --> VAL{"Pydantic Decimal<br/>& mapping hợp lệ?"}
        VAL -->|"Lỗi schema / hết retry"| DLQ["Đẩy dlq.kline_5m<br/>(payload + reason + offset)"]
        VAL -->|"Hợp lệ"| JOIN["Join cache baseline_7d<br/>(TTL 15m · check READY & tuổi)"]
        JOIN --> RULE{"Khớp 1 trong 4 luật?<br/>BREAKOUT / ACCUM / SPIKE / CLIMAX"}
        RULE -->|"Không"| CMM["Manual Commit Offset<br/>(liên tục theo partition)"]
        RULE -->|"Có"| TX["1 PG TX (owner.env):<br/>UPSERT state.realtime_alerts<br/>+ INSERT state.alert_deliveries"]
        TX --> CMM
        DLQ --> T2
    end

    subgraph SINK["4 · Serving RO & Thông báo"]
        VW[("serving.realtime_alerts<br/>(RO view · reader.env)")]
        UI["QuantVision #radar<br/>& Streamlit :8502"]
        NOTIF["notifier.py (Outbox)<br/>Cooldown 15m/mã -> Telegram/Discord"]
    end

    ENV -->|"key=symbol · acks=all"| T1
    T1 --> POLL
    B1 -.->|"refresh 15m"| JOIN
    T2 -->|Broker xác nhận ghi| CMM
    TX --> VW
    VW -->|"SELECT limit 100"| UI
    TX -.->|"PENDING outbox"| NOTIF
```

---

## 4. Hợp đồng dữ liệu, bảo mật & chuẩn xác số học

1. **Tách quyền `state` vs `serving` đồng nhất với Chặng 2 WAP:**
   - Hai bảng ghi thật (`state.realtime_alerts`, `state.alert_deliveries`) nằm trong private schema `state` (`crypto_quant_owner` RW ONLY).
   - `serving.realtime_alerts` là **read-only view** thuộc sở hữu `crypto_quant_owner`, cấp `SELECT` cho `crypto_quant_reader` → không làm phá vỡ [check_reader_permissions.py](../tests/ci/check_reader_permissions.py).
2. **Độ chính xác & khóa chống trùng:**
   - Dùng `numeric(38,18)` cho `close_price` và `quote_vol_5m` (đồng nhất với `DECIMAL(38,18)` của Bronze/Gold để không làm tròn mất chữ số với token mệnh giá nhỏ như `PEPE`/`SHIB`).
   - Khóa chính `PRIMARY KEY (symbol, bar_ts, alert_type)`; mọi lần upsert dùng `ON CONFLICT ... DO UPDATE` để đảm bảo **idempotent** dưới ngữ nghĩa *at-least-once*.
   - View `serving.realtime_alerts` giữ đầy đủ các cột `dashboard/data.py` đang đọc (`symbol`, `bar_ts`, `alert_type`, `severity`, `close_price`, `rvol_vs_7d`, `detected_at`) cộng thêm `ret_5m_pct`, `quote_vol_5m`, `taker_buy_ratio`, `baseline_as_of_ts`.
3. **Chuẩn hóa mã & guard baseline:**
   - Ánh xạ `BTCUSDT → BTC` bằng bảng ánh xạ từ `dim_asset_universe.csv` (tuyệt đối không cắt cứng 4 ký tự cuối).
   - Chỉ kích hoạt khi `READY` (≥120/168 giờ), nền dương và hợp lệ tại cutoff. Kiểm thời điểm công bố, cửa sổ giờ đã đóng, tuổi tối đa 3 giờ và độ mới riêng của mã theo [hợp đồng baseline](../docs/kafka_streaming_design.md#hợp-đồng-giữa-gold-và-consumer).
4. **Ranh giới đơn vị:**
   - Công bố rõ `avg_vol_5m_usd` trong `asset_baseline_7d` là **ước lượng từ volume giờ chia 12** tính theo USDT (quote asset của cặp spot Binance).
5. **Gửi thông báo qua outbox**
   - Ghi cảnh báo và yêu cầu gửi trong cùng transaction. Khóa duy nhất theo sự kiện và kênh chống tạo lại yêu cầu sau retry. Tuần tự hóa kiểm cooldown theo mã khi có nhiều worker. Giữ mọi cảnh báo hợp lệ trên web dù đang hạn chế gửi trong 15 phút.
   - Notifier gửi riêng, lưu số lần thử và kết quả. Nếu đã gửi nhưng mất xác nhận, đánh dấu trạng thái chưa rõ và đối chiếu trước khi gửi lại. Ghi DB duy nhất không bảo đảm hiệu ứng bên ngoài đúng một lần.

---

## 5. Lộ trình triển khai 4 lát cắt nhỏ (S1 → S4)

### Chặng S1 · DDL, Schema & 4 Luật thuần logic *(100% offline, chưa cần Redpanda/WebSocket)*
- Viết `sql/serving/003_realtime_alerts.sql` (chạy idempotent qua `python -m src.load.cli migrate`).
- Viết `src/streaming/schemas.py` + `src/streaming/rules.py` + `src/streaming/sink.py`.
- Viết `tests/unit/test_streaming_rules.py` và `tests/integration/test_streaming_postgres.py`.
- **DoD S1** · Test trên PG 16 cô lập. Bổ sung kiểm quyền cụ thể cho view Radar ngoài probe chung của `check_reader_permissions.py`. Reader chỉ đọc được view, bị chặn ghi và không truy cập được hai bảng `state`. `read_serving()` hoạt động cả khi thiếu view tùy chọn.

### Chặng S2 · Consumer chịu lỗi, DLQ & Outbox Notifier *(Test qua mock broker)*
- Viết `src/streaming/baseline.py`, `src/streaming/anomaly_consumer.py`, `src/streaming/notifier.py`, `src/streaming/cli.py`.
- Viết `tests/unit/test_streaming_pipeline.py` kiểm tra đủ 5 kịch bản lỗi:
  1. Phát lại cùng offset hoặc cùng sự kiện sau khi hết cooldown → một dòng cảnh báo và tối đa một yêu cầu gửi cho mỗi kênh.
  2. Crash trước DB commit → đọc lại đúng offset, không mất cảnh báo.
  3. Crash sau DB commit, trước offset commit → upsert idempotent, không spam outbox.
  4. Poison pill (JSON hỏng / `NaN` / `high < low`) → đẩy sang `dlq.kline_5m` có header lỗi rồi mới commit offset.
  5. Ghi DLQ thất bại → **không** commit vượt offset lỗi.

### Chặng S3 · Binance WebSocket Producer & Docker Profile `streaming`
- Pin `confluent-kafka` và `websockets` trong `requirements.txt` (rebuild `crypto-quant-runtime:local-v1`).
- Viết `src/streaming/ws_producer.py` (1 kết nối multiplexed 50 mã, lọc `k.x == true`, reconnect 24h có jitter, graceful `SIGTERM` flush).
- Thêm `ws-producer` (`128 MiB`, `0.25 CPU`) và `anomaly-detector` (`192 MiB`, `0.25 CPU`) vào `compose.yaml` dưới `profiles: [streaming]` (`uid 10001`, `--read-only`, `cap-drop ALL`, `0 swap`, log rotation `10m x 3`).
- Giả lập mất hai nến, nhận trùng khi kết nối lại và nhận sai thứ tự. Bù qua REST 5m, đối soát tập khóa UTC, kiểm không gửi cảnh báo cũ. Đo riêng tài nguyên notifier nếu chạy worker tách biệt.

### Chặng S4 · Kiểm chứng live có kiểm soát & Giám sát
- Bật `--profile streaming` với quy tắc ngân sách RAM (**tắt UI không cần thiết** để giữ headroom trong trần `8,192 MiB` WSL2: `redpanda 768M + ws-producer 128M + anomaly-detector 192M = 1,088 MiB`).
- Sau khi được phép, kiểm topic bằng `infra/topics.ps1` và quan sát 1–2 kỳ đóng nến thật. Đối chiếu số mã hoạt động, tập khóa từng kỳ, trễ đến broker, DB và web. Nếu không có nến khớp luật, kiểm đường đi cảnh báo bằng fixture cô lập qua view đến `#radar`. Không tạo tín hiệu giả trên hệ thống thật.
- Bổ sung `--check-streaming` vào `src/ops/watchdog.py` (kiểm consumer lag `> 50 msg` hoặc không có sự kiện quá `15 phút`).
- Đối chiếu mục tiêu [FR-ANA-05](../docs/requirements.md) dưới 15 giây từ đóng nến đến ghi PostgreSQL và đến xác nhận Telegram với cảnh báo đủ điều kiện gửi. Đo riêng độ trễ hiển thị web. Nếu không có tín hiệu thực hoặc chưa được phép gửi, ghi chưa kiểm được độ trễ webhook. Thử ngắn chưa chứng minh ổn định 24/7.
- Khôi phục trạng thái profile, lịch và dịch vụ ban đầu sau khi thử. Bàn giao số khóa kỳ vọng/thực nhận, số bản ghi lỗi, kết quả replay, RAM đỉnh và quyền đọc cho [staging OCI hoặc AWS](../docs/deployment.md). Nếu thiếu khóa chưa giải thích được, giữ Radar tắt và vận hành batch độc lập.
