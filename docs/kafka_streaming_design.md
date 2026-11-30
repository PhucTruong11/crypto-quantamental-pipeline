# Kafka / Redpanda Streaming: Kiến trúc Live 5m Anomaly Radar (Phase 2)

> Phiên bản: 2.0 | Phạm vi: Phase 2 (Tùy chọn, bật/tắt bằng Docker Compose profile `streaming`) | Liên kết: [VN_stock_pipeline_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_architecture.md) · [dbt_medallion_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/dbt_medallion_design.md) · [airflow_orchestration_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/airflow_orchestration_design.md)

---

## 1. Tầm nhìn & Vì sao dùng Kafka/Redpanda đúng chỗ (Project Vision)

Trong nhiều dự án portfolio, Kafka thường bị "nhồi" một cách gượng ép vào đường Batch (ví dụ dùng Kafka để nhắn Airflow đi kéo 50 mã cổ phiếu mỗi ngày). Dự án này **tách bạch rạch ròi** theo đúng bản chất hệ thống thực tế:

- **Phase 1 (Batch `1h`/`1d`):** Chạy thuần Airflow + Lake + dbt (nhanh, đơn giản, không cần Kafka).
- **Phase 2 (Streaming — đúng 1 Insight Realtime):** Dùng **Binance WebSocket → Kafka/Redpanda → Anomaly Detector** để xây tính năng **Live 5m Anomaly Radar** (phát hiện nổ volume, gom hàng âm thầm / Iceberg Absorption, bán tháo cực điểm chỉ sau vài giây khi nến `5m` đóng).
- **Tại sao chọn Redpanda thay vì Apache Kafka JVM trên VPS 4 GB?**
  - **Tương thích 100% giao thức Kafka API:** Mọi code Python (`confluent-kafka` / `aiokafka`), khái niệm topic, partition, key ordering, consumer group, manual offset commit, DLQ đều giống hệt Apache Kafka; sau này đổi sang Kafka thật hoặc Confluent Cloud chỉ cần đổi 1 biến `KAFKA_BOOTSTRAP`.
  - **Cực nhẹ hạ tầng:** Redpanda viết bằng C++ (không JVM, không ZooKeeper), tốn chỉ **~300–512 MB RAM** (nhẹ hơn 3–4 lần so với Kafka broker), chạy êm ái cùng Airflow và Postgres trên VPS 4 GB RAM.

---

## 2. Kiến trúc Mini-Lambda Pattern (Kết hợp Batch Gold + Realtime Stream)

Điểm "ăn tiền" nhất về mặt tư duy Data Engineering của Phase 2 là **Mini-Lambda Pattern**: tầng Streaming **không** tự lưu và tính lại lịch sử 7 ngày trong bộ nhớ (vừa nặng vừa khó phục hồi khi restart), mà **join trực tiếp sự kiện realtime `5m` với bảng nền `gold.asset_baseline_7d` do tầng Batch `1h` tính sẵn mỗi giờ**.

```mermaid
sequenceDiagram
    autonumber
    participant BATCH as Batch 1h (Airflow + dbt)
    participant PG as Postgres (Serving & Alerts)
    participant WS as Binance WebSocket (:443)
    participant P as ws-producer (Python)
    participant RP as Redpanda / Kafka
    participant D as anomaly-detector (Consumer Group)
    participant TG as Telegram / Discord + Tab 2 UI

    BATCH->>PG: Upsert gold.asset_baseline_7d mỗi giờ
    Note over WS,P: 1 kết nối multiplexed gộp 50 stream @kline_5m (0 REST weight)
    WS->>P: Stream tick kline_5m liên tục
    P->>P: Chỉ nhận khi k.x == true (nến 5m ĐÃ ĐÓNG)
    P->>RP: Produce vào topic raw.kline_5m (key=symbol, acks=all, idempotent)
    RP->>D: Poll batch message (enable.auto.commit=false)
    D->>PG: Refresh cache gold.asset_baseline_7d (TTL 15 phút)
    alt Message hỏng schema / lỗi parse
        D->>RP: Đẩy vào topic dlq.kline_5m (kèm error headers)
    else Nến hợp lệ & vượt ngưỡng bất thường
        D->>PG: Upsert serving.realtime_alerts (ON CONFLICT idempotent)
        D->>TG: Gửi cảnh báo tức thời (có cooldown 15 phút/mã)
    end
    D->>RP: Manual commit offset SAU KHI ghi DB / DLQ thành công
```

---

## 3. Thiết kế Topic, Partition & Retention

| Topic | Partitions | Replication (Local/VPS) | Key | Retention | Compression | Vai trò |
|---|---|---|---|---|---|---|
| `raw.kline_5m` | `3` | `1` | `symbol` (UTF-8, ví dụ `"BTCUSDT"`) | `3 ngày` (hoặc 256 MB) | `lz4` | Dòng sự kiện nến `5m` đã đóng của 50 mã (~14.400 msg/ngày) |
| `dlq.kline_5m` | `1` | `1` | `symbol` | `14 ngày` | `lz4` | Bản ghi lỗi schema, thiếu baseline, hoặc lỗi ghi DB sau khi hết retry |

**Lý do thiết kế từng thông số:**
- **Key = `symbol`:** Đảm bảo mọi nến `5m` của cùng 1 mã luôn rơi vào đúng 1 partition → **bảo toàn thứ tự thời gian (per-symbol ordering)** ngay cả khi scale `anomaly-detector` lên 3 replica.
- **3 Partitions cho 50 mã:** Đủ để học và chứng minh phân tải consumer group mà không gây overhead file descriptor trên VPS nhỏ.
- **Tải lượng thực tế cực nhẹ:** 50 mã × 12 nến `5m`/giờ × 24 giờ = **14.400 message/ngày** (~10 message/phút, ~5 MB/ngày trước nén) — Redpanda xử lý với CPU `< 1%`.

### Schema Message chuẩn (JSON Envelope với `schema_version`)

```json
{
  "schema_version": "1.0",
  "event_id": "BTCUSDT_5m_1795766400000",
  "symbol": "BTCUSDT",
  "interval": "5m",
  "bar_ts": "2026-11-27T08:00:00Z",
  "close_time": "2026-11-27T08:04:59.999Z",
  "open": "94210.50",
  "high": "94890.00",
  "low": "94180.00",
  "close": "94820.10",
  "volume": "412.85",
  "quote_asset_volume": "39045120.42",
  "number_of_trades": 18420,
  "taker_buy_quote_vol": "27912040.15",
  "is_closed": true,
  "produced_at": "2026-11-27T08:05:00.412Z"
}
```

> [!NOTE]
> Giá và khối lượng vẫn giữ dạng **chuỗi thập phân (`string`)** trong JSON message để Consumer parse thành `Decimal`, giữ trọn độ chính xác đồng nhất với tầng Batch.

---

## 4. Thiết kế Producer (`src/streaming/ws_producer.py`)

### 4.1 Kết nối WebSocket bền bỉ qua mốc 24 giờ
- **Endpoint đã kiểm chứng thực tế:** `wss://data-stream.binance.vision:443/stream?streams=btcusdt@kline_5m/ethusdt@kline_5m/...`
  - Dùng cổng **`443`** thay vì `9443` để đi xuyên firewall/proxy doanh nghiệp & cloud dễ dàng, đồng thời tốn **`0` REST API weight**.
- **Lọc nến đã đóng:** Binance đẩy tick cập nhật mỗi ~2 giây cho nến đang chạy (`k.x == false`). Producer **bỏ qua toàn bộ tick trung gian**, chỉ phát message vào `raw.kline_5m` khi `k.x == true`.
- **Xử lý ngắt kết nối 24h của Binance:** Binance chủ động đóng kết nối WebSocket sau mỗi 24 giờ (và yêu cầu trả lời Pong frame). Producer triển khai:
  - `ping_interval=20`, `ping_timeout=60`
  - Vòng lặp reconnect tự động với exponential backoff có jitter (`1s → 2s → 4s → max 30s`) + tự reload danh sách mã `active` từ Postgres/config mỗi khi reconnect.
  - Graceful shutdown khi nhận `SIGTERM` (`producer.flush(timeout=10)`).

### 4.2 Cấu hình Kafka Producer chuẩn Production
```python
PRODUCER_CONFIG = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],   # redpanda:9092
    "acks": "all",                                         # không mất message khi broker ghi nhận
    "enable.idempotence": True,                            # chống gửi trùng khi retry mạng
    "retries": 5,
    "linger.ms": 50,                                       # gom nhẹ các nến đóng cùng mốc 5 phút
    "compression.type": "lz4",
}
```

---

## 5. Thiết kế Consumer & Bộ phát hiện bất thường (`src/streaming/anomaly_consumer.py`)

### 5.1 Ngữ nghĩa xử lý (At-Least-Once + Idempotent Sink)
- `group.id = "anomaly-detector"`
- `enable.auto.commit = False` (tắt auto-commit để không bao giờ mất sự kiện nếu container crash giữa chừng).
- `auto.offset.reset = "latest"` (khi bật mới chỉ bắt cảnh báo hiện tại, không spam Telegram bằng 3 ngày nến cũ).
- **Trình tự xử lý an toàn:** `poll()` → validate Pydantic (`Decimal`) → đối chiếu cache `asset_baseline_7d` → ghi `serving.realtime_alerts` bằng `INSERT ... ON CONFLICT (symbol, bar_ts, alert_type) DO UPDATE` → gửi Telegram (chỉ khi dòng mới chèn và qua bộ lọc cooldown 15 phút) → **`consumer.commit(asynchronous=False)`**.
- Nếu message sai schema hoặc lỗi không phục hồi sau 3 lần thử → ghi nguyên payload + `error_reason` + `original_offset` vào **`dlq.kline_5m`** rồi mới commit offset để không làm kẹt (poison pill) cả partition.

### 5.2 Bốn luật phát hiện bất thường (`Live 5m Anomaly Radar`)

So sánh nến `5m` vừa đóng với `asset_baseline_7d` (`avg_vol_5m_usd`, `avg_taker_buy_7d`):

| Loại tín hiệu (`alert_type`) | Điều kiện kích hoạt | Mức độ | Ý nghĩa thực chiến |
|---|---|---|---|
| `VOL_BREAKOUT` | `rvol >= 3.0` (`quote_vol / avg_vol_5m_usd`) **VÀ** `ret_5m >= +1.8%` **VÀ** `taker_buy_ratio >= 0.62` | 🔴 High (`rvol >= 4.0`) / 🟠 Watch | Bùng nổ dòng tiền mua chủ động đẩy giá bứt phá |
| `STEALTH_ACCUM` | `rvol >= 2.0` **VÀ** `taker_buy_ratio >= 0.68` **VÀ** `abs(ret_5m) < 1.0%` | 🟣 Watch | Gom hàng chủ động âm thầm nhưng giá chưa chạy mạnh |
| `VOL_SPIKE` (Iceberg Absorption) | `rvol >= 3.5` **VÀ** `abs(ret_5m) < 0.6%` | 🟡 Watch | Thanh khoản nổ lớn nhưng giá bị ghìm chặt (hấp thụ lệnh lớn) |
| `SELL_CLIMAX` | `rvol >= 3.0` **VÀ** `ret_5m <= -1.8%` **VÀ** `taker_buy_ratio <= 0.38` | 🔴 High | Bán tháo chủ động đột biến (cảnh báo rủi ro / rũ hàng) |

### 5.3 Bảng Serving Realtime trên Postgres (`serving.realtime_alerts`)

```sql
CREATE TABLE IF NOT EXISTS serving.realtime_alerts (
  symbol           text NOT NULL,
  bar_ts           timestamptz NOT NULL,
  alert_type       text NOT NULL,          -- VOL_BREAKOUT | STEALTH_ACCUM | VOL_SPIKE | SELL_CLIMAX
  severity         text NOT NULL,          -- HIGH | WATCH
  close_price      numeric(28, 10) NOT NULL,
  ret_5m_pct       numeric(10, 4) NOT NULL,
  quote_vol_5m     numeric(28, 10) NOT NULL,
  rvol_vs_7d       numeric(10, 2) NOT NULL,
  taker_buy_ratio  numeric(6, 4) NOT NULL,
  detected_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (symbol, bar_ts, alert_type)
);
CREATE INDEX IF NOT EXISTS idx_realtime_alerts_detected_at
  ON serving.realtime_alerts (detected_at DESC);
```

- DAG `maintenance` hằng đêm tự dọn các cảnh báo cũ hơn `7 ngày` (`DELETE FROM serving.realtime_alerts WHERE detected_at < now() - interval '7 days'`) để bảng luôn nhỏ và nhanh (`< 50 ms` trên Tab 2 Dashboard).

---

## 6. Giám sát, Xử lý sự cố & Chuyển đổi Hạ tầng

- **Giám sát trong DAG `watchdog`:** Gọi Redpanda Admin API (`http://redpanda:9644`) hoặc `rpk group describe anomaly-detector` để đo `consumer_lag`; nếu `lag > 50` hoặc `ws-producer` ngừng gửi > 15 phút → cảnh báo P2.
- **Tự chịu lỗi khi nhánh Streaming tạm gián đoạn:** Nhánh Streaming chỉ phục vụ cảnh báo tức thời và Tab 2 (`Live 5m Radar`). Toàn bộ lịch sử chuẩn phân tích ở Gold (`fact_price_1h`, `screener_score`, `insight_sector`) luôn được **Batch `1h`/`1d` bảo chứng đầy đủ**, không bao giờ bị hổng dữ liệu phân tích dài hạn.
- **Lệnh vận hành nhanh (`rpk`):**
  ```bash
  # Kiểm tra danh sách topic và lag của consumer group
  docker compose exec redpanda rpk topic list
  docker compose exec redpanda rpk group describe anomaly-detector

  # Xem nhanh 5 message mới nhất ở DLQ để debug
  docker compose exec redpanda rpk topic consume dlq.kline_5m -n 5
  ```
- **Tắt/Bật độc lập theo Phase:**
  - Phase 1 (chỉ Batch): `docker compose --profile core --profile ui up -d`
  - Phase 2 (bật thêm Streaming): `docker compose --profile core --profile streaming --profile ui up -d`
