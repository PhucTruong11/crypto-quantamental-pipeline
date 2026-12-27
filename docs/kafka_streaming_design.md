# Kafka và Redpanda · Thiết kế cảnh báo nến 5 phút

[Mục lục](README.md) · [Docker](docker-local.md#profile-streaming-và-ram) · [Gold](dbt/gold-plan.md)

**Đã có** cấu hình broker, [khởi tạo topic](../infra/topics.ps1), [baseline 7 ngày](../dbt/models/gold/asset_baseline_7d.sql) do Hourly công bố và phần hiển thị Radar. **Đang thiết kế** producer, consumer, bảng cảnh báo và gửi thông báo. Các bước bên dưới mô tả kiến trúc đích. Giao diện chỉ hiện cảnh báo nếu có nguồn `serving.realtime_alerts`.

## 1. Từ nến BTC đến offset

| Thành phần | Vai trò trong ví dụ BTCUSDT |
|---|---|
| REST và WebSocket | REST yêu cầu một khoảng để lấy bù. WebSocket nhận cập nhật liên tục. Producer chỉ phát khi nến 5 phút đã đóng. |
| Kafka API và Redpanda | Ứng dụng dùng giao thức Kafka, broker local là Redpanda. Khi đổi broker cần thử client, xác thực, cấu hình topic, giới hạn và hành vi retry. |
| Topic, key và partition | Topic chứa luồng sự kiện. Key BTCUSDT giúp các sự kiện cùng mã đi cùng partition khi giữ ổn định quy tắc phân phối. Thứ tự chỉ được xét trong partition. |
| Consumer group | Các consumer cùng nhóm chia nhau partition. Với ba partition, tối đa ba consumer cùng nhóm nhận việc đồng thời từ topic đó. |
| Offset và watermark | Offset đánh dấu vị trí đọc trong một partition theo nhóm. Watermark batch đánh dấu mốc nến của một mã và dataset. Không thể dùng offset làm timestamp. |
| DLQ và quarantine | DLQ lưu sự kiện stream lỗi kèm vị trí gốc. Quarantine batch lưu dòng lỗi liên kết với run. Cả hai cần lý do và quy trình kiểm lại. |

**Ví dụ lỗi.** Consumer đọc offset 41, ghi cảnh báo thành công rồi dừng trước khi commit vị trí kế tiếp 42. Khi đọc lại 41, khóa `(symbol, bar_ts, alert_type)` giúp tránh thêm dòng trùng. Nếu event 41 chưa xử lý xong, không commit vượt nó chỉ vì 42 đã xong. Thông báo bên ngoài cần kiểm riêng. Có thể lưu yêu cầu gửi cùng transaction với cảnh báo rồi dùng worker theo dõi trạng thái gửi và khóa chống trùng.

**Ví dụ tính tín hiệu.** Với baseline 5 phút 100.000 USDT và nến mới 350.000 USDT, RVOL bằng 3,5. Kết hợp mức tăng 2% và tỷ lệ mua 65% sẽ thỏa luật VOL_BREAKOUT đề xuất. Baseline thiếu, bằng 0 hoặc quá hạn thì chưa đủ cơ sở kết luận. Kiểm đơn vị, loại nến hiện tại khỏi baseline và dùng cùng mã sau chuẩn hóa.

## 2. Kiến trúc Mini-Lambda Pattern (Kết hợp Batch Gold + Realtime Stream)

Điểm "ăn tiền" nhất về mặt tư duy Data Engineering của Phase 2 là **Mini-Lambda Pattern**: tầng Streaming **không** tự lưu và tính lại lịch sử 7 ngày trong bộ nhớ (vừa nặng vừa khó phục hồi khi restart), mà **join trực tiếp sự kiện realtime `5m` với bảng nền `asset_baseline_7d` do tầng Batch `1h` tính sẵn mỗi giờ**.

```mermaid
---
config:
  look: classic
---
sequenceDiagram
    autonumber
    participant BATCH as Batch 1h (Airflow + dbt)
    participant PG as Postgres (Serving & Alerts)
    participant WS as Binance WebSocket (:443)
    participant P as ws-producer (Python)
    participant RP as Redpanda / Kafka
    participant D as anomaly-detector (Consumer Group)
    participant TG as Telegram / Discord + Tab 2 UI

    BATCH->>PG: Công bố asset_baseline_7d cùng bản Hourly
    Note over WS,P: 1 kết nối multiplexed gộp 50 stream @kline_5m
    WS->>P: Stream tick kline_5m liên tục
    P->>P: Chỉ nhận khi k.x == true (nến 5m ĐÃ ĐÓNG)
    P->>RP: Produce vào topic raw.kline_5m (key=symbol, acks=all, idempotent)
    RP->>D: Poll batch message (enable.auto.commit=false)
    D->>PG: Refresh cache asset_baseline_7d (TTL 15 phút)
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
| `raw.kline_5m` | `3` | `1` | `symbol` (UTF-8, ví dụ `"BTCUSDT"`) | `3 ngày`, `retention.bytes=268435456` | `lz4` | Dòng sự kiện nến `5m` đã đóng của 50 mã (~14.400 msg/ngày) |
| `dlq.kline_5m` | `1` | `1` | `symbol` | `14 ngày` | `lz4` | Bản ghi lỗi schema, thiếu baseline, hoặc lỗi ghi DB sau khi hết retry |

### Thứ tự trên broker và thứ tự thị trường

[Script tạo topic](../infra/topics.ps1) tạo topic còn thiếu rồi mô tả cấu hình. Nếu topic đã tồn tại, cần so giá trị thực với cấu hình mong muốn. Chỉ sửa script chưa làm số partition của topic cũ thay đổi.

Giữ key BTCUSDT và cùng quy tắc phân phối giúp đưa các bản ghi vào cùng partition. Consumer có thể đọc offset 41 rồi 42 nhưng vẫn gặp nến 08:10 trước nến 08:05 do kết nối lại hoặc phát bù. So `bar_ts` trước khi cập nhật trạng thái theo thời gian. Nếu tăng số partition, cần kiểm lại việc phân phối key và thứ tự xử lý.

Có thể dự tính 14.400 nến đóng mỗi ngày cho 50 mã. Trung bình 10 message/phút che mất đặc điểm 50 mã có thể cùng đóng nến trong vài giây. Đo lag ngay tại biên 5 phút, thời gian DB upsert, độ trễ từ `close_time` đến khi ghi cảnh báo và lượng byte thực trước khi quyết định scale.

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
  - Đây là kết nối WebSocket. Kiểm khả năng kết nối từ môi trường triển khai và giới hạn của nguồn trước khi chọn region.
- **Lọc nến đã đóng:** Binance đẩy tick cập nhật mỗi ~2 giây cho nến đang chạy (`k.x == false`). Producer **bỏ qua toàn bộ tick trung gian**, chỉ phát message vào `raw.kline_5m` khi `k.x == true`.
- **Xử lý ngắt kết nối 24h của Binance:** Binance chủ động đóng kết nối WebSocket sau mỗi 24 giờ (và yêu cầu trả lời Pong frame). Producer triển khai:
  - `ping_interval=20`, `ping_timeout=60`
  - Vòng lặp reconnect tự động với exponential backoff có jitter (`1s → 2s → 4s → max 30s`) + tự reload danh sách mã `active` từ Postgres/config mỗi khi reconnect.
  - Graceful shutdown khi nhận `SIGTERM` (`producer.flush(timeout=10)`).

### 4.2 Mẫu cấu hình producer cần kiểm thử
```python
PRODUCER_CONFIG = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],   # crypto-quant-redpanda:9092
    "acks": "all",                                         # chờ replica đồng bộ xác nhận, local chỉ có một bản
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
- `enable.auto.commit = False` (xác nhận sau khi xử lý thành công).
- `auto.offset.reset = "latest"` (khi thiếu offset hợp lệ sẽ bắt đầu ở cuối, cần cơ chế bù nếu muốn đọc lịch sử).
- **Trình tự dự kiến cho cảnh báo** `poll()` → validate Pydantic (`Decimal`) → đối chiếu cache `asset_baseline_7d` → ghi `serving.realtime_alerts` bằng `INSERT ... ON CONFLICT (symbol, bar_ts, alert_type) DO UPDATE` → gửi Telegram (chỉ khi dòng mới chèn và qua bộ lọc cooldown 15 phút) → **xác nhận vị trí đã xử lý liên tục trên từng partition**.
- Nếu message sai schema hoặc lỗi không phục hồi sau 3 lần thử → ghi nguyên payload + `error_reason` + `original_offset` vào **`dlq.kline_5m`** rồi mới commit offset để không làm kẹt (poison pill) cả partition.

### Hợp đồng giữa Gold và consumer

Một message hợp lệ vẫn chưa đủ để phát cảnh báo. Cần nối đúng mã, đúng đơn vị và đúng phiên bản baseline. Các bước sau diễn giải [mẫu Gold mục 6.3](dbt/gold-plan.md#63-dbtmodelsgoldasset_baseline_7dsql).

1. **Chuẩn hóa mã.** Key phía broker trong ví dụ là `BTCUSDT`, mã nội bộ là `BTC`. Dùng mapping Binance của danh mục có hiệu lực. Không cắt cố định bốn ký tự của mọi instrument.
2. **Chọn đúng thời điểm.** Ghi nhận mốc nến giờ `as_of_bar_ts`, thời gian công bố và phiên bản baseline. Chỉ dùng bản có sẵn tại thời điểm tính tín hiệu. Nếu phát lại quá khứ, lấy baseline tương ứng lịch sử thay vì bản mới nhất hôm nay.
3. **Kiểm độ phủ.** Mẫu Gold nhìn lại 168 giờ. Có từ 120 giờ hợp lệ thì gắn `READY`, dưới đó là `WARMUP`. Đây là ngưỡng đề xuất. Cờ READY chưa đảm bảo nến cuối của từng mã còn mới vì mốc neo tính chung.
4. **Kiểm công thức.** `avg_vol_5m_usd` trong bản thảo lấy trung bình quote volume giờ chia 12. Đây là **ước lượng theo giờ**, chưa đo phân phối volume 5 phút thực. Với BTCUSDT, giá trị gốc tính bằng USDT. Nếu chưa quy đổi, phải công bố rõ đơn vị trước khi sử dụng nhãn USD.
5. **Xử lý kết quả.** Nến hợp lệ không trúng luật vẫn được coi là xử lý xong. Với sự kiện thiếu baseline tạm thời, phân biệt trường hợp đang khởi tạo, dữ liệu đến muộn và mapping sai. Tránh kích hoạt tín hiệu bằng giá trị nền giả.

| Điểm dừng | Khi consumer chạy lại | Cách nghiệm thu đề xuất |
|---|---|---|
| Trước khi DB xác nhận | Đọc lại sự kiện chưa commit | Không mất cảnh báo đủ điều kiện |
| DB đã ghi, offset chưa commit | Có thể upsert lại cùng khóa | Một khóa chỉ có một hàng. Không gửi thêm thông báo vì retry |
| DB đã ghi, tiến trình dừng trước khi gửi | Nếu chỉ gửi khi insert mới, có thể mất thông báo | Lưu yêu cầu gửi bền vững cùng giao dịch và kiểm trạng thái gửi riêng |
| Đã gửi nhưng chưa lưu xác nhận | Có nguy cơ gửi hai lần | Dùng mã sự kiện ổn định và cơ chế chống trùng phía nhận nếu có. Không hứa gửi đúng một lần khi chưa kiểm cả hai đầu |
| Ghi DLQ thất bại | Chưa có nơi giữ bằng chứng | Không commit vượt offset lỗi. Cảnh báo và thử lại có giới hạn |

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

Đây là DDL đề xuất. So độ chính xác `numeric(28,10)` với hợp đồng Bronze `DECIMAL(38,18)` trước khi triển khai. Kiểm giá cực nhỏ, giá trị bị làm tròn, đơn vị của `ret_5m_pct` và cờ cảnh báo khi baseline thiếu.

## 6. Giám sát và phục hồi

- **Consumer lag** đo khoảng cách giữa vị trí xử lý và cuối partition. Kiểm thêm thời điểm event cuối vì lag bằng 0 vẫn có thể do producer đã ngừng. Ngưỡng thử nghiệm là trên 50 message hoặc 15 phút không có sự kiện.
- **Ngắt WebSocket** cần so mốc 5 phút cuối với giờ thực, phát hiện khoảng trống và quyết định bù. Batch 1h/1d vẫn có thể chạy độc lập nhưng không khôi phục được trình tự nến 5 phút đã mất.
- **Broker local** có một replica. Nếu mất volume, cần nguồn phục hồi khác. Thời gian giữ message có thể ngắn hơn dự kiến khi chạm giới hạn dung lượng.
- **Thử nghiệm trước khi bật** gồm duplicate, timeout DB, DLQ chưa xác nhận, crash giữa ghi DB và commit, baseline cũ và khởi động lại sau thời gian retention. Xem [profile streaming và RAM](docker-local.md#profile-streaming-và-ram) trước khi dùng broker.
