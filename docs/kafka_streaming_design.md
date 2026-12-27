# Kafka và Redpanda · Thiết kế cảnh báo nến 5 phút

[Mục lục](README.md) · [Kế hoạch triển khai Phase 2](../tasks/phase2-streaming-plan.md) · [Docker](docker-local.md#profile-streaming-và-ram) · [Baseline Gold](../dbt/models/gold/asset_baseline_7d.sql)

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

Batch Hourly tính mức tham chiếu 7 ngày. Worker chạy liên tục, nhận cập nhật WebSocket và chỉ đánh giá khi nến 5 phút đóng. Airflow không cần tạo một DAG run mỗi 5 phút. Với 50 mã hoạt động đủ ngày UTC, dự kiến 50 × 288 = **14.400 khóa nến/ngày**. Số cảnh báo có thể bằng 0.

Ví dụ nến BTCUSDT mở 08:00, đóng lúc 08:05 UTC. Ghép baseline đã công bố và không chứa nến đó. Nếu đủ điều kiện, detector ghi cảnh báo và yêu cầu gửi trong cùng giao dịch. Web Serving [tự tải lại sau 60 giây](../web/frontend/src/main.tsx) khi đang hoạt động. Đo riêng thời gian từ đóng nến đến ghi DB, đến webhook và đến lúc người xem thấy trên web.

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
    participant N as Outbox notifier
    participant TG as Telegram hoặc Discord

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
        D->>PG: Ghi state.realtime_alerts và outbox trong một giao dịch
    end
    D->>RP: Commit liên tục sau khi xử lý hoặc DLQ xác nhận
    N->>PG: Nhận yêu cầu đang chờ
    N->>TG: Gửi theo cooldown 15 phút mỗi mã
    N->>PG: Ghi nhận kết quả gửi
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
- **Cảnh báo hợp lệ.** Kiểm schema, mapping và baseline, ghi `state.realtime_alerts` cùng outbox trong một transaction. Commit offset liên tục sau khi transaction thành công. Notifier gửi riêng. Nếu DB hoặc broker mất kết nối, tạm dừng partition bị ảnh hưởng và thử lại, giữ nguyên offset chưa xử lý.
- Nếu message sai schema hoặc lỗi không phục hồi sau 3 lần thử → ghi nguyên payload + `error_reason` + `original_offset` vào **`dlq.kline_5m`** rồi mới commit offset để không làm kẹt (poison pill) cả partition.

### Hợp đồng giữa Gold và consumer

Đối chiếu với [SQL hiện hành](../dbt/models/gold/asset_baseline_7d.sql). Các điều kiện dưới đây dành cho detector dự kiến.

1. **Chuẩn hóa mã.** Key phía broker trong ví dụ là `BTCUSDT`, mã nội bộ là `BTC`. Dùng mapping Binance của danh mục có hiệu lực. Không cắt cố định bốn ký tự của mọi instrument.
2. **Chọn đúng thời điểm.** Dùng bản đã công bố tại lúc quyết định. Với `bar_ts` là giờ mở nến 5m và `as_of_bar_ts` là giờ mở nến 1h, yêu cầu `as_of_bar_ts + 1h ≤ bar_ts`. Đề xuất tuổi tính từ giờ mở baseline đến `bar_ts` tối đa 3 giờ. TTL cache 15 phút không thay thế kiểm tuổi. Thiếu phiên bản lịch sử phù hợp khi bù thì ghi thiếu bằng chứng, không lấy baseline tương lai.
3. **Kiểm độ phủ.** Model hiện có gắn `READY` khi đủ 120 trong 168 giờ, còn lại là `WARMUP`. Mốc neo tính chung. Kiểm thêm nến hợp lệ gần nhất từng mã và dừng phát tín hiệu nếu không xác minh được độ mới.
4. **Kiểm công thức.** `avg_vol_5m_usd` là trung bình quote volume giờ chia 12. Đây là ước lượng, với BTCUSDT đơn vị gốc là USDT. Không tính RVOL khi nền thiếu hoặc không dương.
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

### 5.3 Hợp đồng ghi và đọc cảnh báo

Thiết kế theo [kế hoạch S1–S2](../tasks/phase2-streaming-plan.md). Chưa có migration cho Radar trong [sql/serving](../sql/serving/).

| Đích dự kiến | Hợp đồng |
|---|---|
| `state.realtime_alerts` | Một dòng cho mỗi `(symbol, bar_ts, alert_type)`. Giữ giá và quote volume dạng `numeric(38,18)`, mốc phát hiện, phiên bản luật và tham chiếu Hourly. Dùng tỷ lệ dạng thập phân khi tính, `ret_5m_pct` theo điểm phần trăm khi hiển thị |
| `state.alert_deliveries` | Khóa chống trùng bền vững theo sự kiện và kênh, kiểm cooldown cùng giao dịch. Replay sau 15 phút vẫn không tạo yêu cầu mới cho cùng cảnh báo |
| `serving.realtime_alerts` | View chỉ đọc cho dashboard. [Truy vấn hiện có](../dashboard/data.py) lấy tối đa 100 dòng mới nhất gồm `symbol`, `bar_ts`, `alert_type`, `severity`, `close_price`, `rvol_vs_7d`, `detected_at` |

Bốn luật là giả thuyết cần đo. Các tên như “gom” chỉ mô tả mẫu hình quan sát được, chưa xác nhận động cơ của người giao dịch.

## 6. Giám sát và phục hồi

- **Consumer lag** đo khoảng cách giữa vị trí xử lý và cuối partition. Kiểm thêm thời điểm event cuối vì lag bằng 0 vẫn có thể do producer đã ngừng. Ngưỡng thử nghiệm là trên 50 message hoặc 15 phút không có sự kiện.
- **Ngắt WebSocket.** Theo dõi mốc nến đóng liên tục riêng từng cặp. Khi reconnect, lấy bù REST 5m từ kỳ kế tiếp đến biên đóng gần nhất, gộp với WS theo sàn, cặp, khung và giờ mở UTC. Nếu hai payload cùng khóa khác giá trị, lưu bằng chứng và đối soát trước khi dùng. Không phát thông báo cũ khi replay. Offset của broker và watermark giờ/ngày không thay được mốc này.
- **Broker local** có một replica. Nếu mất volume, cần nguồn phục hồi khác. Thời gian giữ message có thể ngắn hơn dự kiến khi chạm giới hạn dung lượng.
- **Thử nghiệm trước khi bật** gồm duplicate, timeout DB, DLQ chưa xác nhận, crash giữa ghi DB và commit, baseline cũ và khởi động lại sau thời gian retention. Xem [profile streaming và RAM](docker-local.md#profile-streaming-và-ram) trước khi dùng broker.

## 7. Mở rộng sau khi 5m ổn định

[P7](../tasks/roadmap.md) thử nến đóng 1m làm cảnh báo sớm, 5m xác nhận, 15m kiểm tính liên tục. Với 50 mã, 1m có 72.000 khóa/ngày, gấp 5 lần 5m. Giữ 1h và 1d làm bối cảnh. Dùng một nguồn 1m nếu tái tạo đúng OHLCV và volume mua cho 5m/15m, đủ 5 hoặc 15 kỳ liên tiếp theo biên UTC. Thiếu kỳ thì bù hoặc đánh dấu thiếu. So từng khóa với nến chuẩn của sàn trước khi thay nguồn.

Nếu cần nghiên cứu, thiết kế lưu nến đóng riêng trong Parquet trước khi hết retention broker. Đo dung lượng và tránh tranh khóa với batch. Khi đủ lịch sử, thử baseline trực tiếp từ nến 5m đã có trước thời điểm quyết định. So với bản chia 12 trên cùng cửa sổ, cùng định nghĩa tín hiệu sai và chi phí xử lý. Giữ bản 5m ban đầu nếu kết quả chưa thuyết phục.
