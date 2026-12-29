# Kafka · thay đổi phạm vi

Thiết kế WebSocket 5 phút đã nghỉ ngày 28/12/2026. Kết quả thử nghiệm cũ nằm trong [HISTORY](../HISTORY.md). Bản lưu local giữ mã nguồn, trạng thái và dữ liệu lịch sử.

P5 đã được đo trên đích riêng với một partition và một writer. Hai DAG thật vẫn kiểm rồi ghi Bronze trực tiếp. [Báo cáo đo](batch-runtime-20261228.md) phân biệt phạm vi và đơn vị của hai phép thử.

Xem [kế hoạch Batch + Kafka](../tasks/batch-kafka-plan.md) cho phương án C, Claim-Check sau Raw, replay và chuyển cloud. [Runbook Docker](docker-local.md#broker-kafka-tùy-chọn) mô tả cấu hình hiện tại.
