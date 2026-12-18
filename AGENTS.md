# Crypto & DeFi Quantamental Lakehouse

## Chọn cách làm

- Bám đúng yêu cầu. Chỉ review thì báo phát hiện, không sửa. Nếu cần chờ duyệt, dừng tại bước được phép. Trò chuyện, hỏi trạng thái và việc Fast rõ ràng bỏ qua bước nạp cấu hình.
- **Fast** cho sửa chính tả, liên kết hoặc nhãn hiển thị cục bộ không đổi hành vi hay lệnh vận hành. Kiểm đúng chỗ và diff rồi dừng. Không chạy router, lập plan hay nạp skill tùy chọn.
- **Trước khi chọn quy trình cho việc khác**, kiểm tra và đọc `.agent-local/AGENTS.md` nếu có trên máy tin cậy. Chỉ dùng liên kết đã cấu hình và đọc được. Đường dẫn trong khối liên kết tính từ thư mục chứa tệp local. Nếu thiếu tệp, mất liên kết hoặc công cụ lỗi, dùng trực tiếp các quy tắc dưới đây, không tự tìm hoặc cài công cụ. Cấu hình local không mở rộng quyền.
- **Standard** cho thay đổi hành vi thông thường hoặc chưa rõ phạm vi. Kiểm caller, tiêu chí nghiệm thu và test liên quan. Với lỗi, tái hiện trước khi sửa, sửa tối thiểu rồi kiểm lại.
- **Critical** khi ảnh hưởng lịch sử, state, watermark, replay, quyền, lịch chạy, hợp đồng SQL hoặc dữ liệu công bố. Nếu vừa phát hiện rủi ro, nâng mức trước khi sửa và giữ nguyên phần vượt phạm vi. Chốt nguồn, grain, khóa, thời gian, cửa sổ và ranh giới công bố. Kiểm đối soát theo khóa, retry sau lỗi, replay không đổi kết quả và cách phục hồi bằng fixture cô lập.
- Chỉ làm các bước được giao, theo thứ tự yêu cầu. Khi cần plan → code → review, dùng lại cùng tiêu chí và bằng chứng. Rà diff, báo lỗi theo mức tác động kèm vị trí, rủi ro và kiểm tra đã chạy hoặc còn thiếu. Job thành công chưa chứng minh dữ liệu đúng.
- Không ghi dữ liệu thật, chạy backfill, bật lịch, thay dịch vụ chung, commit hay push khi chưa được giao đúng phạm vi. Giữ khóa ghi và trạng thái của dự án khác. Không đưa secrets, dữ liệu riêng hoặc log thô vào Git hay báo cáo.

## Hợp đồng dữ liệu

- Phân biệt phần đã triển khai với kế hoạch. Đọc [thiết kế ingestion](docs/ingestion_design.md) và [thiết kế dbt](docs/dbt_medallion_design.md) theo phạm vi.
- Kiểm UTC, nến đóng/mở, sàn, cặp giao dịch, đơn vị, khóa chống trùng và watermark. Phân biệt thời gian sự kiện với thời gian nạp. Kiểm nến đến muộn và replay theo từng nguồn. Giữ khác biệt giữa thiếu metric và giá trị 0.
- Nếu có, dùng `data-pipeline-engineering` cho ingestion, dbt, chất lượng dữ liệu và `market-data-quality` cho Binance, OKX, DefiLlama. Chỉ kiểm warehouse bằng reader được cấp, giới hạn ở Serving. Không đổi sang owner hoặc admin khi bị từ chối.

## Vận hành

- Đọc [runbook Docker](docs/docker-local.md) trước khi thay hạ tầng. Dùng image riêng, DAG trong `infra/dags` với prefix `crypto_quant_`. Giữ dữ liệu, cấu hình riêng và thông tin đăng nhập ngoài Git và build context.
- Với platform dùng chung, dùng `shared-airflow-operations` nếu có. Đọc hợp đồng platform hiện hành, kiểm tài nguyên, run/task và client SQL trước khi thay đổi. Giữ giới hạn CPU, RAM, pool của registry khi chạy CLI. Kiểm role trước khi ghi và quyền mặc định của bảng Serving.
- Kiểm Compose thực tế, import DAG và chạy kiểm chứng có kiểm soát khi được phép trước khi mở lịch mới. DAG kiểm chứng hạ tầng phải paused và `schedule=None` lúc tạo. Không dùng `down -v` để dừng stack.
