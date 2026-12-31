# Chọn mô hình và cách triển khai cho QuantVision

[Roadmap](../tasks/roadmap.md#versions) · [Quant Research](quant_research.md) · [ML và AI](ai_ml_harness.md) · [Ngân sách máy](deployment.md#research-budget)

Rà soát ngày 30/12/2026. Các liên kết dưới đây cố định theo commit đã đọc. Kết quả thử nghiệm thuộc về tác giả từng repo. Chưa chạy lại các hệ thống trên cùng máy hoặc cùng dữ liệu. Các quyết định cho QuantVision là kế hoạch.

## 1. Năm dự án giải quyết những bài toán khác nhau

### VN Stocks · Giữ lý do thiếu điểm

[SQL Quality Minus Junk](https://github.com/trankhoaan/VN_stocks_quantamental_screener/blob/510d4f513f741aa176a4ad494a42c599b050b3c3/transform/models/gold/qmj/gold_qmj_z_final.sql) kết hợp lợi nhuận, tăng trưởng và an toàn theo mã và quý. Mô hình dbt này xuất trạng thái đủ điều kiện cùng nguyên nhân thiếu từng nhóm. Đây là công thức tính điểm. Không có cơ sở từ tệp này để gọi đó là mô hình ML dự báo. [Kafka consumer](https://github.com/trankhoaan/VN_stocks_quantamental_screener/blob/510d4f513f741aa176a4ad494a42c599b050b3c3/load/kafka_consumer.py) xử lý yêu cầu lấy dữ liệu nguồn, khác với sự kiện sau khi công bố ở lab P6.3 của QuantVision.

- **Q1 và H1.** Tính lý do thiếu cho từng nhân tố từ dữ liệu đã kiểm. Tách không áp dụng, chưa công bố tại T, quá cũ, mẫu số bằng 0 và thiếu bằng chứng. LLM chỉ diễn giải lý do đã xác định.
- **Ca sai cần tránh.** Khi 4/6 nhân tố có dữ liệu, không tự điền 0 cho hai nhân tố còn lại hoặc so điểm với nhóm đủ 6 mà bỏ qua độ phủ. Báo cả số mã đủ điều kiện theo ngành. Không cần thêm Kafka vào ingestion để giải quyết vấn đề này.

### AI RISSER · Tách nhà cung cấp API, model sinh và model embedding

[README](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/README.md) có huy hiệu Gemini 3.1 Pro. Tại commit đã xem, [router](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/agent_core/sub_agents/router/router_node.py), [SQL Expert](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/agent_core/sub_agents/sql_expert/sql_node.py) và [QA](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/agent_core/sub_agents/qa_agent/qa_node.py) truyền `gemma-4-31b-it` cho [hàm gọi API](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/agent_core/utils.py). [Qdrant manager](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst/blob/de0ef69d4d6388b694cae0ef71cde80f9553f0e1/agent_core/qdrant_manager.py) dùng `gemini-embedding-2` cho vector. Không thể suy ra model đang chạy thực tế chỉ từ huy hiệu hoặc tên SDK.

- **H2.** Một cấu hình tập trung theo vai trò. Ghi model yêu cầu, model trả về nếu có, phiên bản prompt, công cụ, nguồn và chi phí từng lượt. Câu hỏi mẫu về điểm và freshness có đường trả lời bằng bảng mà không cần LLM.
- **H4.** Tra định nghĩa chỉ số và schema trước. Không truy xuất giá hiện tại bằng tìm kiếm ngữ nghĩa. Nếu lưu kết quả, khóa theo phạm vi quyền, tham số chuẩn hóa, release từng scope và phiên bản định nghĩa. Phải kiểm độ mới lại cả khi cache trúng. Kiểm thử hai phiên có cùng câu hỏi nhưng khác quyền hoặc cutoff.

### FraudStream · Đánh giá riêng mô hình và hạ tầng

[Mã huấn luyện](https://github.com/hiendat04/fraudstream/blob/cf409a4b2d382afaed9df188461b2a51651ccab1/ml/src/fraudstream_ml/train.py) dùng XGBoost phân loại, cân bằng lớp, chọn cấu hình và dừng sớm theo validation. Tác giả lưu thứ tự cột và ngưỡng cùng model. [Giới hạn dữ liệu](https://github.com/hiendat04/fraudstream/blob/cf409a4b2d382afaed9df188461b2a51651ccab1/README.md) nêu rõ giao dịch tổng hợp. PR-AUC của fraud không đo khả năng xếp hạng lợi suất.

[Cấu hình mặc định](https://github.com/hiendat04/fraudstream/blob/cf409a4b2d382afaed9df188461b2a51651ccab1/docs/ml_and_llm/02_global_model_config.md) mô tả Qwen3-4B qua gateway, llm-d và llama.cpp. Có [cấu hình nhỏ 1.7B](https://github.com/hiendat04/fraudstream/blob/cf409a4b2d382afaed9df188461b2a51651ccab1/k8s/agents/small-model-config.yaml) riêng. Trong [thử nghiệm CPU](https://github.com/hiendat04/fraudstream/blob/cf409a4b2d382afaed9df188461b2a51651ccab1/k8s/llm/bench/results/summary.md), đổi lượng tử hóa Q4_K_M sang Q4_0 cải thiện tốc độ sinh từ 4,0 lên 7,6 token/s. Trong phép thử định tuyến khác, số lần trúng cache là 9/14 so với 5/13. Trung vị chờ token đầu giảm từ 47,0 xuống 10,7 giây nhưng p95 vẫn khoảng 49 giây. Mẫu nhỏ, hai phép thử không cộng gộp được.

- **M5–M9.** Lưu tên, thứ tự, kiểu, đơn vị và phiên bản feature cùng artifact. Khi đầu vào đổi cột hoặc đơn vị, từ chối suy luận thay vì mặc định điền 0.
- **H3.** Đo thời gian chờ đầu tiên và thời gian hoàn tất riêng. Báo p50, p95, số mẫu và tỷ lệ hoàn tất đúng hạn theo cache hit/miss. Chạy lại bộ kiểm chọn tool sau khi đổi lượng tử hóa.

### E-Wallet · Giới hạn nhiệm vụ của LLM và đo bộ nhớ thực

[Các estimator](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/ai_platform/ml/modeling/models.py) và [mã đánh giá](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/ai_platform/ml/modeling/evaluation.py) tách học model khỏi chọn ngưỡng. [Báo cáo triển khai](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/docs/edai2/mlops/ML_PIPELINE_SERVING.md) so Random Forest với HistGradientBoosting, đưa HGB v5 sau Fraud API qua KServe. Đợt nghiệm thu HTTP thành công không thay thế kiểm thử chịu tải. [Bộ kiểm point-in-time](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/docs/edai1/novel_ideas/02_PIT_LEAKAGE_PREVENTION.md) đối chiếu kết quả với phép tính độc lập từ dữ liệu gốc.

[Kiến trúc LLM](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/docs/edai2/llm/LLM_PLATFORM.md) dùng Qwen3-0.6B trên vLLM CPU. Chỉ coordinator dùng LLM chọn tool và tham số. Các bước chuyên môn nhận dữ liệu có kiểu. [Cấu hình GKE](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/infra/helm/llm-agent-platform/values-gke-cpu.yaml) ghi nhận một lần vượt giới hạn 8 GiB khi gọi tool thật, sau đó giảm KV cache từ 4 xuống 2 GiB và đặt giới hạn 10 GiB. Đây là một cấu hình cụ thể, không phải mức RAM tối thiểu của Qwen.

[Thử nghiệm 0.6B và 1.7B](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/docs/edai2/platform/LLM_AB_DESIGN.md) phân biệt kiểm tra tương thích local và bài thử thay cả model lẫn CPU/GPU. [Thử nghiệm định tuyến](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/cd0926721b24a7e31bdc0cd9b81e125a9d54ee6a/docs/edai2/llm/BENCHMARK_RESULTS.md) cho thấy p95 cải thiện ở hai yêu cầu đồng thời nhưng xấu đi ở bốn và tám.

- **M3.** Tự tính một nhóm khóa sát thời điểm công bố từ bản sao gốc. Không dùng lại hàm tạo feature để tạo đáp án kỳ vọng.
- **H1–H3.** Dùng một router, các hàm Python có kiểu và reader giới hạn. Thử ít nhất các mức đồng thời 1, 2 và 4 trong lab. Tính cả bộ nhớ tiến trình, KV cache và thời điểm gọi tool đầu tiên. Không đặt vLLM trên Lightsail 4 GB.

### Multi-channel · Chỉ thay model sau khi so cùng dữ liệu

[Thư viện huấn luyện](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/ad845b949af17a56a117ce5ce361c2dd6e2d2525/ml/train_lib.py) chia theo ngày, dùng LightGBM phân loại với seed cố định, 200 cây và 15 lá. [Pipeline](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/ad845b949af17a56a117ce5ce361c2dd6e2d2525/docs/ml-llm-platform/training_pipeline.md) so ứng viên, baseline và model đang dùng trên cùng tập. QuantVision cần khóa tập test cuối và dùng validation cho các vòng lựa chọn lặp lại.

[Báo cáo inference](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/ad845b949af17a56a117ce5ce361c2dd6e2d2525/docs/ml-llm-platform/llm_inference_platform.md) mô tả Qwen2.5-1.5B-Instruct và nhánh 0.5B. Thử nghiệm CPU với bản 0.5B ghi khoảng 5 GiB mỗi replica vLLM so với dưới 1 GiB cho llama.cpp. [Quy tắc A/B](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/ad845b949af17a56a117ce5ce361c2dd6e2d2525/scripts/llm/ab_gate.py) yêu cầu model nhỏ đạt ngưỡng và không kém bản đối chứng. [Kiểm thử agent](https://github.com/Babyfat012/multi-channel-data-ai-platform/blob/ad845b949af17a56a117ce5ce361c2dd6e2d2525/docs/ml-llm-platform/agents.md) ghi nhận trường hợp model viết lời gọi công cụ thành văn bản thay vì thực thi.

- **M6–M7.** So dự báo theo cặp trên cùng mã và cùng T. Dùng khối ngày khi ước lượng bất định để giữ tương quan giữa mã và phụ thuộc thời gian. Không sao chép tham số phân loại sang hồi quy lợi suất.
- **H3.** Chỉ chấp nhận lời gọi khi có sự kiện thực thi từ ứng dụng, đối số hợp lệ, kết quả thành công và release đúng. Văn bản trông giống JSON không chứng minh tool đã chạy.

## 2. Các phép thử đầu tiên của QuantVision

| Thứ tự | Đối chứng và ứng viên | Giữ cố định | Quyết định |
|---|---|---|---|
| Q1–Q4 | Điểm hiện tại và báo cáo tách nguyên nhân thiếu | Danh mục, cutoff, tập mã và quy tắc điểm | Báo cáo mới giải thích được ca PARTIAL mà không thay thứ hạng cũ |
| M4 | Dự báo 0 và momentum, sau đó Ridge giá + volume so với Ridge thêm taker flow | Cùng khóa, thời gian chia, nhãn 24 giờ, biến đổi chỉ fit trên train | Đo MAE từng kỳ và Rank IC khi đủ mã. Tách tác dụng của feature khỏi thay đổi thuật toán |
| M5–M7 | Ridge so với LightGBM hồi quy khi đủ mẫu | Bộ biến đã chốt, ngân sách tìm tham số, phí và độ trễ | Chọn trên validation. Chỉ mở test cuối một lần cho quyết định. Nếu thất bại, ghi kết quả và đợi kỳ ngoài mẫu mới |
| H1–H3 | Bảng trả lời theo mẫu, một model API nhỏ hỗ trợ tool, một model API mạnh làm đối chứng | Bộ câu hỏi tiếng Việt, schema, tool, nguồn, phiên bản dữ liệu và giới hạn đầu ra | Ưu tiên bản rẻ nhất đạt yêu cầu chất lượng và độ trễ. Không mặc định mọi câu hỏi phải gọi LLM |
| H4 trở đi | Nếu cần chạy riêng, thử Qwen3-1.7B và 4B lượng tử hóa với llama.cpp trên máy nghiên cứu | Cùng máy, số luồng, context, parser và câu hỏi. Đổi một biến mỗi lượt | So với API theo độ đúng, chi phí và RAM. Chỉ thử sau khi có lý do về chi phí, riêng tư hoặc độ trễ |

**Quy tắc chọn trước khi đo**

1. Ghi ngày cắt, số kỳ tối thiểu, mức cải thiện có ý nghĩa, ngân sách và giới hạn độ trễ trước thử nghiệm. Chưa đủ kỳ độc lập thì chưa duyệt model. Không so điểm số của hai ngành khác nhau.
2. H3 dùng tối thiểu 20 câu định lượng có đáp án độc lập và nhóm riêng về quyền, dữ liệu cũ, lỗi công cụ, đổi release và câu hỏi mơ hồ. Đạt ít nhất 95% định lượng. Sai quyền, sai release hoặc bịa số chặn phát hành. Lặp lại các câu dễ sai, báo cả số lần và số câu khác nhau.
3. Ghi số lượt gọi model và tool, tỷ lệ đúng tool lẫn tham số, tỷ lệ từ chối nhầm, p95, RAM đỉnh và tổng phí kể cả retry chia số câu trả lời đúng. Nếu không có câu đúng thì loại ứng viên. Thử lỗi timeout, hết ngân sách và cache sau rollback.
4. Triển khai thử độc lập với web chính. Khi model lỗi, trả dữ liệu đã kiểm bằng bảng hoặc báo thiếu bằng chứng. Khi dự báo lỗi, ẩn dự báo. Chỉ cân nhắc Kafka, Feast hoặc nhiều agent sau khi chỉ ra giới hạn cụ thể bằng phép đo.
