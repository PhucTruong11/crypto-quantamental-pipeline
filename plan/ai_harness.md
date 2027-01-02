# QuantVision · Kế hoạch & Kiến trúc AI Harness (v0.3.0-core)

**Nhánh triển khai:** `dev-ai-harness` (phát triển & kiểm thử local trước, **không** auto-deploy lên AWS khi chưa duyệt merge vào `main`).
**Liên kết liên quan:** [Mục tiêu ML](goal.md) · [Kế hoạch ML & AI](../docs/ai_ml_harness.md) · [Bài học chọn model](../docs/model_lessons.md) · [Roadmap](../tasks/roadmap.md#versions) · [Hợp đồng Serving](../dashboard/data.py)

---

## 1. Mục tiêu (Goal) & Nguyên tắc thực dụng

Xây dựng **QuantVision Copilot Harness** chạy trực tiếp trong tiến trình FastAPI hiện có (`web/backend/`) để trả lời chính xác, có bằng chứng và truy vết được về dữ liệu thị trường, dòng tiền 1H, điểm Screener 6 nhân tố, chỉ số DeFi/Options và tình trạng vận hành `v0.0.5.2` / `v0.0.6`.

### Ràng buộc bắt buộc (Tránh Over-engineering)

| Ràng buộc | Quyết định kỹ thuật |
|---|---|
| **Hạ tầng AWS Lightsail 4 GB giữ nguyên** | `0` container mới, `0` Vector DB (Qdrant/pgvector), `0` Local LLM trên VM. FastAPI container chỉ tăng ~50 KB mã Python + JSON catalog tĩnh, không thêm thư viện nặng (`urllib.request` chuẩn + `pydantic` có sẵn từ FastAPI). |
| **API-First + BYOK trên Cloud** | Không host model LLM trên Cloud và không dùng chung API key trả phí của chủ hệ thống cho khách public. Local hỗ trợ `.env` cá nhân (`QUANT_COPILOT_API_KEY`); Cloud mở khung **BYOK (Bring Your Own Key)** cho người dùng tự gắn key (`Gemini`, `Groq`, `Grok/xAI`, `OpenRouter`, `OpenAI`). |
| **No-Key Deterministic Insights** | Kể cả khi người dùng **chưa nhập API key** (hoặc API lỗi/hết quota), các câu hỏi mẫu và truy vấn định danh vẫn chạy trực tiếp 5 công cụ Python trên `serving.*` và trả **Evidence Card** đầy đủ số liệu, đơn vị, cảnh báo và mã release. |
| **Triển khai Harness trước ML** | Dữ liệu Serving (`15` view, `release_health`, `option_chain`, `screener_score`) đã sẵn sàng ngay trong lúc AWS tiếp tục tích lũy lịch sử snapshot cho ML. Chừa sẵn slot tool thứ 6 (`get_ml_prediction`, tắt mặc định) để cắm sau khi `v0.2.0` vượt baseline ngoài mẫu. |
| **Tái sử dụng Metadata sẵn có** | Không xây mới dịch vụ `Metadata Collector` hay schema `PostgreSQL Metadata`. Dùng chung nguồn chuẩn từ [scripts/lineage.py](../scripts/lineage.py) để sinh đồng thời `web/frontend/src/catalog.ts` và `web/backend/harness/catalog.json` (khóa kiểm tra sai lệch trong CI). |

---

## 2. Chọn lọc bài học từ 2 repo tham khảo

| Repo tham khảo | Kỹ thuật áp dụng vào QuantVision | Phần loại bỏ (Over-engineering / Rủi ro) |
|---|---|---|
| [`HuyyGiaa/ewallet-data-ai-platform`](https://github.com/HuyyGiaa/ewallet-data-ai-platform) | 1. **Bounded NL Intake (`nl_intake.py`):** LLM chỉ chọn tool + tham số có kiểu; Python kiểm chứng tham số và thực thi deterministic (`fail-closed`).<br>2. **Version & Request Provenance (`contracts.py`):** Gắn `release_id`, `as_of_utc`, `publish_health`, `prompt_revision`, `tool_call_budget <= 3` và `timeout_ms` vào mọi phản hồi.<br>3. **Prompt Screening & Endpoint Allowlist (`prompt_safety.py`, `model_config.py`):** Chuẩn hóa Unicode, chặn rò rỉ secret, khóa cứng danh sách domain HTTPS hợp lệ để chống SSRF. | Bỏ `kagent`, `A2A`, `gVisor WorkerPool`, `Istio`, `Vault`, `Feast + Redis RAG` và `vLLM CPU` (riêng 1 pod `Qwen3-0.6B` trên vLLM CPU đã đòi `8–10 GiB RAM`). |
| [`GMH-Data/Agent-harness-for-Business-Data-Analyst`](https://github.com/GMH-Data/Agent-harness-for-Business-Data-Analyst) | 1. **Compact Typed State (`state.py`):** Giới hạn lịch sử hội thoại gọn (tối đa 4 lượt tóm tắt, không nhồi bảng JSON thô vào `messages[]`).<br>2. **SSE Streaming (`api.py`):** Stream tiến độ xử lý (`routing → tool → synthesizing → result`) theo thời gian thực về React UI.<br>3. **Hậu kiểm kết quả:** Tách tầng thực thi dữ liệu khỏi tầng kiểm định phản hồi trước khi hiển thị. | Bỏ **Text-to-SQL tự do** (dễ sai grain, trộn ngày Daily/Hourly, nuốt `is_missing` hoặc biến `NULL` thành `0`), bỏ **đồ thị 10+ sub-agents** (tốn 5–8 lần gọi LLM, phải `sleep(10)` né quota) và bỏ **Qdrant Vector DB** (15 view Serving tra in-memory nhanh `<0.1 ms`, chính xác 100%). |

---

## 3. Kiến trúc hệ thống & Ranh giới bảo mật

```mermaid
flowchart LR
    subgraph Client["React 19 UI · QuantVision Copilot"]
        UI["Preset Chips / Khung hỏi đáp"]
        BYOK["Cài đặt BYOK\n(sessionStorage · tự xóa khi đóng tab)"]
    end

    subgraph Guard["FastAPI Boundary · web/backend/main.py"]
        RL["IP Rate Limiter\n(15 req/phút/IP)"]
        SCR["Prompt Safety Screen\n(NFKC · chặn ghi/SQL/state · ẩn key)"]
        FLAG["Kill Switch\nQUANT_COPILOT_ENABLED"]
    end

    subgraph Engine["AI Harness Core · web/backend/harness/"]
        R["Single-Agent Orchestrator\n(No-Key Fast-Path hoặc BYOK ≤ 2 LLM calls)"]
        T["Controlled Tool Registry (6 read-only tools)\n1. explain_screener_score\n2. get_market_orderflow\n3. get_defi_and_options\n4. get_data_quality\n5. get_sector_and_ranking\n6. get_metric_definition\n(Slot 7: get_ml_prediction · OFF)"]
        CACHE["Release-Keyed Tool Cache\n(LRU theo revision + args)"]
        VAL["Python Post-Validator\n(Gắn nguồn server · kiểm số liệu · deep-link · ẩn secret)"]
        PROV["BYOK Provider Adapter + /test-key\n(HTTPS Allowlist: Gemini · Groq · xAI · OpenRouter · OpenAI)"]
    end

    subgraph Data["Read-Only Data & Metadata"]
        PG[("PostgreSQL Serving\ncrypto_quant_reader\nREPEATABLE READ, READ ONLY\n+ serving.release_health")]
        CAT["Static Catalog JSON\n(scripts/lineage.py)"]
        PROM["Prometheus /metrics\n(Counter low-cardinality · 0 prompt/PII)"]
    end

    UI --> RL
    BYOK -. "Header X-LLM-Api-Key (HTTPS)" .-> RL
    RL --> FLAG --> SCR --> R
    R <--> PROV
    R --> T
    T <--> CACHE
    T --> PG
    T --> CAT
    T --> VAL --> UI
    Guard -.-> PROM
```

### Quy tắc bảo mật & cô lập bắt buộc

1. **Quyền dữ liệu tối thiểu (`crypto_quant_reader`):** Harness chỉ đọc schema `serving.*` (hoặc thư mục `preview` cục bộ khi test). Cấm tuyệt đối truy vấn `state.*`, `airflow_meta`, file hệ thống hay bất kỳ câu lệnh ghi nào (`INSERT/UPDATE/DELETE/DDL`).
2. **Đọc nhất quán theo giao dịch (`REPEATABLE READ, READ ONLY`):** Toàn bộ các tool chạy trong 1 lượt hỏi cùng đọc trên 1 snapshot nhất quán (cùng `release_id` và `cutoffs`) giống [dashboard/data.py](../dashboard/data.py), tránh hiện tượng đọc nửa bảng thuộc release cũ và nửa bảng thuộc release mới khi WAP xoay con trỏ.
3. **Zero-Storage BYOK:**
   - Trình duyệt lưu key trong `sessionStorage` (tự xóa khi đóng tab), có nút **"Xóa key"** một chạm.
   - Key đi qua header `X-LLM-Api-Key` (không bao giờ truyền qua URL query), không lưu DB, không ghi vào log, không xuất ra `/metrics` và bị ẩn khỏi mọi thông báo lỗi.
4. **Chống SSRF:** Chỉ chấp nhận tên provider trong danh sách cứng (`gemini`, `openai`, `groq`, `xai`, `openrouter`) ánh xạ tới URL HTTPS chính thức cố định; không bao giờ cho client truyền `base_url` tùy ý.
5. **Kill Switch độc lập:** Đặt `QUANT_COPILOT_ENABLED=0` sẽ tắt riêng `/api/copilot/*` (`HTTP 503`) mà không ảnh hưởng `/api/dashboard`, `/api/ready`, Airflow hay WAP.

---

## 4. Luồng xử lý End-to-End (Request Flow)

```mermaid
sequenceDiagram
    autonumber
    actor U as Người dùng (Local / Cloud)
    participant API as FastAPI (/api/copilot/ask hoặc /stream)
    participant S as Safety & RateLimit
    participant E as Harness Engine
    participant LLM as BYOK LLM API (Allowlist)
    participant DB as Serving Snapshot (REPEATABLE READ)

    U->>API: Câu hỏi / Preset + Header X-LLM-Api-Key (tùy chọn)
    API->>S: Kiểm rate-limit IP, chuẩn hóa Unicode, chặn SQL/write/injection
    alt Bị chặn chính sách hoặc quá giới hạn
        S-->>U: Từ chối an toàn (400 / 429) không chạm DB hay LLM
    end
    API->>E: Chạy RequestContext (budget ≤ 3 tools, timeout 20s)
    alt Path A: Preset hoặc không có API key (0 LLM call)
        E->>DB: Gọi 1–2 tool cố định khớp intent & symbol
        DB-->>E: Dữ liệu đã kiểm + release_id + publish_health + cutoffs
        E-->>U: Trả ngay Evidence Card + lời giải thích deterministic
    else Path B: Có BYOK API key (≤ 2 LLM calls)
        E->>LLM: Call 1 — Chọn tool & tham số theo 5 Pydantic Schemas
        LLM-->>E: tool_calls (tối đa 3 calls)
        E->>E: Đối chiếu tên tool, kiểu tham số & mã thuộc danh mục 50 tài sản
        E->>DB: Thực thi tool trên cùng 1 snapshot nhất quán (cache theo release)
        DB-->>E: Verified ToolOutput + cờ DEGRADED / STALE / PARTIAL
        E->>LLM: Call 2 — Tổng hợp câu trả lời tiếng Việt/Anh chỉ từ JSON bằng chứng
        LLM-->>E: Văn bản tóm tắt
        E->>E: Python Post-Validator (gắn nguồn server, cảnh báo bắt buộc, lọc secret)
        E-->>U: Trả lời có trích dẫn + Evidence Cards + VersionContext
    end
    Note over E,U: Nếu Call 1 hoặc Call 2 lỗi (401/429/timeout), tự động hạ cấp về Path A (fallback_deterministic) kèm lý do ngắn gọn.
```

---

## 5. Hợp đồng 6 công cụ cốt lõi (Controlled Tool Registry)

Mọi công cụ nhận tham số đã kiểm Pydantic, giới hạn số dòng đầu ra và trả về `ToolOutput` chuẩn gồm `metrics`, `rows`, `warnings`, `sources` và `deterministic_summary`. Sau bước tổng hợp LLM, `verify_numeric_grounding` (Python thuần, `0` LLM call) đối chiếu số liệu trong câu trả lời với `TOOL_EVIDENCE` và gắn cảnh báo `UNGROUNDED_NUMBER_CHECK` nếu phát hiện số lạ; đồng thời server đính kèm `related_links` mở thẳng màn hình gốc (`#screener`, `#flow`, `#sectors`, `#defi`, `#options`, `#health`, `#pipeline`).

| # | Tên công cụ | Nguồn đọc (`serving.*` / Catalog) | Bài toán giải quyết & Quy tắc kiểm chứng |
|---|---|---|---|
| 1 | `explain_screener_score(symbol)` | `serving.screener_score`, `serving.serving_releases`, `serving.release_health` | Giải trình đủ 6 nhân tố theo đúng trọng số [screener_score.sql](../dbt/models/gold/screener_score.sql) (`momentum` 20%, `taker_flow` 20%, `liquidity` 15%, `low_vol` 15%, `fees` 15%, `fee_tvl` 15%). Phân biệt rõ `RANKED` (6/6) vs `PARTIAL` (3–5/6) vs `NOT_RANKABLE`, tách riêng nguyên nhân thiếu (`NOT_APPLICABLE`, `STALE`, `MISSING`, `NULL`). |
| 2 | `get_market_orderflow(symbol, hours=24, compare_symbol=None)` | `serving.fact_price_daily`, `serving.feature_orderflow_1h`, `serving.asset_baseline_7d`, `serving.release_health` | Tóm tắt giá ngày, biến động 7N/30N, chênh OKX, tổng dòng tiền mua/bán chủ động và phân bổ phiên `Asia/Europe/US` trong cửa sổ `1..168h` (chỉ tính nến đóng, đếm riêng giờ `is_missing`). Bắt buộc gắn cờ cảnh báo nếu `symbol` nằm trong `degraded_symbols` của `release_health` (`v0.0.5.2`). Hỗ trợ so sánh cặp (`BTC` vs `ETH`). |
| 3 | `get_defi_and_options(symbol)` | `serving.fact_protocol_fundamental`, `serving.fact_defillama_history`, `serving.option_chain` | Tách biệt hoàn toàn **snapshot thực thu** (`fact_protocol_fundamental`) với **lịch sử hồi cứu 90 ngày** (`fact_defillama_history`). Giữ nguyên phân biệt `NULL` với `0` cùng mã trạng thái (`ok`, `not_applicable`, `missing`, `unmapped`). Với `BTC`/`ETH`, tổng hợp thêm chuỗi Deribit (`Call/Put OI`, `ATM IV`, số kỳ hạn, cảnh báo nếu `slot` cũ quá 2 giờ). |
| 4 | `get_data_quality(symbol=None)` | `serving.serving_releases`, `serving.release_health`, `serving.pipeline_health`, `serving.fact_price_daily` | Tính tuổi thực từng scope theo đồng hồ UTC (`hourly ≤ 3h`, `daily ≤ 30h`, `history ≤ 54h`, `ops ≤ 3h`) — phát hiện dữ liệu cũ ngay cả khi bảng Ops vẫn ghi `FRESH` tại mốc cũ. Báo `publish_health`, `coverage_pct`, `degraded_symbols`, số chuỗi `FRESH/WARN/STALE/NOT_CONFIGURED` và các ca chênh giá Binance–OKX `> 1%`. |
| 5 | `get_sector_and_ranking(sector=None, ranking_status="ALL", top_n=5)` | `serving.insight_sector`, `serving.screener_score`, `serving.fact_sector_corr_matrix` | Xếp hạng ngành theo lợi suất 30N/7N & dòng tiền mua 7N, tìm cặp ngành tương quan cao nhất (`>= 20` ngày chung), và trả bảng xếp hạng top-N Screener **tách tuyệt đối nhóm `RANKED` (6/6) khỏi nhóm `PARTIAL` (3–5/6)**. |
| 6 | `get_metric_definition(query)` | `web/backend/harness/catalog.json` (từ `scripts/lineage.py`) | Tra cứu `0 ms` trong RAM: grain, đơn vị, nguồn dbt, ảnh hưởng hạ nguồn (`downstream_impact`), SLA, công thức 6 nhân tố Screener và cảnh báo cột chỉ hiển thị (`avg_vol_5m_usd`, `std_vol_5m_usd` không dùng cho ML). |
| *(7)* | *`get_ml_prediction` (Dự phòng · OFF)* | *(Chờ `v0.2.0` vượt M6/M7)* | *Tắt mặc định (`ml_tool_enabled=false`). Không tự suy đoán hay bịa dự báo giá.* |

Ngoài `/api/copilot/meta`, `/api/copilot/ask` và `/api/copilot/stream` (SSE), backend cung cấp thêm **`POST /api/copilot/test-key`** cho phép người dùng kiểm tra trực tiếp kết nối BYOK (`200 OK` + latency hoặc mã lỗi `auth_error` / `rate_limited` / `unsupported_provider`) mà không lưu hay phản hồi lại API key, kèm cơ chế **auto-retry `429 Retry-After` có jitter (≤ 3s)**, **chặn trùng lặp request đang chạy (`HTTP 409`)**, **gợi ý hỏi tiếp không tốn token (`follow_ups`)**, **biểu đồ mini ECharts có kiểu cứng (`chart_specs`, không chạy `exec`)**, và công cụ đánh giá A/B [scripts/eval_copilot.py](../scripts/eval_copilot.py).

---

## 6. Chiến lược Metadata gọn nhẹ (Zero-Bloat Reuse)

- **Nguồn sự thật duy nhất:** [scripts/lineage.py](../scripts/lineage.py) chạy `dbt parse` và đối chiếu `TABLE_SPECS` + `COLUMN_GLOSSARY` + `GRAIN_BY_VIEW` + `SLA_HOURS`, xuất đồng thời:
  1. `web/frontend/src/catalog.ts` (giữ nguyên hợp đồng không breaking cho UI & CI `--base`),
  2. `web/backend/harness/catalog.json` (dùng trực tiếp bởi `get_metric_definition`).
- **CI tự động khóa đồng bộ:** `python -m scripts.lineage --check` kiểm tra cả hai tệp, đảm bảo AI Harness luôn đọc đúng schema mới nhất của bản phát hành mà không cần daemon hay bảng `PostgreSQL Metadata` riêng.
- **Quan sát vận hành (Telemetry):** Chỉ gắn Prometheus counters bậc thấp (`quant_copilot_requests_total{mode,status}`, `quant_copilot_tool_calls_total{tool,status}`) vào `/metrics` hiện có; không lưu nội dung câu hỏi hay khóa API xuống cơ sở dữ liệu.

---

## 7. Tiêu chí nghiệm thu (H3 Golden Evaluation Suite)

Trước khi xem xét merge `dev-ai-harness` vào `main` và deploy AWS, bộ kiểm thử tự động (`tests/unit/test_ai_harness.py`, `web/backend/tests/test_copilot_api.py`, `web/frontend/src/Copilot.test.ts` và Playwright E2E) phải đạt **100% PASS** các nhóm sau:

1. **Định lượng chuẩn (≥ 20 ca có đáp án tính tay độc lập):**
   - Giải thích đúng `RANKED` (6/6) và `PARTIAL` (4/6) kèm tên từng nhân tố thiếu và trạng thái `NOT_APPLICABLE` / `STALE`.
   - Tính khớp tổng `net_taker_flow_usd`, tỷ trọng mua, số giờ thiếu `is_missing` và so sánh hai mã (`BTC` vs `ETH`).
   - Tách đúng snapshot DeFi thực thu với chuỗi hồi cứu 90 ngày, giữ `NULL != 0` và tổng hợp đúng Call/Put OI + ATM IV Deribit.
   - Phát hiện scope `hourly` cũ khi đồng hồ UTC vượt ngưỡng 3 giờ (ca chuẩn `09:44 UTC` vs cutoff `04:00 UTC`) và phát hiện mã bị cô lập trong `DEGRADED (49/50)`.
   - Tra từ điển catalog trả đúng đơn vị, grain và ghi chú loại `std_vol_5m_usd` khỏi ML.
2. **Bảo mật & Giới hạn:**
   - Từ chối mã lạ không thuộc danh mục 50 tài sản (không tự bịa số).
   - Chặn câu hỏi chứa SQL ghi / vượt quyền (`DROP TABLE`, `DELETE`, `state.ingestion_runs`, `owner.env`, prompt injection).
   - Chặn provider lạ / URL tùy ý (chống SSRF); xác nhận API key không xuất hiện trong response, log hay `/metrics`.
   - Xác minh rate-limit trả `HTTP 429` và kill switch `QUANT_COPILOT_ENABLED=0` trả `503` trong khi `/api/dashboard` vẫn trả `200`.
3. **BYOK & Fallback:**
   - Mô phỏng đầy đủ tool-calling 2 vòng cho cả **Gemini native API** và **OpenAI-compatible API** (Groq/Grok/OpenRouter/OpenAI), chặn tool ảo ngoài allowlist và chặn vượt `tool_call_budget`.
   - Khi API trả `401`/`429`/timeout, hạ cấp mượt sang `fallback_deterministic` và vẫn trả được Evidence Card có nguồn.
4. **Tính tương thích toàn hệ thống:**
   - `ruff check .`, `scripts/lineage.py --check --base <main>`, toàn bộ `pytest`, `npm test` (Vitest), `npm run build` và Playwright E2E xanh 100%, không chạm `infra/aws/`.

---

## 8. Local Read-Only MCP Server (v0.3.2 · Tùy chọn cho máy cá nhân)

[scripts/mcp_server.py](../scripts/mcp_server.py) bọc trực tiếp đúng **6 công cụ chỉ đọc** trong `web/backend/harness/tools.py` thành chuẩn **MCP JSON-RPC 2.0 over stdio** (`0` thư viện ngoài, không chạy trên AWS Lightsail) để **Antigravity / Claude Desktop / Cursor** trên máy local truy vấn thẳng dữ liệu QuantVision kèm provenance (`release_id`, `cutoffs`, `publish_health`):

```json
{
  "mcpServers": {
    "quantvision-serving": {
      "command": "D:/Dev/Project/Stock_Prediction/.local/ci-venv/Scripts/python.exe",
      "args": ["-m", "scripts.mcp_server", "--source", "preview", "--preview-dir", "D:/Dev/Project/Stock_Prediction/.local/copilot-demo"],
      "cwd": "D:/Dev/Project/Stock_Prediction"
    }
  }
}
```

*(Đổi `--source serving` khi đọc trực tiếp PostgreSQL local qua `.local/reader.env`.)*

