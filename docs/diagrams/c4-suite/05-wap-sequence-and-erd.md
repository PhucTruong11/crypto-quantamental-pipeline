# 05 · WAP Sequence, Fault Recovery & Gold/Serving ERD

Tài liệu bổ sung hai góc nhìn chuyên sâu còn lại cho bộ [C4 Architecture Suite](README.md):
1. **Sequence Diagram theo trục thời gian:** Cách cơ chế **Write–Audit–Publish (WAP)** dùng `flock` + `pg_try_advisory_lock`, cách cô lập lỗi giữa chừng không ảnh hưởng người dùng, và **Rollback `<1s`** chỉ bằng một transaction đổi con trỏ.
2. **Entity-Relationship Diagram (ERD):** Quan hệ **Star Schema** của tầng Gold/Ops trên DuckDB và mô hình **Private `state.*` ↔ Public `serving.*` Release Pointer** trên PostgreSQL 16 ([001_serving_wap.sql](../../../sql/serving/001_serving_wap.sql), [002_serving_views_and_grants.sql](../../../sql/serving/002_serving_views_and_grants.sql), [wap.py](../../../src/load/wap.py)).

---

## 1. WAP Sequence & Fault-Recovery Timeline

### 1.1. Luồng công bố chuẩn & cô lập lỗi (`publish_scope`)

```mermaid
sequenceDiagram
    autonumber
    participant AF as Airflow DAG<br/>(publish_hourly / daily)
    participant DUCK as DuckDB 2.0 Catalog<br/>(read-only, flock -s)
    participant WAP as WAP Publisher CLI<br/>(src/load/wap.py · owner.env)
    participant PG_ST as PostgreSQL · state.*<br/>(private, owner RW)
    participant PG_SV as PostgreSQL · serving.*<br/>(15 RO views)
    participant WEB as QuantVision / Streamlit<br/>(reader.env · REPEATABLE READ)

    AF->>WAP: Run container (mode=publish, no /data/lake)
    WAP->>DUCK: Acquire kernel flock --shared
    WAP->>PG_ST: pg_try_advisory_lock("crypto_quant:serving_publish")
    Note over WAP,PG_ST: Chống 2 lượt publish chạy đè nhau

    WAP->>DUCK: Extract Gold + Ops marts (exact Decimal sums + SHA-256)
    WAP->>PG_ST: SELECT state.p1a50_ingestion_watermark (197 series)
    WAP->>PG_ST: Check monotonicity & release_id collision

    alt Vi phạm đơn điệu hoặc trùng release_id khác checksum
        WAP-->>AF: Raise StaleReleaseError / ReleaseCollisionError (exit != 0)
        Note over PG_SV,WEB: serving_active_release giữ nguyên v1
    else Hợp lệ -> Giai đoạn WRITE (STAGED)
        WAP->>PG_ST: INSERT state.serving_releases (status='STAGED')
        WAP->>PG_ST: COPY rows -> state.serving_* (gắn release_id=v2)

        par Người dùng vẫn đọc bình thường trong lúc đang COPY
            WEB->>PG_SV: BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY (5s)
            PG_SV->>PG_ST: JOIN state.serving_active_release (vẫn trỏ v1)
            PG_SV-->>WEB: 100% dữ liệu nhất quán của v1 (0 dòng STAGED)
        end

        Note over WAP,PG_ST: Giai đoạn AUDIT (2-way parity & cross-table)
        WAP->>PG_ST: So khớp row_count, exact Decimal SUM, aligned as_of_dt, no future

        alt Audit thất bại hoặc lỗi kết nối giữa chừng
            WAP->>PG_ST: UPDATE state.serving_releases SET status='FAILED', error_message=...
            WAP-->>AF: Raise AuditFailedError (exit != 0)
            Note over PG_SV,WEB: Reader không thấy lỗi, tiếp tục đọc 100% v1
        else 100% Audit đạt -> Giai đoạn PUBLISH (1 Transaction)
            rect rgb(236, 253, 245)
                WAP->>PG_ST: BEGIN TX
                WAP->>PG_ST: UPDATE serving_releases SET status='PUBLISHED', published_seq=nextval(...)
                WAP->>PG_ST: UPSERT serving_active_release (scope -> v2)
                WAP->>PG_ST: INSERT serving_release_events (action='PUBLISH', v1 -> v2)
                WAP->>PG_ST: COMMIT TX
            end
            WAP->>PG_ST: Prune old releases (--keep-releases 5, ON DELETE CASCADE)
            WEB->>PG_SV: Request mới -> JOIN serving_active_release (trỏ v2)
            PG_SV-->>WEB: 100% dữ liệu nhất quán của v2 (0 mixed dates)
        end
    end

    WAP->>PG_ST: pg_advisory_unlock("crypto_quant:serving_publish")
    WAP->>DUCK: Release flock --shared
```

### 1.2. Rollback 1 bước `<1s` (`rollback_scope`)

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator CLI<br/>(src.load.cli rollback)
    participant PG_ST as PostgreSQL · state.*<br/>(owner.env)
    participant PG_SV as PostgreSQL · serving.*<br/>(15 RO views)
    participant WEB as QuantVision / Streamlit<br/>(reader.env)

    OP->>PG_ST: pg_try_advisory_lock("crypto_quant:serving_publish")
    OP->>PG_ST: Tìm bản PUBLISHED gần nhất trước v2 (vd: v1 trong keep-5)
    OP->>PG_ST: Kiểm tra backing tables của v1 còn nguyên đủ dòng

    rect rgb(255, 245, 245)
        OP->>PG_ST: BEGIN TX
        OP->>PG_ST: UPDATE serving_active_release SET release_id=v1
        OP->>PG_ST: UPDATE serving_releases SET status='ROLLED_BACK' WHERE release_id=v2
        OP->>PG_ST: INSERT serving_release_events (action='ROLLBACK', v2 -> v1, reason)
        OP->>PG_ST: COMMIT TX (< 1 giây · 0 re-ingest · 0 dbt rebuild)
    end

    OP->>PG_ST: pg_advisory_unlock(...)
    WEB->>PG_SV: Next GET /api/dashboard (sau cache 60s hoặc restart)
    PG_SV-->>WEB: Quay lại 100% bản v1 sạch
```

---

## 2. Gold Star Schema & PostgreSQL Serving WAP ERD

### 2.1. Gold & Ops Analytical Star Schema (DuckDB)

```mermaid
erDiagram
    dim_asset {
        text symbol PK
        text sector
        boolean is_active
        text okx_inst_id
        text defillama_slug
        date listing_date_utc
    }

    dim_time_spine_1h {
        timestamptz bar_ts PK
        date bar_date
        text session_bucket
    }

    fact_price_1h {
        text symbol PK,FK
        timestamptz bar_ts PK,FK
        decimal close
        decimal quote_asset_volume
        double pct_return_1h
    }

    feature_orderflow_1h {
        text symbol PK,FK
        timestamptz bar_ts PK,FK
        text session_bucket
        boolean is_missing
        double taker_buy_ratio
        decimal net_taker_flow_usd
        double vol_zscore_24h
    }

    asset_baseline_7d {
        text symbol PK,FK
        timestamptz as_of_bar_ts
        int bars_available_7d
        text baseline_status
        double avg_vol_5m_usd
        double hourly_ret_std_7d
    }

    fact_price_daily {
        text symbol PK,FK
        date bar_date PK
        decimal close
        decimal okx_close
        double okx_close_diff_pct
        boolean has_okx_reconciliation
    }

    feature_technical_daily {
        text symbol PK,FK
        date bar_date PK
        double ret_7d
        double ret_30d
        double ma_7
        double ma_30
        double vol_30d_ann
        double drawdown_90d
    }

    fact_protocol_fundamental {
        text symbol PK,FK
        date snapshot_dt PK
        decimal tvl_usd
        decimal fees_30d_usd
        decimal revenue_30d_usd
        double fee_tvl_ann
        text fundamental_tier
    }

    fact_defillama_history {
        text symbol PK,FK
        date metric_date PK
        decimal tvl_usd
        decimal fees_30d_usd
        decimal revenue_30d_usd
        text tvl_status
    }

    fact_sector_correlation {
        text symbol PK,FK
        date as_of_dt PK
        int pair_days_30d
        double corr_vs_btc_30d
        double beta_vs_btc_30d
        double residual_return_30d
    }

    screener_score {
        text symbol PK,FK
        date as_of_dt PK
        text sector
        text ranking_status
        int sector_rank
        double composite_score_weighted
        double data_completeness
        int fundamental_age_days
    }

    insight_sector {
        text sector PK
        date as_of_dt PK
        int asset_count
        int ranked_count
        decimal total_tvl_usd
        double avg_ret_30d
        double asia_avg_taker_buy_7d
    }

    fact_sector_corr_matrix {
        text sector_a PK
        text sector_b PK
        date as_of_dt PK
        double sector_corr_30d
    }

    ops_symbol_freshness {
        text dataset PK
        text symbol PK,FK
        boolean is_configured
        int lag_hours
        text freshness_status
    }

    dim_asset ||--o{ fact_price_1h : "1:N hourly"
    dim_time_spine_1h ||--o{ fact_price_1h : "aligns UTC"
    dim_asset ||--o{ feature_orderflow_1h : "1:N flow"
    dim_time_spine_1h ||--o{ feature_orderflow_1h : "gap spine"
    dim_asset ||--|| asset_baseline_7d : "latest 168h"
    dim_asset ||--o{ fact_price_daily : "1:N daily"
    dim_asset ||--o{ feature_technical_daily : "1:N tech"
    dim_asset ||--o{ fact_protocol_fundamental : "1:N live snap"
    dim_asset ||--o{ fact_defillama_history : "1:N 90d hist"
    dim_asset ||--o{ fact_sector_correlation : "BTC beta"
    dim_asset ||--o{ screener_score : "6-factor OBT"
    dim_asset ||--o{ ops_symbol_freshness : "4 datasets x 50"
    insight_sector ||--o{ screener_score : "sector rollup"
    insight_sector ||--o{ fact_sector_corr_matrix : "5x5 cross-sector"
```

### 2.2. PostgreSQL 16 Private `state.*` ↔ Public `serving.*` WAP Control ERD

```mermaid
erDiagram
    state_serving_releases {
        text release_id PK
        text scope "hourly | daily | history | ops"
        timestamptz as_of_utc
        text status "STAGED | PUBLISHED | FAILED | ROLLED_BACK"
        text checksum_sha256
        text source_hourly_release_id FK
        jsonb row_counts
        jsonb audit_report
        bigint published_seq
    }

    state_serving_active_release {
        text scope PK "hourly | daily | history | ops"
        text release_id FK
        timestamptz updated_at
    }

    state_serving_release_events {
        bigserial event_id PK
        text scope
        text action "PUBLISH | ROLLBACK"
        text from_release_id FK
        text to_release_id FK
        text reason
        timestamptz recorded_at
    }

    state_hourly_backing_3_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text symbol PK
        timestamptz bar_ts PK "price_1h, orderflow_1h, baseline_7d"
    }

    state_daily_backing_8_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text symbol_or_sector PK
        date bar_or_as_of_dt PK "price, tech, fund, corr, screener, sector, flow_daily"
    }

    state_history_backing {
        text release_id PK,FK
        text symbol PK
        date metric_date PK
    }

    state_ops_backing_2_tables {
        text release_id PK,FK "ON DELETE CASCADE"
        text dataset_and_symbol PK "pipeline_health (200), ops_quality_summary (1)"
    }

    serving_public_15_views {
        text view_name "SELECT-only for crypto_quant_reader"
        text security_model "Owned by crypto_quant_owner -> hides state.*"
    }

    state_serving_releases ||--o| state_serving_active_release : "active pointer (1 per scope)"
    state_serving_releases ||--o{ state_serving_release_events : "audit trail"
    state_serving_releases ||--o{ state_hourly_backing_3_tables : "hourly scope"
    state_serving_releases ||--o{ state_daily_backing_8_tables : "daily scope"
    state_serving_releases ||--o{ state_history_backing : "history scope"
    state_serving_releases ||--o{ state_ops_backing_2_tables : "ops scope"
    state_serving_active_release ||--o{ serving_public_15_views : "JOIN (scope, release_id)"
```
