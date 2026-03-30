# 🎓 Phase 15 — Observability, Cost Control & Operational Excellence

> **Mục tiêu Phase này**: Học cách vận hành Databricks như một platform production thật bằng cách theo dõi **freshness**, **job health**, **query performance**, và **cost** qua **system tables**, dashboard vận hành, và runbook rõ ràng.

---

## 1. Observability Cho Data Engineer Gồm Những Gì?

### 🧭 4 Trụ Cột

| Trụ cột | Câu hỏi vận hành |
|:--|:--|
| **Freshness** | Dữ liệu mới tới đâu rồi? |
| **Reliability** | Job có fail, retry, backlog không? |
| **Performance** | Query/job có chậm bất thường không? |
| **Cost** | DBU đang tăng ở workload nào? |

Nếu chỉ biết pipeline "có chạy" hay "không chạy" thì vẫn chưa đủ để gọi là production-ready.

---

## 2. Nguồn Observability Quan Trọng Trên Databricks

| Nguồn | Dùng để làm gì |
|:--|:--|
| **Workflows / Job Runs UI** | Debug nhanh từng run, từng task |
| **System tables** | Phân tích xu hướng toàn workspace/account |
| **SQL query history** | Theo dõi query chậm, warehouse hot spots |
| **Billing usage** | Gắn DBU với job, warehouse, tags, user |
| **Dashboard / Alerts** | Bật theo dõi liên tục cho team |

### 📌 Hai Bảng Nên Biết Ngay

- `system.billing.usage`
- `system.query.history`

Nếu workspace đã bật system tables, bạn có thể dựng dashboard vận hành ngay trên Databricks.

---

## 3. Lab 15.1: Tạo Schema `ops`

```sql
-- Cell 1: Schema cho monitoring assets
%sql
CREATE SCHEMA IF NOT EXISTS sales_learning.ops;
```

---

## 4. Lab 15.2: Theo Dõi Cost Từ `system.billing.usage`

```sql
-- Cell 2: DBU theo ngày và sản phẩm
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_dbu_by_product_daily AS
SELECT
    usage_date,
    billing_origin_product,
    SUM(usage_quantity) AS total_dbus
FROM system.billing.usage
WHERE usage_date >= date_sub(CURRENT_DATE(), 30)
GROUP BY usage_date, billing_origin_product;
```

```sql
-- Cell 3: Top jobs tiêu tốn DBU
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_top_jobs_by_dbu AS
SELECT
    usage_metadata.job_id AS job_id,
    SUM(usage_quantity) AS total_dbus
FROM system.billing.usage
WHERE usage_date >= date_sub(CURRENT_DATE(), 30)
  AND usage_metadata.job_id IS NOT NULL
GROUP BY usage_metadata.job_id;
```

```sql
-- Cell 4: Cost theo custom tag
%sql
SELECT
    custom_tags['CostCenter'] AS cost_center,
    SUM(usage_quantity) AS total_dbus
FROM system.billing.usage
WHERE usage_date >= date_sub(CURRENT_DATE(), 30)
GROUP BY custom_tags['CostCenter']
ORDER BY total_dbus DESC;
```

### 📌 Ý Nghĩa

- `usage_metadata` giúp biết DBU gắn với job/warehouse/cluster nào
- `identity_metadata` giúp biết user hoặc service principal nào tạo usage
- `custom_tags` giúp chargeback theo team hoặc cost center

---

## 5. Lab 15.3: Theo Dõi SQL Workload Từ `system.query.history`

```sql
-- Cell 5: Query history 7 ngày gần đây
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_query_history_7d AS
SELECT
    statement_id,
    executed_by,
    warehouse_id,
    total_duration_ms,
    rows_produced,
    query_source,
    start_time
FROM system.query.history
WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS;
```

```sql
-- Cell 6: Top 100 queries chậm nhất
%sql
SELECT *
FROM sales_learning.ops.v_query_history_7d
ORDER BY total_duration_ms DESC
LIMIT 100;
```

```sql
-- Cell 7: Warehouse nào đang bị nóng
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_warehouse_pressure AS
SELECT
    warehouse_id,
    COUNT(*) AS total_queries,
    ROUND(AVG(total_duration_ms), 2) AS avg_duration_ms,
    MAX(total_duration_ms) AS max_duration_ms
FROM sales_learning.ops.v_query_history_7d
GROUP BY warehouse_id;
```

### 📌 Câu Hỏi Bạn Có Thể Trả Lời

- Warehouse nào chậm bất thường?
- User nào đang chạy nhiều query nặng?
- Dashboard/query nào tạo áp lực lớn lên warehouse?

---

## 6. Lab 15.4: Theo Dõi Job Health

Nếu system tables cho jobs đã được bật, bạn có thể khai thác `system.lakeflow.job_run_timeline`.

```sql
-- Cell 8: Runtime theo job
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_job_runtime_hours AS
SELECT
    job_id,
    COUNT(*) AS slices,
    MIN(period_start_time) AS first_seen,
    MAX(period_end_time) AS last_seen
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY job_id;
```

> Nếu workspace của bạn chưa expose jobs system tables, hãy bắt đầu bằng Workflows UI và log bảng vận hành riêng trong Gold/ops layer.

---

## 7. Lab 15.5: Tạo Dashboard Vận Hành

### 📊 Dashboard nên có ít nhất 4 nhóm chart

1. DBU theo ngày
2. Top jobs theo DBU
3. Slowest queries
4. Freshness / SLA của các fact tables quan trọng

### 🔧 Freshness View

```sql
-- Cell 9: Freshness cho asset chính
%sql
CREATE OR REPLACE VIEW sales_learning.ops.v_pipeline_freshness AS
SELECT
    'fact_sales' AS asset_name,
    MAX(pipeline_processed_at) AS last_processed_at,
    TIMESTAMPDIFF(HOUR, MAX(pipeline_processed_at), CURRENT_TIMESTAMP()) AS lag_hours
FROM sales_learning.gold.fact_sales;
```

### 📌 Rule Cảnh Báo

| Tín hiệu | Ngưỡng gợi ý |
|:--|:--|
| Freshness breach | `lag_hours > 4` |
| Query chậm | `total_duration_ms > 30000` |
| Job cost tăng mạnh | DBU 7 ngày gần nhất tăng > 30% |
| Warehouse quá tải | `avg_duration_ms` tăng liên tục nhiều ngày |

---

## 8. Runbook Tối Thiểu Khi Có Sự Cố

### 🧭 Mẫu 5 Bước

1. Xác định phạm vi ảnh hưởng: bảng, dashboard, job nào bị tác động
2. Xác minh freshness và run gần nhất
3. Trace lineage ngược về Silver/Bronze hoặc upstream job
4. Quyết định re-run, rollback, hay hotfix
5. Ghi lại root cause và hành động phòng ngừa

### 📝 Runbook Template

```text
Incident:
Start time:
Detected by:
Impact:
Upstream assets:
Immediate mitigation:
Root cause:
Permanent fix:
Owner:
```

---

## 9. FinOps Best Practices Trên Databricks

| # | Best practice | Lý do |
|:--|:--|:--|
| 1 | Gắn tags/cost center cho compute | Chargeback rõ ràng |
| 2 | Tách warehouse `dev` và `prod` | Dễ kiểm soát cost và contention |
| 3 | Ưu tiên dedicated job compute hoặc serverless cho tracking chuẩn | Dễ gắn DBU với từng job |
| 4 | Bật auto-stop cho warehouse | Giảm chi phí idle |
| 5 | Theo dõi cost bằng system tables, không chỉ nhìn invoice cuối tháng | Phát hiện lệch sớm |
| 6 | Có dashboard ops riêng cho DE team | Không đợi business báo dashboard chậm mới biết |

---

## 10. Tổng Kết Phase 15

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu 4 trụ cột observability | ⬜ |
| 2 | Query `system.billing.usage` để xem cost | ⬜ |
| 3 | Query `system.query.history` để xem SQL performance | ⬜ |
| 4 | Dựng dashboard vận hành cho team DE | ⬜ |
| 5 | Đặt ngưỡng cảnh báo freshness/cost/performance | ⬜ |
| 6 | Viết runbook xử lý sự cố cơ bản | ⬜ |

---

## 🧪 Quiz Phase 15

1. Vì sao invoice cuối tháng không đủ cho cost management?
2. `system.billing.usage` trả lời được những câu hỏi gì?
3. `system.query.history` hữu ích nhất khi nào?
4. Tại sao nên tách dashboard business và dashboard vận hành?
5. Một runbook tốt cần có tối thiểu những thành phần nào?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. Vì đến lúc đó chi phí đã phát sinh rồi. Cost management cần tín hiệu gần real-time để phản ứng sớm.
2. Ai tiêu tốn DBU, workload nào tăng mạnh, warehouse/job nào đắt nhất, cost center nào đang dùng nhiều nhất.
3. Khi cần tìm query chậm, warehouse quá tải, hoặc dashboard gây pressure lên SQL warehouse.
4. Vì business cần KPI, còn DE team cần signal kỹ thuật như freshness, failures, query latency và DBU.
5. Ít nhất phải có impact, thời gian, upstream assets, mitigation, root cause, fix lâu dài và owner.

</details>

> ✅ Hoàn thành Phase 15! Bạn đã có thêm lớp kỹ năng **Databricks platform/BI/ops** để curriculum sát thực tế hơn cho vai trò Data Engineer.
