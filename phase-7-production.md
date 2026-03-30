# 🎓 Phase 7 — Performance Optimization & Production Best Practices

> **Mục tiêu Phase này**: Tối ưu hiệu suất pipeline, chuẩn bị deploy production, và học các best practices để trở thành Data Engineer chuyên nghiệp.

---

## 1. Performance Optimization — Tổng Quan

### 🏎️ 4 Trụ Cột Tối Ưu

```
                    ┌────────────────────┐
                    │   PERFORMANCE      │
                    └────────┬───────────┘
          ┌─────────────┬────┴────┬─────────────┐
          ↓             ↓        ↓              ↓
    ┌──────────┐  ┌─────────┐  ┌────────┐  ┌──────────┐
    │ STORAGE  │  │ COMPUTE │  │ QUERY  │  │ PIPELINE │
    │          │  │         │  │        │  │          │
    │ Delta    │  │ Cluster │  │ SQL    │  │ Design   │
    │ Optimize │  │ Sizing  │  │ Tuning │  │ Patterns │
    └──────────┘  └─────────┘  └────────┘  └──────────┘
```

---

## 2. Storage Optimization

### 🔧 Lab 7.1: OPTIMIZE + Z-ORDER

```sql
-- Cell 1: Xem vấn đề — nhiều small files
%sql
DESCRIBE DETAIL sales_learning.silver.clean_transactions;
-- Chú ý: numFiles có thể rất lớn
```

```sql
-- Cell 2: OPTIMIZE — gộp small files
%sql
OPTIMIZE sales_learning.silver.clean_transactions;

-- OPTIMIZE + Z-ORDER theo cột hay filter nhất
OPTIMIZE sales_learning.silver.clean_transactions
ZORDER BY (transaction_date, customer_id);
```

### 📌 Z-ORDER — Khi Nào Dùng?

| Dùng Z-ORDER khi | KHÔNG dùng khi |
|:--|:--|
| Cột hay dùng trong WHERE clause | Cột có cardinality quá cao (UUID) |
| Cột hay dùng trong JOIN | Cột ít khi filter |
| Tối đa **4 cột** per table | Quá nhiều cột → hiệu quả giảm |

### 🔧 Lab 7.2: Partitioning

```sql
-- Cell 3: Tạo Partitioned Table
%sql
CREATE OR REPLACE TABLE sales_learning.silver.clean_transactions_partitioned
USING DELTA
PARTITIONED BY (txn_year, txn_month)
AS SELECT * FROM sales_learning.silver.clean_transactions;
```

### 📌 Partitioning — Khi Nào Dùng?

| Dùng Partition khi | KHÔNG dùng khi |
|:--|:--|
| Table > **1TB** | Table < 1TB |
| Cột filter có ít distinct values | Cột cardinality cao (user_id) |
| Mỗi partition > **1GB** data | Partition quá nhỏ (< 1GB) |

> 💡 **Rule of Thumb**: Table < 1TB → chỉ dùng Z-ORDER (không partition). Table > 1TB → Partition + Z-ORDER.

### 🔧 Lab 7.3: VACUUM + Auto-Optimize

```sql
-- Cell 4: VACUUM — xóa files rác
%sql
VACUUM sales_learning.silver.clean_transactions RETAIN 168 HOURS;
```

```sql
-- Cell 5: Bật Auto-Optimize (tự động OPTIMIZE sau mỗi write)
%sql
ALTER TABLE sales_learning.silver.clean_transactions 
SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',      -- Tự gộp small files khi write
    'delta.autoOptimize.autoCompact' = 'true',         -- Tự chạy compact
    'delta.logRetentionDuration' = 'interval 30 days', -- Giữ log 30 ngày
    'delta.deletedFileRetentionDuration' = 'interval 7 days'  -- VACUUM sau 7 ngày
);
```

---

## 3. Compute Optimization

### 📌 Chọn Cluster Size Đúng

| Workload | Cluster Type | Workers | Khi nào |
|:--|:--|:--|:--|
| **Dev/test** | Single Node | 0 | Phát triển, debug |
| **Small batch** (< 100GB) | Standard, 2-4 workers | 2-4 | Pipeline nhỏ |
| **Large batch** (100GB-1TB) | Standard, 8-16 workers | 8-16 | Pipeline lớn |
| **Very large** (> 1TB) | Standard, 16+ workers | 16+ | Big data processing |
| **SQL queries** | SQL Warehouse | Auto | BI/Reporting |

### 📌 Auto-scaling

```
Cluster Config:
├── Min Workers: 2      ← Minimum khi idle
├── Max Workers: 8      ← Maximum khi busy  
└── Auto Termination: 30 min
```

> 💡 **Tip**: Set min workers = lượng work bình thường. Max = peak load. Auto-scaling sẽ thêm/bớt workers theo nhu cầu.

### 📌 Photon Engine

```sql
-- Cell 6: Kiểm tra Photon có bật không
%sql
SET spark.databricks.photon.enabled;
-- Nếu = true → queries SQL nhanh hơn 2-8x
```

**Photon** = Vectorized query engine viết bằng C++ → nhanh hơn Spark JVM engine cho SQL workloads.

| Photon giỏi | Photon chưa hỗ trợ tốt |
|:--|:--|
| SQL aggregations | Complex Python UDFs |
| Scan + filter | ML training |
| JOINs | Streaming |

---

## 4. Query Optimization

### 🔧 Lab 7.4: EXPLAIN — Hiểu Query Plan

```sql
-- Cell 7: EXPLAIN query
%sql
EXPLAIN FORMATTED
SELECT 
    p.category,
    SUM(s.net_amount) AS total_revenue
FROM sales_learning.silver.clean_transactions s
JOIN sales_learning.silver.products p ON s.product_id = p.product_id
WHERE s.transaction_date >= '2024-01-01'
GROUP BY p.category;
```

### 📌 Đọc Query Plan

| Mục | Ý nghĩa | Tốt hay Xấu |
|:--|:--|:--|
| **FileScan** | Số files/partitions scanned | Ít = tốt ✅ |
| **Filter** | Có pushdown filter không | Có = tốt ✅ |
| **BroadcastJoin** | Bảng nhỏ được broadcast | Tốt cho small tables ✅ |
| **SortMergeJoin** | Cả 2 bảng đều lớn | Bình thường |
| **Shuffle** | Data phải di chuyển giữa nodes | Ít = tốt ✅ |

### 📌 Query Performance Tips

| # | Tip | Giải thích |
|:--|:--|:--|
| 1 | **Filter sớm** | WHERE trước JOIN → scan ít data hơn |
| 2 | **Chọn cột cụ thể** | `SELECT col1, col2` thay vì `SELECT *` |
| 3 | **Dùng EXPLAIN** | Hiểu plan trước khi chạy query lớn |
| 4 | **Z-ORDER cột hay filter** | Data skipping → nhanh gấp 10x |
| 5 | **Cache bảng hay query** | `CACHE TABLE my_table` cho repeated queries |
| 6 | **Tránh UDF khi có built-in** | Built-in functions nhanh hơn nhiều |
| 7 | **Broadcast small tables** | `/*+ BROADCAST(small_table) */` |

### 🔧 Lab 7.5: Broadcast Join Hint

```sql
-- Cell 8: Broadcast Join cho bảng nhỏ
%sql
SELECT /*+ BROADCAST(p) */
    p.category,
    SUM(s.net_amount) AS total_revenue
FROM sales_learning.silver.clean_transactions s
JOIN sales_learning.silver.products p ON s.product_id = p.product_id
GROUP BY p.category;
```

---

## 5. Pipeline Design Patterns

### 📌 Pattern 1: Incremental Load (Thay vì Full Load)

```python
# ❌ BAD: Full load mỗi lần (chậm, tốn compute)
df = spark.table("sales_learning.bronze.transactions")
df.write.mode("overwrite").saveAsTable("sales_learning.silver.clean_transactions")

# ✅ GOOD: Incremental load (chỉ xử lý data MỚI)
# Lấy max date đã xử lý
max_date = spark.sql("""
    SELECT COALESCE(MAX(transaction_date), '1970-01-01') AS max_date 
    FROM sales_learning.silver.clean_transactions
""").first()["max_date"]

# Chỉ lấy data mới hơn
df_new = spark.sql(f"""
    SELECT * FROM sales_learning.bronze.transactions 
    WHERE transaction_date > '{max_date}'
""")

# MERGE thay vì OVERWRITE
df_new.createOrReplaceTempView("new_data")
spark.sql("""
    MERGE INTO sales_learning.silver.clean_transactions AS target
    USING new_data AS source
    ON target.transaction_id = source.transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

### 📌 Pattern 2: Idempotent Pipeline

```python
# Pipeline phải chạy lại 100 lần mà kết quả GIỐNG NHAU
# Đạt được bằng:
# 1. MERGE thay INSERT (tránh duplicate)
# 2. Auto Loader với checkpoint (tránh reprocess)
# 3. CREATE OR REPLACE cho Gold tables (deterministic)
```

### 📌 Pattern 3: Data Quality Checks

```python
# Cell 9: Data Quality validation
from pyspark.sql.functions import col, count, when

df = spark.table("sales_learning.silver.clean_transactions")

# Kiểm tra data quality
quality_report = df.agg(
    count("*").alias("total_rows"),
    count(when(col("transaction_id").isNull(), 1)).alias("null_txn_ids"),
    count(when(col("net_amount") < 0, 1)).alias("negative_amounts"),
    count(when(col("quantity") <= 0, 1)).alias("invalid_quantities"),
).collect()[0]

total = quality_report["total_rows"]
null_ids = quality_report["null_txn_ids"]
neg_amounts = quality_report["negative_amounts"]
inv_qty = quality_report["invalid_quantities"]

print(f"📊 Data Quality Report:")
print(f"   Total rows: {total:,}")
print(f"   NULL transaction_ids: {null_ids} ({'✅ PASS' if null_ids == 0 else '❌ FAIL'})")
print(f"   Negative amounts: {neg_amounts} ({'✅ PASS' if neg_amounts == 0 else '❌ FAIL'})")
print(f"   Invalid quantities: {inv_qty} ({'✅ PASS' if inv_qty == 0 else '❌ FAIL'})")

# Fail pipeline nếu data quality không đạt
assert null_ids == 0, f"❌ Found {null_ids} NULL transaction_ids!"
assert neg_amounts == 0, f"❌ Found {neg_amounts} negative amounts!"
```

---

## 6. Environment Management (Dev → Staging → Prod)

### 📌 Multi-Catalog Strategy

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│ sales_dev    │────→│ sales_staging│────→│ sales_prod   │
│              │     │              │     │              │
│ ├── bronze   │     │ ├── bronze   │     │ ├── bronze   │
│ ├── silver   │     │ ├── silver   │     │ ├── silver   │
│ └── gold     │     │ └── gold     │     │ └── gold     │
└──────────────┘     └──────────────┘     └──────────────┘
    DEV                 STAGING                PROD
  (tự do)             (test final)          (production)
```

```python
# Cell 10: Parameterize environment
dbutils.widgets.dropdown("env", "dev", ["dev", "staging", "prod"])
env = dbutils.widgets.get("env")

catalog = f"sales_{env}"
print(f"🔧 Using catalog: {catalog}")

spark.sql(f"USE CATALOG {catalog}")
```

### 📌 Deployment Flow

| Step | Dev | Staging | Prod |
|:--|:--|:--|:--|
| 1 | Code trong notebook | ← Copy notebook | ← Copy notebook |
| 2 | Test với sample data | Test với full data | Run với production data |
| 3 | Dùng `sales_dev` catalog | Dùng `sales_staging` | Dùng `sales_prod` |
| 4 | Manual trigger | Manual trigger | Scheduled trigger |
| 5 | No alerts | Alerts to dev team | Alerts to oncall |

---

## 7. Monitoring & Observability

### 🔧 Lab 7.6: Pipeline Metrics Table

```python
# Cell 11: Tạo pipeline metrics table
from datetime import datetime

def log_pipeline_metrics(pipeline_name, stage, status, rows_processed, duration_seconds, error_msg=None):
    """Ghi metrics cho mỗi lần pipeline chạy"""
    
    metrics = [{
        "pipeline_name": pipeline_name,
        "stage": stage,
        "status": status,
        "rows_processed": rows_processed,
        "duration_seconds": duration_seconds,
        "error_message": error_msg,
        "logged_at": datetime.utcnow().isoformat()
    }]
    
    df_metrics = spark.createDataFrame(metrics)
    df_metrics.write.format("delta").mode("append").saveAsTable("sales_learning.gold.pipeline_metrics")

# Sử dụng:
import time
start = time.time()

# ... pipeline logic ...

duration = time.time() - start
log_pipeline_metrics(
    pipeline_name="sales-daily",
    stage="silver",
    status="SUCCESS",
    rows_processed=1000,
    duration_seconds=round(duration, 2)
)
```

```sql
-- Cell 12: Dashboard query — Pipeline health
%sql
SELECT
    pipeline_name,
    stage,
    DATE(logged_at) AS run_date,
    status,
    rows_processed,
    duration_seconds,
    error_message
FROM sales_learning.gold.pipeline_metrics
ORDER BY logged_at DESC
LIMIT 20;
```

---

## 8. Production Checklist ✅

### 🏁 Trước Khi Deploy Production

| # | Category | Checklist Item | Status |
|:--|:--|:--|:--|
| **1** | **Data** | Bronze tables đúng schema, có metadata columns | ⬜ |
| **2** | **Data** | Silver tables đã clean, deduplicate, validate | ⬜ |
| **3** | **Data** | Gold tables đúng business logic, có documentation | ⬜ |
| **4** | **Quality** | Data quality checks trong pipeline | ⬜ |
| **5** | **Quality** | Constraints trên critical tables | ⬜ |
| **6** | **Performance** | OPTIMIZE + Z-ORDER trên large tables | ⬜ |
| **7** | **Performance** | Auto-Optimize bật cho write-heavy tables | ⬜ |
| **8** | **Performance** | Partition cho tables > 1TB | ⬜ |
| **9** | **Security** | Unity Catalog: đúng permissions | ⬜ |
| **10** | **Security** | Sensitive data: masking hoặc restricted access | ⬜ |
| **11** | **Ops** | Job Cluster (không dùng All-Purpose) | ⬜ |
| **12** | **Ops** | Schedule + Retry + Timeout configured | ⬜ |
| **13** | **Ops** | Email alerts on failure | ⬜ |
| **14** | **Ops** | Pipeline metrics logging | ⬜ |
| **15** | **Ops** | VACUUM scheduled weekly | ⬜ |

---

## 9. Tổng Kết Phase 7 — Core Production Track

### 🎯 Bạn Đã Học Được Gì?

| Phase | Chủ Đề | Key Takeaway |
|:--|:--|:--|
| **0** | Big Picture | Lakehouse = Data Lake + Data Warehouse |
| **1** | Workspace | Cluster, Notebook, DBFS, Delta Table basics |
| **2** | Data Ingestion | Auto Loader > COPY INTO cho production |
| **3** | Delta Lake | ACID, Time Travel, MERGE, OPTIMIZE, VACUUM |
| **4** | ELT | Bronze → Silver (clean) → Gold (aggregate) |
| **5** | Workflows | Jobs, Dependencies, Schedule, Alerts |
| **6** | Unity Catalog | 3-level namespace, Permissions, Lineage |
| **7** | Production | Optimize, Monitor, Deploy |

### 🗺️ Hành Trình Tiếp Theo

| Nếu bạn muốn... | Học thêm... |
|:--|:--|
| **Deep dive streaming** | Structured Streaming, Auto Loader advanced |
| **Build ML** | MLflow, Feature Store, Model Serving |
| **Advanced governance** | Row-level security, Dynamic Views, Attribute-based access |
| **Infrastructure** | Terraform for Databricks, CI/CD with GitHub Actions |
| **Certification** | Databricks Certified Data Engineer Associate |

> ✅ Sau Phase 7, bạn đã hoàn thành **Core Data Engineering Track** (0 → 7).  
> Để đạt mức **job-ready end-to-end**, tiếp tục Phase 8 → 11 (DLT, MLflow, Streaming, CI/CD + Capstone).

---

## 🧪 Quiz Phase 7

1. Table có 10,000 small files (mỗi file 1MB). Bạn chạy lệnh gì?
2. Table 500GB, hay filter theo `transaction_date` và `store_id`. Cần partition không? Cần Z-ORDER không?
3. Bạn phát hiện **21/01** số liệu Gold sai. Mô tả flow debug.
4. Pipeline chạy đúng ngày hôm qua, hôm nay lỗi. 3 thứ bạn kiểm tra đầu tiên?
5. Khác biệt lớn nhất giữa **junior** và **senior** Data Engineer trên Databricks?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. `OPTIMIZE table_name` → gộp 10,000 files thành vài files lớn. Thêm `ZORDER BY (cột_hay_filter)` nếu cần.

2. 500GB < 1TB → **KHÔNG cần partition**. **CẦN Z-ORDER** theo `(transaction_date, store_id)`. Z-ORDER đủ cho data skipping.

3. Debug flow:
   - Bước 1: Check Gold table → xem aggregation logic đúng không
   - Bước 2: Check **Lineage** → tìm upstream Silver table
   - Bước 3: Check Silver → data có sạch không, MERGE đúng không
   - Bước 4: Check Bronze → source file có đúng không
   - Bước 5: Dùng **Time Travel** so sánh data version trước vs sau
   - Bước 6: Fix root cause → re-run pipeline

4. Ba thứ check đầu tiên:
   - (a) **Source data**: File mới có format khác không? Schema thay đổi?
   - (b) **Cluster**: Cluster có start lên không? Hết quota? Out of memory?
   - (c) **Job logs**: Error message cụ thể là gì? Task nào fail?

5. **Junior**: Viết notebook chạy được, data đúng. **Senior**: Pipeline **idempotent**, có **data quality checks**, **monitoring**, xử lý **schema evolution**, **incremental** thay vì full load, **cost-aware** (cluster sizing, auto-terminate).

</details>

---

## 🎓 Chúc Mừng! Bạn Đã Hoàn Thành Core Track!

> Bạn đã có nền tảng vững chắc để làm việc với Databricks ở mức Core. Hành trình tiếp theo là hoàn thành các phase nâng cao (8 → 11) và dự án capstone để đạt chuẩn đi làm ngay.

**Lời khuyên cuối cùng**: 
> *"Data Engineer không chỉ viết code chạy được. Data Engineer viết code chạy **đúng**, chạy **nhanh**, chạy **ổn định**, và chạy **tự động** — kể cả lúc bạn đang ngủ."* 🌙
