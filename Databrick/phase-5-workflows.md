# 🎓 Phase 5 — Workflows & Orchestration

> **Mục tiêu Phase này**: Tự động hóa pipeline bằng **Databricks Workflows (Jobs)**. Tạo scheduled jobs, dependencies giữa các tasks, alerts, và monitoring.

---

## 1. Tại Sao Cần Orchestration?

### 🤔 Vấn Đề

Đến giờ, bạn đang chạy notebooks **thủ công** (Shift + Enter từng cell). Trong production:
- Pipeline phải chạy **tự động** mỗi ngày/giờ
- Các bước phải chạy **đúng thứ tự** (Bronze trước → Silver sau → Gold cuối)
- Khi lỗi, phải **thông báo** và **retry** tự động
- Cần **giám sát** pipeline đang hoạy hay lỗi

### 🏭 Ví Dụ Nhà Máy

| Thủ công | Tự động (Workflows) |
|:--|:--|
| Công nhân đứng chờ đặt hàng | Dây chuyền tự chạy 24/7 |
| Quên 1 bước → lỗi sản phẩm | Dependencies bảo đảm thứ tự |
| Không ai biết lỗi ở đâu | Alert khi có sự cố |
| Tốn người giám sát | Dashboard monitoring tự động |

---

## 2. Databricks Workflows — Tổng Quan

### 🧩 Các Thành Phần

```
┌──────────────────────────────────────────┐
│              WORKFLOW (Job)               │
├──────────────────────────────────────────┤
│                                          │
│  ┌─────────┐    ┌─────────┐             │
│  │ Task 1  │───→│ Task 2  │             │
│  │ (Bronze)│    │ (Silver)│             │
│  └─────────┘    └────┬────┘             │
│                      │                   │
│                 ┌────▼────┐              │
│                 │ Task 3  │              │
│                 │ (Gold)  │              │
│                 └─────────┘              │
│                                          │
│  Schedule: Daily at 06:00 UTC            │
│  Cluster: Job Cluster (auto-created)     │
│  Alert: Email on failure                 │
│                                          │
└──────────────────────────────────────────┘
```

| Thành phần | Mô tả | Ví dụ |
|:--|:--|:--|
| **Job** | Đơn vị orchestration cao nhất | `sales-daily-pipeline` |
| **Task** | 1 bước trong Job (chạy 1 notebook/script) | `ingest-bronze`, `transform-silver` |
| **Dependencies** | Thứ tự chạy giữa các tasks | Task 2 chạy SAU Task 1 |
| **Schedule** | Lịch chạy tự động | Hàng ngày lúc 6:00 AM |
| **Cluster** | Compute cho Job | Job Cluster (tạo riêng, xong xóa) |
| **Alert** | Thông báo khi lỗi/thành công | Email, Slack, PagerDuty |

---

## 3. Chuẩn Bị Notebooks Cho Pipeline

### 🔧 Lab 5.1: Tạo 3 Notebooks Riêng Biệt

**Notebook 1: `pipeline/01_ingest_bronze`**

```python
# ============================================
# NOTEBOOK: 01_ingest_bronze
# Mục đích: Ingest raw data → Bronze layer
# ============================================

from pyspark.sql.functions import current_timestamp, input_file_name, lit

# Parameters (có thể truyền từ Widget hoặc Job)
dbutils.widgets.text("source_path", "/mnt/learning/landing/sales", "Source Path")
dbutils.widgets.text("target_table", "default.sales_bronze", "Target Table")

source_path = dbutils.widgets.get("source_path")
target_table = dbutils.widgets.get("target_table")

print(f"📥 Ingesting from: {source_path}")
print(f"📦 Target table: {target_table}")

# Auto Loader ingestion
raw_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", f"/mnt/learning/checkpoints/{target_table}_schema")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(source_path)
    .withColumn("_source_file", input_file_name())
    .withColumn("_ingested_at", current_timestamp())
)

(raw_stream.writeStream
    .format("delta")
    .option("checkpointLocation", f"/mnt/learning/checkpoints/{target_table}")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(target_table)
)

# Validation
count = spark.table(target_table).count()
print(f"✅ Bronze table '{target_table}' now has {count:,} rows")

# Trả về kết quả cho Job monitoring
dbutils.notebook.exit(f"SUCCESS: {count} rows ingested")
```

**Notebook 2: `pipeline/02_transform_silver`**

```python
# ============================================
# NOTEBOOK: 02_transform_silver
# Mục đích: Clean & transform Bronze → Silver
# ============================================

from pyspark.sql.functions import *
from pyspark.sql.window import Window

print("🔄 Transforming Bronze → Silver...")

# ---- SALES SILVER ----
df_bronze = spark.table("default.sales_bronze")

# Deduplicate
window_spec = Window.partitionBy("transaction_id").orderBy(col("_ingested_at").desc())
df_dedup = df_bronze.withColumn("rn", row_number().over(window_spec)).filter("rn = 1").drop("rn")

# Clean & Enrich
df_silver = (df_dedup
    .filter(col("customer_id").isNotNull())
    .filter(col("quantity") > 0)
    .withColumn("transaction_date", col("transaction_date").cast("date"))
    .withColumn("gross_amount", round(col("quantity") * col("unit_price"), 2))
    .withColumn("discount_amount", round(col("quantity") * col("unit_price") * col("discount_pct"), 2))
    .withColumn("net_amount", round(col("quantity") * col("unit_price") * (1 - col("discount_pct")), 2))
    .withColumn("_processed_at", current_timestamp())
)

# Write Silver (MERGE for idempotency)
df_silver.createOrReplaceTempView("sales_silver_staging")

spark.sql("""
    MERGE INTO default.sales_silver AS target
    USING sales_silver_staging AS source
    ON target.transaction_id = source.transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

count = spark.table("default.sales_silver").count()
print(f"✅ Silver table: {count:,} rows")
dbutils.notebook.exit(f"SUCCESS: {count} silver rows")
```

**Notebook 3: `pipeline/03_aggregate_gold`**

```python
# ============================================
# NOTEBOOK: 03_aggregate_gold
# Mục đích: Aggregate Silver → Gold
# ============================================

print("📊 Aggregating Silver → Gold...")

# ---- DAILY REVENUE ----
spark.sql("""
    CREATE OR REPLACE TABLE default.gold_daily_revenue AS
    SELECT
        transaction_date,
        COUNT(DISTINCT transaction_id) AS total_transactions,
        COUNT(DISTINCT customer_id) AS unique_customers,
        ROUND(SUM(net_amount), 2) AS total_net_revenue,
        ROUND(AVG(net_amount), 2) AS avg_order_value,
        current_timestamp() AS _processed_at
    FROM default.sales_silver
    GROUP BY transaction_date
    ORDER BY transaction_date
""")

# ---- PRODUCT PERFORMANCE ----
spark.sql("""
    CREATE OR REPLACE TABLE default.gold_product_performance AS
    SELECT
        p.product_id,
        p.product_name,
        p.category,
        COUNT(DISTINCT s.transaction_id) AS times_purchased,
        SUM(s.quantity) AS total_quantity_sold,
        ROUND(SUM(s.net_amount), 2) AS total_revenue,
        current_timestamp() AS _processed_at
    FROM default.sales_silver s
    JOIN default.products_bronze p ON s.product_id = p.product_id
    GROUP BY p.product_id, p.product_name, p.category
""")

revenue_rows = spark.table("default.gold_daily_revenue").count()
product_rows = spark.table("default.gold_product_performance").count()

print(f"✅ gold_daily_revenue: {revenue_rows} rows")
print(f"✅ gold_product_performance: {product_rows} rows")
dbutils.notebook.exit(f"SUCCESS: revenue={revenue_rows}, products={product_rows}")
```

---

## 4. Tạo Workflow (Job)

### 🔧 Lab 5.2: Tạo Job Qua UI

**Bước 1**: Menu trái → **Workflows** → **Create Job**

**Bước 2**: Đặt tên Job: `sales-daily-pipeline`

**Bước 3**: Thêm Task 1 (Bronze):

| Setting | Giá trị |
|:--|:--|
| **Task name** | `01-ingest-bronze` |
| **Type** | Notebook |
| **Source** | Workspace |
| **Path** | `/Users/your-email/pipeline/01_ingest_bronze` |
| **Cluster** | `Job Cluster` (tạo mới, chọn nhỏ nhất) |
| **Depends on** | (không chọn) |

**Bước 4**: Thêm Task 2 (Silver):

| Setting | Giá trị |
|:--|:--|
| **Task name** | `02-transform-silver` |
| **Depends on** | `01-ingest-bronze` ← **QUAN TRỌNG** |

**Bước 5**: Thêm Task 3 (Gold):

| Setting | Giá trị |
|:--|:--|
| **Task name** | `03-aggregate-gold` |
| **Depends on** | `02-transform-silver` |

### 📊 DAG Visualization

Sau khi tạo, Databricks sẽ hiển thị:

```
┌────────────────┐     ┌────────────────┐     ┌────────────────┐
│ 01-ingest      │────→│ 02-transform   │────→│ 03-aggregate   │
│ bronze         │     │ silver         │     │ gold           │
└────────────────┘     └────────────────┘     └────────────────┘
```

---

## 5. Schedule — Lên Lịch Tự Động

### 🔧 Lab 5.3: Cấu Hình Schedule

Trong Job settings → **Schedule**:

| Setting | Giá trị | Giải thích |
|:--|:--|:--|
| **Schedule type** | Scheduled | Chạy theo lịch |
| **Every** | 1 Day | Mỗi ngày 1 lần |
| **At** | 06:00 UTC | 6 giờ sáng UTC (13:00 VN) |
| **Time zone** | Asia/Ho_Chi_Minh | Múi giờ VN |

### 📌 Các Schedule Patterns Phổ Biến

| Pattern | Cron Expression | Ý nghĩa |
|:--|:--|:--|
| **Hàng ngày 6AM** | `0 6 * * *` | Mỗi ngày lúc 6:00 |
| **Mỗi giờ** | `0 * * * *` | Đầu mỗi giờ |
| **Mỗi 15 phút** | `*/15 * * * *` | Mỗi 15 phút |
| **Thứ 2-6, 8AM** | `0 8 * * 1-5` | Chỉ ngày làm việc |
| **Đầu tháng** | `0 0 1 * *` | Ngày 1 mỗi tháng |

---

## 6. Error Handling & Retry

### 🔧 Lab 5.4: Cấu Hình Retry

Trong mỗi Task settings:

| Setting | Giá trị | Giải thích |
|:--|:--|:--|
| **Max retries** | 2 | Retry tối đa 2 lần khi lỗi |
| **Min retry interval** | 60 seconds | Chờ 60s trước khi retry |
| **Timeout** | 1800 seconds (30 min) | Timeout nếu chạy quá lâu |
| **On failure** | send email | Gửi email khi lỗi |

### 📌 Error Handling Trong Notebook

```python
# Pattern: Try-catch trong pipeline notebook
try:
    # Logic chính
    df = spark.table("default.sales_bronze")
    count = df.count()
    
    if count == 0:
        raise ValueError("❌ Bronze table is empty! No data to process.")
    
    print(f"✅ Processing {count:,} rows...")
    # ... transform logic ...
    
    dbutils.notebook.exit(f"SUCCESS: {count} rows processed")
    
except Exception as e:
    error_msg = f"FAILED: {str(e)}"
    print(f"❌ {error_msg}")
    dbutils.notebook.exit(error_msg)
    raise  # Re-raise để Job biết task FAILED
```

---

## 7. Passing Parameters Between Tasks

### 🔧 Lab 5.5: Task Values

```python
# Trong Task 1: Set giá trị để Task 2 dùng
dbutils.jobs.taskValues.set(
    key="bronze_count",
    value=spark.table("default.sales_bronze").count()
)

dbutils.jobs.taskValues.set(
    key="processing_date",
    value="2024-01-15"
)
```

```python
# Trong Task 2: Đọc giá trị từ Task 1
bronze_count = dbutils.jobs.taskValues.get(
    taskKey="01-ingest-bronze",    # Tên task đã set value
    key="bronze_count",
    default=0
)

processing_date = dbutils.jobs.taskValues.get(
    taskKey="01-ingest-bronze",
    key="processing_date",
    default="1970-01-01"
)

print(f"📊 Bronze rows from previous task: {bronze_count}")
print(f"📅 Processing date: {processing_date}")
```

---

## 8. Monitoring & Alerts

### 🔧 Lab 5.6: Cấu Hình Email Alert

Trong Job settings → **Email notifications**:

| Event | Người nhận | Nội dung |
|:--|:--|:--|
| **On Start** | team@company.com | "Pipeline bắt đầu chạy" |
| **On Success** | team@company.com | "Pipeline hoàn thành OK" |
| **On Failure** | oncall@company.com | "Pipeline LỖI — cần xử lý!" |

### 📊 Monitoring Dashboard

Vào **Workflows** → Click vào Job → Tab **Runs**:

| Cột | Ý nghĩa |
|:--|:--|
| **Run ID** | Mã định danh mỗi lần chạy |
| **Start time** | Thời gian bắt đầu |
| **Duration** | Thời gian chạy |
| **Status** | ✅ Succeeded / ❌ Failed / ⏳ Running |
| **Tasks** | Số task thành công/tổng |

---

## 9. Best Practices Workflows

| # | Best Practice | Lý do |
|:--|:--|:--|
| 1 | **Dùng Job Cluster** (không phải All-Purpose) | Tiết kiệm chi phí, isolated |
| 2 | **Luôn set Timeout** | Tránh job chạy vô hạn |
| 3 | **Luôn set Retry** | Xử lý transient failures |
| 4 | **Dùng `dbutils.notebook.exit()`** | Trả về kết quả cho monitoring |
| 5 | **1 Notebook = 1 Task** | Dễ debug, dễ retry riêng |
| 6 | **Parameters hóa** notebooks | Reusable cho nhiều datasets |
| 7 | **Email alert on failure** | Biết lỗi ngay lập tức |

---

## 🧪 Quiz Phase 5

1. **Job Cluster** khác **All-Purpose Cluster** thế nào trong context Workflows?
2. Task B depends on Task A. Task A lỗi. Chuyện gì xảy ra với Task B?
3. Làm sao truyền data giữa các tasks trong cùng 1 Job?
4. Pipeline chạy 3 lần/ngày. Mỗi lần mất 15 phút. Bạn chọn schedule gì?
5. Tại sao cần `dbutils.notebook.exit()`?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **Job Cluster**: Tạo mới khi job chạy, xóa khi job xong → tiết kiệm chi phí, không conflict với người khác. **All-Purpose**: Chạy liên tục, nhiều người dùng → tốn tiền khi idle.

2. Task B **KHÔNG chạy** (skipped). Nếu Task A retry thành công → Task B tiếp tục chạy.

3. Dùng `dbutils.jobs.taskValues.set(key, value)` trong Task A và `dbutils.jobs.taskValues.get(taskKey, key)` trong Task B.

4. Cron: `0 */8 * * *` (mỗi 8 giờ) hoặc cụ thể: `0 6,14,22 * * *` (lúc 6h, 14h, 22h).

5. Để trả về kết quả (success/failure message) cho Job monitoring. Giúp debug và tracking.

</details>

> ✅ Hoàn thành Phase 5! Tiếp theo: **Phase 6 — Unity Catalog & Governance** 🚀
