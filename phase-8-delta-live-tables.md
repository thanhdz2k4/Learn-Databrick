# 🎓 Phase 8 — Delta Live Tables (DLT)

> **Mục tiêu Phase này**: Học cách dùng **Delta Live Tables** — framework declarative của Databricks để xây dựng pipeline ETL tự động, có data quality built-in, và quản lý dependencies tự động.

---

## 1. Delta Live Tables Là Gì?

### 🤔 Vấn Đề Với Cách Làm Cũ

Ở Phase 4-5, bạn đã viết pipeline thủ công:
- Tự viết logic Bronze → Silver → Gold
- Tự quản lý thứ tự chạy (dependencies)
- Tự viết data quality checks
- Tự xử lý error & retry

**Vấn đề**: Code dài, dễ lỗi, khó maintain.

### ✨ DLT = "Autopilot" Cho Pipeline

| Cách cũ (Manual) | DLT (Declarative) |
|:--|:--|
| Bạn viết: ĐỌC data → TRANSFORM → GHI data | Bạn chỉ khai báo: "Tôi muốn bảng này TRÔNG như thế này" |
| Tự quản lý dependencies | DLT tự detect dependencies |
| Tự viết data quality checks | Built-in `EXPECT` cho quality |
| Tự xử lý incremental | DLT tự xử lý incremental |
| Tự OPTIMIZE, VACUUM | DLT tự optimize |

### 🏭 Ví Dụ Đời Thực

**Cách cũ**: Bạn là đầu bếp, tự mua nguyên liệu, tự nấu, tự dọn, tự phục vụ.

**DLT**: Bạn chỉ viết **thực đơn** (menu). Hệ thống tự mua nguyên liệu, nấu đúng thứ tự, kiểm tra chất lượng, và phục vụ.

---

## 2. Concepts Cốt Lõi

### 🧩 DLT Pipeline Architecture

```
┌─────────────────────────────────────────────────────────┐
│                  DLT PIPELINE                            │
│                                                          │
│  ┌──────────────┐                                       │
│  │ Streaming     │   @dlt.table()                       │
│  │ Table         │   (Auto Loader / Kafka)              │
│  │ (Bronze)      │                                       │
│  └──────┬───────┘                                       │
│         │                                                │
│  ┌──────▼───────┐                                       │
│  │ Materialized  │   @dlt.table()                       │
│  │ View          │   + @dlt.expect()                    │
│  │ (Silver)      │   (Data Quality)                     │
│  └──────┬───────┘                                       │
│         │                                                │
│  ┌──────▼───────┐                                       │
│  │ Live Table    │   @dlt.table()                       │
│  │ (Gold)        │   (Aggregation)                      │
│  └──────────────┘                                       │
│                                                          │
│  📊 Auto Dependency Graph                                │
│  🔄 Auto Incremental Processing                         │
│  ✅ Built-in Data Quality                                │
│  🧹 Auto OPTIMIZE & VACUUM                              │
│                                                          │
└─────────────────────────────────────────────────────────┘
```

### 📌 Các Loại Dataset Trong DLT

| Loại | Mô tả | Persistent? | Khi nào dùng |
|:--|:--|:--|:--|
| **Streaming Table** | Append-only, ingest từ source | ✅ Có | Bronze layer, ingestion |
| **Materialized View** | Result của query, auto-refresh | ✅ Có | Silver/Gold, aggregations |
| **View (temporary)** | Logic trung gian, không lưu | ❌ Tạm | Helper transformations |

---

## 3. Viết DLT Pipeline Bằng Python

### 🔧 Lab 8.1: DLT Pipeline — Sales Analytics

Tạo notebook mới: `dlt_sales_pipeline`

> ⚠️ **QUAN TRỌNG**: Notebook DLT **KHÔNG chạy trực tiếp** bằng Shift+Enter. Phải deploy qua **DLT Pipeline UI**.

```python
# ============================================
# DLT PIPELINE: Sales Analytics
# File: dlt_sales_pipeline
# ============================================

import dlt
from pyspark.sql.functions import *

# ─────────────────────────────────────────
# 🥉 BRONZE LAYER — Raw Ingestion
# ─────────────────────────────────────────

@dlt.table(
    name="sales_bronze",
    comment="Raw sales transactions ingested from landing zone via Auto Loader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def sales_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load("/mnt/learning/landing/sales")
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
    )


@dlt.table(
    name="customers_bronze",
    comment="Raw customer data"
)
def customers_bronze():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/mnt/learning/landing/customers")
        .withColumn("_ingested_at", current_timestamp())
    )


@dlt.table(
    name="products_bronze",
    comment="Raw product catalog"
)
def products_bronze():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/mnt/learning/landing/products")
        .withColumn("_ingested_at", current_timestamp())
    )
```

### 🔧 Lab 8.2: Silver Layer — Với Data Quality

```python
# ─────────────────────────────────────────
# 🥈 SILVER LAYER — Clean & Validate
# ─────────────────────────────────────────

@dlt.table(
    name="sales_silver",
    comment="Cleaned, validated, deduplicated sales transactions"
)
@dlt.expect("valid_customer", "customer_id IS NOT NULL")                # ← Warning nếu vi phạm
@dlt.expect_or_drop("valid_quantity", "quantity > 0")                   # ← DROP row nếu vi phạm
@dlt.expect_or_drop("valid_price", "unit_price > 0")                   # ← DROP row nếu vi phạm
@dlt.expect_or_fail("valid_transaction_id", "transaction_id IS NOT NULL")  # ← FAIL pipeline nếu vi phạm
def sales_silver():
    # Đọc từ Bronze (DLT tự detect dependency!)
    df = dlt.read_stream("sales_bronze")
    
    # Deduplicate
    df_dedup = df.dropDuplicates(["transaction_id"])
    
    # Enrich
    return (df_dedup
        .withColumn("transaction_date", col("transaction_date").cast("date"))
        .withColumn("gross_amount", 
                    round(col("quantity") * col("unit_price"), 2))
        .withColumn("discount_amount", 
                    round(col("quantity") * col("unit_price") * col("discount_pct"), 2))
        .withColumn("net_amount", 
                    round(col("quantity") * col("unit_price") * (1 - col("discount_pct")), 2))
        .withColumn("txn_year", year("transaction_date"))
        .withColumn("txn_month", month("transaction_date"))
        .withColumn("_processed_at", current_timestamp())
    )


@dlt.table(
    name="customers_silver",
    comment="Cleaned customer data with standardized fields"
)
@dlt.expect_or_drop("valid_email", "LENGTH(TRIM(email)) > 0")
@dlt.expect("valid_name", "customer_name IS NOT NULL")
def customers_silver():
    return (dlt.read("customers_bronze")
        .withColumn("email", lower(trim(col("email"))))
        .withColumn("tier", initcap(trim(col("tier"))))
        .withColumn("customer_name", trim(col("customer_name")))
        .withColumn("join_date", col("join_date").cast("date"))
        .withColumn("_processed_at", current_timestamp())
    )
```

### 🔧 Lab 8.3: Gold Layer — Business Aggregations

```python
# ─────────────────────────────────────────
# 🥇 GOLD LAYER — Business Aggregations
# ─────────────────────────────────────────

@dlt.table(
    name="daily_revenue",
    comment="Daily revenue metrics for BI dashboards"
)
def daily_revenue():
    return (
        dlt.read("sales_silver")
        .groupBy("transaction_date", "txn_year", "txn_month")
        .agg(
            countDistinct("transaction_id").alias("total_transactions"),
            countDistinct("customer_id").alias("unique_customers"),
            sum("quantity").alias("total_items_sold"),
            round(sum("gross_amount"), 2).alias("total_gross_revenue"),
            round(sum("discount_amount"), 2).alias("total_discounts"),
            round(sum("net_amount"), 2).alias("total_net_revenue"),
            round(avg("net_amount"), 2).alias("avg_order_value")
        )
    )


@dlt.table(
    name="product_performance",
    comment="Product performance metrics"
)
def product_performance():
    sales = dlt.read("sales_silver")
    products = dlt.read("products_bronze")
    
    return (
        sales.join(products, "product_id")
        .groupBy("product_id", "product_name", "category", "base_price")
        .agg(
            countDistinct("transaction_id").alias("times_purchased"),
            sum("quantity").alias("total_quantity_sold"),
            round(sum("net_amount"), 2).alias("total_revenue"),
            countDistinct("customer_id").alias("unique_buyers")
        )
    )


@dlt.table(
    name="customer_360",
    comment="Customer 360 view combining profile and transaction data"
)
def customer_360():
    customers = dlt.read("customers_silver")
    sales = dlt.read("sales_silver")
    
    customer_metrics = (
        sales.groupBy("customer_id")
        .agg(
            countDistinct("transaction_id").alias("total_orders"),
            round(sum("net_amount"), 2).alias("total_spent"),
            round(avg("net_amount"), 2).alias("avg_order_value"),
            min("transaction_date").alias("first_purchase"),
            max("transaction_date").alias("last_purchase")
        )
    )
    
    return customers.join(customer_metrics, "customer_id", "left")
```

---

## 4. Data Quality — EXPECT Decorators ⭐

### 📌 3 Loại Expectations

| Decorator | Hành vi khi vi phạm | Khi nào dùng |
|:--|:--|:--|
| `@dlt.expect("name", "condition")` | **Ghi nhận** (Warning) — row VẪN đi qua | Monitor quality, không block |
| `@dlt.expect_or_drop("name", "condition")` | **Loại bỏ** row vi phạm | Clean data, chấp nhận mất row |
| `@dlt.expect_or_fail("name", "condition")` | **DỪNG pipeline** | Critical data, không chấp nhận lỗi |

### 🔧 Lab 8.4: Ví Dụ Data Quality

```python
@dlt.table(name="payments_validated")
# Ghi nhận nhưng cho qua
@dlt.expect("has_currency", "currency IS NOT NULL")

# Loại row xấu
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect_or_drop("valid_status", "status IN ('completed', 'pending', 'refunded')")

# Dừng pipeline nếu vi phạm (critical)
@dlt.expect_or_fail("has_payment_id", "payment_id IS NOT NULL")

def payments_validated():
    return dlt.read("payments_raw")
```

### 📊 Xem Quality Metrics

Sau khi pipeline chạy, vào **Pipeline UI** → Tab **Data Quality**:

```
┌─────────────────────────────────────────────────────────┐
│ Data Quality Report                                      │
├──────────────────┬────────┬──────────┬──────────────────┤
│ Expectation      │ Status │ Records  │ Pass Rate        │
├──────────────────┼────────┼──────────┼──────────────────┤
│ has_currency     │ ⚠️ WARN │ 1000     │ 98.5% (15 fail) │
│ positive_amount  │ ✅ PASS │ 985      │ 100% (0 drop)   │
│ valid_status     │ ✅ PASS │ 985      │ 99.8% (2 drop)  │
│ has_payment_id   │ ✅ PASS │ 983      │ 100%            │
└──────────────────┴────────┴──────────┴──────────────────┘
```

---

## 5. Viết DLT Pipeline Bằng SQL

### 🔧 Lab 8.5: DLT SQL Syntax

Tạo notebook mới: `dlt_sales_sql`

```sql
-- ============================================
-- DLT PIPELINE: Sales Analytics (SQL Version)
-- ============================================

-- 🥉 BRONZE: Raw ingestion
CREATE OR REFRESH STREAMING TABLE sales_bronze
COMMENT "Raw sales transactions"
AS SELECT *, 
    _metadata.file_path AS _source_file,
    current_timestamp() AS _ingested_at
FROM cloud_files("/mnt/learning/landing/sales", "csv",
    map("header", "true", "inferSchema", "true")
);

-- 🥈 SILVER: Clean & validate  
CREATE OR REFRESH STREAMING TABLE sales_silver (
    -- Data Quality Constraints
    CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL),
    CONSTRAINT valid_quantity EXPECT (quantity > 0) ON VIOLATION DROP ROW,
    CONSTRAINT valid_price EXPECT (unit_price > 0) ON VIOLATION DROP ROW,
    CONSTRAINT valid_txn_id EXPECT (transaction_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT "Cleaned, validated sales transactions"
AS SELECT
    transaction_id,
    CAST(transaction_date AS DATE) AS transaction_date,
    customer_id,
    product_id,
    store_id,
    quantity,
    unit_price,
    discount_pct,
    ROUND(quantity * unit_price, 2) AS gross_amount,
    ROUND(quantity * unit_price * discount_pct, 2) AS discount_amount,
    ROUND(quantity * unit_price * (1 - discount_pct), 2) AS net_amount,
    YEAR(transaction_date) AS txn_year,
    MONTH(transaction_date) AS txn_month,
    current_timestamp() AS _processed_at
FROM STREAM(LIVE.sales_bronze);   -- ← Đọc từ Bronze table trong cùng pipeline


-- 🥇 GOLD: Daily Revenue
CREATE OR REFRESH LIVE TABLE daily_revenue
COMMENT "Daily revenue for BI dashboards"
AS SELECT
    transaction_date,
    txn_year,
    txn_month,
    COUNT(DISTINCT transaction_id) AS total_transactions,
    COUNT(DISTINCT customer_id) AS unique_customers,
    ROUND(SUM(net_amount), 2) AS total_net_revenue,
    ROUND(AVG(net_amount), 2) AS avg_order_value
FROM LIVE.sales_silver
GROUP BY transaction_date, txn_year, txn_month;


-- 🥇 GOLD: Product Performance
CREATE OR REFRESH LIVE TABLE product_performance
COMMENT "Product performance metrics"
AS SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(DISTINCT s.transaction_id) AS times_purchased,
    SUM(s.quantity) AS total_quantity_sold,
    ROUND(SUM(s.net_amount), 2) AS total_revenue
FROM LIVE.sales_silver s
JOIN LIVE.products_bronze p ON s.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category;
```

### 📌 SQL vs Python DLT

| Tiêu chí | SQL DLT | Python DLT |
|:--|:--|:--|
| **Cú pháp** | `CREATE OR REFRESH LIVE TABLE` | `@dlt.table` decorator |
| **Đọc bảng khác** | `LIVE.table_name` | `dlt.read("table_name")` |
| **Streaming** | `STREAM(LIVE.table)` | `dlt.read_stream("table")` |
| **Data quality** | `CONSTRAINT ... EXPECT` | `@dlt.expect()` |
| **Best for** | SQL-heavy teams, simple transforms | Complex logic, Python libraries |

---

## 6. Deploy & Manage DLT Pipeline

### 🔧 Lab 8.6: Tạo DLT Pipeline Qua UI

**Bước 1**: Menu trái → **Delta Live Tables** → **Create Pipeline**

**Bước 2**: Cấu hình:

| Setting | Giá trị | Giải thích |
|:--|:--|:--|
| **Pipeline name** | `sales-dlt-pipeline` | Tên pipeline |
| **Product edition** | `Pro` hoặc `Advanced` | Pro đủ cho hầu hết cases |
| **Source code** | Path đến notebook DLT | `/Users/.../dlt_sales_pipeline` |
| **Target schema** | `sales_learning.dlt` | Schema lưu output tables |
| **Cluster mode** | `Fixed size` hoặc `Enhanced Autoscaling` | Auto cho production |
| **Cluster size** | `1 worker` (học) | Nhỏ cho tiết kiệm |

**Bước 3**: Nhấn **Start** → Pipeline chạy

### 📊 Pipeline UI — Dependency Graph

```
Pipeline: sales-dlt-pipeline          Status: ✅ Completed

┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│ sales_bronze │────→│ sales_silver │────→│daily_revenue │
└──────────────┘     └──────┬───────┘     └──────────────┘
                            │
┌──────────────┐            │              ┌──────────────┐
│ products_    │────────────┴────────────→│ product_     │
│ bronze       │                          │ performance  │
└──────────────┘                          └──────────────┘

┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│ customers_   │────→│ customers_   │────→│ customer_360 │
│ bronze       │     │ silver       │     └──────────────┘
└──────────────┘     └──────────────┘
```

> DLT tự vẽ dependency graph! Bạn KHÔNG cần khai báo thứ tự.

### 📌 Pipeline Modes

| Mode | Mô tả | Khi nào dùng |
|:--|:--|:--|
| **Triggered** | Chạy 1 lần, xử lý all data, rồi dừng | Batch pipeline, scheduled |
| **Continuous** | Chạy liên tục, xử lý data mới real-time | Near real-time pipeline |

### 📌 Development vs Production

| Setting | Development | Production |
|:--|:--|:--|
| **Mode** | Development | Production |
| **Hành vi** | Cho phép recompute, skip errors | Strict, fail on error |
| **Cluster** | Nhỏ, reuse | Auto-scaling |
| **Scheduling** | Manual trigger | Cron schedule |

---

## 7. DLT vs Manual Pipeline — So Sánh

| Tiêu chí | Manual (Phase 4-5) | DLT (Phase 8) |
|:--|:--|:--|
| **Code length** | 200+ dòng | 80 dòng |
| **Dependency management** | Tự quản | Tự động |
| **Data quality** | Tự viết assert | `@dlt.expect` built-in |
| **Incremental** | Tự code watermark | Tự động |
| **OPTIMIZE/VACUUM** | Tự schedule | Tự động |
| **Error handling** | Try-catch | Built-in retry |
| **Monitoring** | Tự build | UI Dashboard |
| **Khi nào dùng** | Custom logic phức tạp | **Standard ETL pipeline** ⭐ |

---

## 8. Tổng Kết Phase 8

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu DLT là gì và tại sao dùng | ⬜ |
| 2 | Viết DLT pipeline bằng Python (@dlt.table) | ⬜ |
| 3 | Viết DLT pipeline bằng SQL (CREATE LIVE TABLE) | ⬜ |
| 4 | Dùng Data Quality expectations (expect, drop, fail) | ⬜ |
| 5 | Phân biệt Streaming Table vs Materialized View | ⬜ |
| 6 | Deploy pipeline qua UI | ⬜ |
| 7 | Đọc Dependency Graph | ⬜ |
| 8 | Phân biệt Triggered vs Continuous mode | ⬜ |

---

## 🧪 Quiz Phase 8

1. **DLT** khác gì viết pipeline thủ công bằng notebook + Workflows?
2. `@dlt.expect_or_drop` khác `@dlt.expect_or_fail` thế nào?
3. Bạn muốn Bronze table tự ingest file mới. Dùng `dlt.read` hay `dlt.read_stream`?
4. Trong SQL DLT, cách tham chiếu bảng Bronze từ Silver là gì?
5. Pipeline DLT chạy xong, bạn thêm file mới vào landing zone. Bạn chạy lại pipeline. Chuyện gì xảy ra?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. DLT là **declarative** (khai báo kết quả mong muốn) vs manual là **imperative** (viết từng bước). DLT tự quản lý: dependencies, incremental processing, data quality, OPTIMIZE/VACUUM.

2. `expect_or_drop`: **loại bỏ** row vi phạm, pipeline tiếp tục chạy. `expect_or_fail`: **dừng toàn bộ pipeline** khi có bất kỳ row nào vi phạm.

3. `dlt.read_stream` — vì muốn **streaming** (append-only, chỉ đọc data mới). `dlt.read` đọc **toàn bộ** data mỗi lần (batch).

4. `LIVE.table_name` cho batch, `STREAM(LIVE.table_name)` cho streaming. Ví dụ: `FROM STREAM(LIVE.sales_bronze)`.

5. DLT chỉ xử lý **file mới** (nhờ checkpoint). File cũ KHÔNG bị reprocess → KHÔNG duplicate.

</details>

> ✅ Hoàn thành Phase 8! Tiếp theo: **Phase 9 — MLflow & ML Engineering** 🚀
