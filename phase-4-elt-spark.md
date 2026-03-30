# 🎓 Phase 4 — ELT with Spark SQL & PySpark

> **Mục tiêu Phase này**: Transform dữ liệu từ Bronze → Silver → Gold. Học cách dùng cả **Spark SQL** và **PySpark** để clean, validate, join, và aggregate dữ liệu.

---

## 1. ELT vs ETL — Tầm Quan Trọng

### 🔄 ETL (Truyền Thống)

```
Source → [Extract] → Staging → [Transform] → [Load] → Warehouse
                        ↑ Transform TRƯỚC khi load
```

### 🔄 ELT (Hiện Đại — Databricks)

```
Source → [Extract + Load] → Bronze (Raw) → [Transform] → Silver → Gold
                              ↑ Load TRƯỚC, Transform SAU trên platform
```

### 💡 Tại Sao ELT Trên Databricks?

| Lý do | Giải thích |
|:--|:--|
| **Raw data được bảo toàn** | Bronze giữ nguyên data gốc → replay khi cần |
| **Compute mạnh** | Spark xử lý transform nhanh trên cluster |
| **Linh hoạt** | Thay đổi logic transform mà KHÔNG cần re-extract |
| **Schema evolution** | Delta Lake hỗ trợ schema thay đổi tự nhiên |

---

## 2. Chuẩn Bị Dữ Liệu Bronze

### 🔧 Lab 4.1: Tạo Bronze Tables

```python
# Cell 1: Tạo Sales Bronze
sales_data = [
    ("TXN-001", "2024-01-15", 1001, 501, 10, 3, 29.99, 0.10),
    ("TXN-002", "2024-01-15", 1002, 502, 10, 1, 49.99, 0.00),
    ("TXN-003", "2024-01-16", 1001, 503, 11, 2, 19.99, 0.05),
    ("TXN-004", "2024-01-16", 1003, 501, 12, 5, 29.99, 0.15),
    ("TXN-005", "2024-01-17", 1004, 504, 10, 1, 99.99, 0.00),
    ("TXN-006", "2024-01-17", 1002, 501, 11, 2, 29.99, 0.10),
    ("TXN-007", "2024-01-18", 1005, 505, 12, 4, 14.99, 0.00),
    ("TXN-008", "2024-01-18", 1001, 502, 10, 1, 49.99, 0.20),
    ("TXN-009", "2024-01-19", 1003, 506, 11, 3, 39.99, 0.05),
    ("TXN-010", "2024-01-19", 1006, 501, 10, 2, 29.99, 0.00),
    # Dữ liệu bẩn - intentional
    ("TXN-003", "2024-01-16", 1001, 503, 11, 2, 19.99, 0.05),   # DUPLICATE
    ("TXN-011", "2024-01-20", None, 501, 10, 1, 29.99, 0.00),   # NULL customer
    ("TXN-012", "2024-01-20", 1007, 507, 13, -1, 29.99, 0.00),  # NEGATIVE quantity
]

columns = ["transaction_id", "transaction_date", "customer_id", "product_id", 
           "store_id", "quantity", "unit_price", "discount_pct"]

df_sales = spark.createDataFrame(sales_data, columns)
df_sales.write.format("delta").mode("overwrite").saveAsTable("default.sales_bronze")
print(f"✅ sales_bronze: {df_sales.count()} rows (có dữ liệu bẩn)")
```

```python
# Cell 2: Tạo Customers Bronze
customers_data = [
    (1001, "Nguyễn Văn A", "a@email.com", "Hà Nội", "Gold", "2023-01-15"),
    (1002, "Trần Thị B", "b@email.com", "HCM", "Silver", "2023-03-20"),
    (1003, "Lê Văn C", "c@email.com", "Đà Nẵng", "Bronze", "2023-06-01"),
    (1004, "Phạm Thị D", "d@email.com", "Hà Nội", "Gold", "2023-09-10"),
    (1005, "Hoàng Văn E", "e@email.com", "HCM", "Silver", "2023-11-25"),
    (1006, "Vũ Thị F", "F@EMAIL.COM", "Đà Nẵng", "bronze", "2024-01-01"),  # Email uppercase, tier lowercase
    (1007, "Đỗ Văn G", "", "Hà Nội", "Silver", "2024-01-10"),               # Email rỗng
]

columns_cust = ["customer_id", "customer_name", "email", "city", "tier", "join_date"]
df_customers = spark.createDataFrame(customers_data, columns_cust)
df_customers.write.format("delta").mode("overwrite").saveAsTable("default.customers_bronze")
print(f"✅ customers_bronze: {df_customers.count()} rows")
```

```python
# Cell 3: Tạo Products Bronze
products_data = [
    (501, "Áo Thun Basic", "Quần Áo", 29.99),
    (502, "Quần Jean Slim", "Quần Áo", 49.99),
    (503, "Giày Sneaker", "Giày Dép", 19.99),
    (504, "Túi Xách Da", "Phụ Kiện", 99.99),
    (505, "Nón Lưỡi Trai", "Phụ Kiện", 14.99),
    (506, "Kính Mát UV", "Phụ Kiện", 39.99),
    (507, "Áo Khoác", "Quần Áo", 89.99)
]

columns_prod = ["product_id", "product_name", "category", "base_price"]
df_products = spark.createDataFrame(products_data, columns_prod)
df_products.write.format("delta").mode("overwrite").saveAsTable("default.products_bronze")
print(f"✅ products_bronze: {df_products.count()} rows")
```

---

## 3. Bronze → Silver: Data Cleansing

### 📋 Checklist Làm Sạch Dữ Liệu

| # | Vấn đề | Giải pháp |
|:--|:--|:--|
| 1 | **Duplicates** | Loại bỏ bản ghi trùng |
| 2 | **NULL values** | Filter hoặc fill default |
| 3 | **Invalid values** | Filter (quantity > 0) |
| 4 | **Inconsistent format** | Chuẩn hóa (lowercase, trim) |
| 5 | **Data type issues** | Cast đúng kiểu |
| 6 | **Derived columns** | Tính toán các cột mới |

### 🔧 Lab 4.2: Clean Sales — Spark SQL

```sql
-- Cell 4: Tạo Silver Sales bằng Spark SQL
%sql
CREATE OR REPLACE TABLE default.sales_silver AS

WITH deduplicated AS (
    -- Bước 1: Loại bỏ DUPLICATE bằng ROW_NUMBER
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id 
            ORDER BY transaction_date DESC
        ) AS row_num
    FROM default.sales_bronze
),

cleaned AS (
    -- Bước 2: Filter — chỉ giữ row_num = 1, loại NULL và invalid
    SELECT
        transaction_id,
        CAST(transaction_date AS DATE) AS transaction_date,
        customer_id,
        product_id,
        store_id,
        quantity,
        unit_price,
        discount_pct
    FROM deduplicated
    WHERE row_num = 1                   -- Loại duplicate
      AND customer_id IS NOT NULL       -- Loại NULL customer
      AND quantity > 0                  -- Loại quantity <= 0
      AND unit_price > 0               -- Loại price <= 0
)

-- Bước 3: Enrich — thêm Derived Columns
SELECT
    *,
    ROUND(quantity * unit_price, 2) AS gross_amount,                              -- Tổng tiền trước giảm giá
    ROUND(quantity * unit_price * discount_pct, 2) AS discount_amount,            -- Số tiền giảm
    ROUND(quantity * unit_price * (1 - discount_pct), 2) AS net_amount,           -- Tiền thực thu
    YEAR(transaction_date) AS txn_year,
    MONTH(transaction_date) AS txn_month,
    DAY(transaction_date) AS txn_day,
    DAYOFWEEK(transaction_date) AS txn_day_of_week,
    current_timestamp() AS _processed_at
FROM cleaned;
```

```sql
-- Cell 5: Kiểm tra kết quả
%sql
SELECT COUNT(*) AS total_silver FROM default.sales_silver;
-- Mong đợi: 10 rows (loại 1 duplicate, 1 NULL customer, 1 negative qty)

SELECT * FROM default.sales_silver ORDER BY transaction_id;
```

### 🔧 Lab 4.3: Clean Sales — PySpark (Cùng Logic)

```python
# Cell 6: Cùng logic nhưng bằng PySpark
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Đọc Bronze
df_bronze = spark.table("default.sales_bronze")

# Bước 1: Deduplicate
window_spec = Window.partitionBy("transaction_id").orderBy(col("transaction_date").desc())

df_dedup = (df_bronze
    .withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)

# Bước 2: Filter invalid data
df_clean = (df_dedup
    .filter(col("customer_id").isNotNull())
    .filter(col("quantity") > 0)
    .filter(col("unit_price") > 0)
)

# Bước 3: Enrich — thêm derived columns
df_silver = (df_clean
    .withColumn("transaction_date", col("transaction_date").cast("date"))
    .withColumn("gross_amount", round(col("quantity") * col("unit_price"), 2))
    .withColumn("discount_amount", round(col("quantity") * col("unit_price") * col("discount_pct"), 2))
    .withColumn("net_amount", round(col("quantity") * col("unit_price") * (1 - col("discount_pct")), 2))
    .withColumn("txn_year", year("transaction_date"))
    .withColumn("txn_month", month("transaction_date"))
    .withColumn("txn_day", dayofmonth("transaction_date"))
    .withColumn("txn_day_of_week", dayofweek("transaction_date"))
    .withColumn("_processed_at", current_timestamp())
)

# Ghi Silver
df_silver.write.format("delta").mode("overwrite").saveAsTable("default.sales_silver_pyspark")

print(f"✅ Silver table: {df_silver.count()} rows")
display(df_silver)
```

### 🔧 Lab 4.4: Clean Customers

```sql
-- Cell 7: Customers Silver
%sql
CREATE OR REPLACE TABLE default.customers_silver AS
SELECT
    customer_id,
    TRIM(customer_name) AS customer_name,
    LOWER(TRIM(email)) AS email,                         -- Chuẩn hóa email → lowercase
    TRIM(city) AS city,
    INITCAP(TRIM(tier)) AS tier,                         -- Chuẩn hóa tier → Title Case
    CAST(join_date AS DATE) AS join_date,
    DATEDIFF(current_date(), CAST(join_date AS DATE)) AS days_since_join,
    CASE 
        WHEN DATEDIFF(current_date(), CAST(join_date AS DATE)) > 365 THEN 'Loyal'
        WHEN DATEDIFF(current_date(), CAST(join_date AS DATE)) > 180 THEN 'Regular'
        ELSE 'New'
    END AS customer_segment,
    current_timestamp() AS _processed_at
FROM default.customers_bronze
WHERE customer_name IS NOT NULL
  AND LENGTH(TRIM(email)) > 0;                            -- Loại email rỗng
```

---

## 4. Silver → Gold: Business Aggregations

### 🔧 Lab 4.5: Tạo Gold Tables

```sql
-- Cell 8: Gold — Daily Revenue Summary
%sql
CREATE OR REPLACE TABLE default.gold_daily_revenue AS
SELECT
    s.transaction_date,
    s.txn_year,
    s.txn_month,
    COUNT(DISTINCT s.transaction_id) AS total_transactions,
    COUNT(DISTINCT s.customer_id) AS unique_customers,
    SUM(s.quantity) AS total_items_sold,
    ROUND(SUM(s.gross_amount), 2) AS total_gross_revenue,
    ROUND(SUM(s.discount_amount), 2) AS total_discounts,
    ROUND(SUM(s.net_amount), 2) AS total_net_revenue,
    ROUND(AVG(s.net_amount), 2) AS avg_order_value,
    current_timestamp() AS _processed_at
FROM default.sales_silver s
GROUP BY s.transaction_date, s.txn_year, s.txn_month
ORDER BY s.transaction_date;
```

```sql
-- Cell 9: Gold — Product Performance
%sql
CREATE OR REPLACE TABLE default.gold_product_performance AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.base_price,
    COUNT(DISTINCT s.transaction_id) AS times_purchased,
    SUM(s.quantity) AS total_quantity_sold,
    ROUND(SUM(s.net_amount), 2) AS total_revenue,
    ROUND(AVG(s.net_amount), 2) AS avg_revenue_per_txn,
    COUNT(DISTINCT s.customer_id) AS unique_buyers,
    current_timestamp() AS _processed_at
FROM default.sales_silver s
JOIN default.products_bronze p ON s.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category, p.base_price
ORDER BY total_revenue DESC;
```

```sql
-- Cell 10: Gold — Customer 360 View
%sql
CREATE OR REPLACE TABLE default.gold_customer_360 AS
SELECT
    c.customer_id,
    c.customer_name,
    c.email,
    c.city,
    c.tier,
    c.customer_segment,
    COUNT(DISTINCT s.transaction_id) AS total_orders,
    ROUND(SUM(s.net_amount), 2) AS total_spent,
    ROUND(AVG(s.net_amount), 2) AS avg_order_value,
    MIN(s.transaction_date) AS first_purchase_date,
    MAX(s.transaction_date) AS last_purchase_date,
    DATEDIFF(MAX(s.transaction_date), MIN(s.transaction_date)) AS customer_lifespan_days,
    current_timestamp() AS _processed_at
FROM default.customers_silver c
LEFT JOIN default.sales_silver s ON c.customer_id = s.customer_id
GROUP BY c.customer_id, c.customer_name, c.email, c.city, c.tier, c.customer_segment
ORDER BY total_spent DESC;
```

---

## 5. Window Functions — Công Cụ Mạnh Mẽ

### 🔧 Lab 4.6: Window Functions Thực Hành

```sql
-- Cell 11: Running Total — Doanh thu tích lũy
%sql
SELECT
    transaction_date,
    total_net_revenue,
    SUM(total_net_revenue) OVER (
        ORDER BY transaction_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_total_revenue
FROM default.gold_daily_revenue;
```

```sql
-- Cell 12: Rank Products per Category
%sql
SELECT
    product_name,
    category,
    total_revenue,
    RANK() OVER (PARTITION BY category ORDER BY total_revenue DESC) AS rank_in_category,
    ROUND(
        total_revenue / SUM(total_revenue) OVER (PARTITION BY category) * 100, 1
    ) AS pct_of_category_revenue
FROM default.gold_product_performance;
```

```sql
-- Cell 13: Customer — Moving Average
%sql
SELECT
    transaction_date,
    total_net_revenue,
    ROUND(AVG(total_net_revenue) OVER (
        ORDER BY transaction_date
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ), 2) AS moving_avg_3day
FROM default.gold_daily_revenue;
```

---

## 6. Spark SQL vs PySpark — Khi Nào Dùng Cái Nào?

| Tiêu chí | Spark SQL | PySpark |
|:--|:--|:--|
| **Đơn giản, dễ đọc** | ✅ Ai biết SQL đều đọc được | 🟡 Cần biết Python |
| **Complex transforms** | 🟡 CTE dài dòng | ✅ Method chaining gọn |
| **Dynamic logic** | ❌ Khó (phải dùng f-string) | ✅ Dễ (if/else, loops) |
| **Unit testing** | ❌ Khó test | ✅ Dễ test từng function |
| **Reusable functions** | ❌ UDF hạn chế | ✅ Python functions |
| **Best for** | Ad-hoc queries, Gold layer | Complex ETL, Silver layer |

### 💡 Khuyến Nghị

> **Bronze → Silver**: Dùng **PySpark** (logic phức tạp, cần reusable functions)
> **Silver → Gold**: Dùng **Spark SQL** (aggregations đơn giản, dễ đọc)
> **Ad-hoc analysis**: Dùng **Spark SQL** (nhanh, trực quan)

---

## 7. Tổng Kết Phase 4

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu ELT pattern (Load trước, Transform sau) | ⬜ |
| 2 | Data Cleansing: deduplicate, filter NULL/invalid | ⬜ |
| 3 | Data standardization: lowercase, trim, cast | ⬜ |
| 4 | Derived columns: computed fields | ⬜ |
| 5 | JOINs: inner, left, cross | ⬜ |
| 6 | Aggregations: GROUP BY, SUM, AVG, COUNT DISTINCT | ⬜ |
| 7 | Window Functions: ROW_NUMBER, RANK, Running Total | ⬜ |
| 8 | Viết cả Spark SQL và PySpark cho cùng logic | ⬜ |
| 9 | Medallion: Bronze → Silver → Gold flow | ⬜ |

---

## 🧪 Quiz Phase 4

1. **ELT** khác **ETL** ở điểm nào? Tại sao Databricks dùng ELT?
2. Bạn có column `email` chứa cả uppercase và lowercase. Viết SQL chuẩn hóa.
3. Bạn muốn loại bỏ duplicate theo `transaction_id`, giữ record mới nhất. Viết SQL.
4. **Window Function** `RANK()` khác `ROW_NUMBER()` thế nào?
5. Khi nào nên dùng PySpark thay vì Spark SQL?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **ETL**: Transform trước khi load vào warehouse. **ELT**: Load raw data trước (Bronze), transform sau trên platform. Databricks dùng ELT vì: (a) giữ nguyên raw data, (b) Spark compute mạnh xử lý transform nhanh, (c) linh hoạt thay đổi logic.

2. `SELECT LOWER(TRIM(email)) AS email FROM customers`

3. ```sql
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY transaction_date DESC) AS rn
    FROM sales
)
SELECT * FROM ranked WHERE rn = 1
```

4. `RANK()`: nếu 2 rows cùng giá trị → cùng rank (1, 1, 3). `ROW_NUMBER()`: luôn unique, random nếu tie (1, 2, 3).

5. Dùng PySpark khi: (a) logic phức tạp cần if/else, loops, (b) cần tạo reusable functions, (c) cần unit testing, (d) tích hợp Python libraries (pandas, ML).

</details>

> ✅ Hoàn thành Phase 4! Tiếp theo: **Phase 5 — Workflows & Orchestration** 🚀
