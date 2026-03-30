# 🎓 Phase 12 — Kimball Dimensional Modeling Trên Databricks

> **Mục tiêu Phase này**: Biến Gold layer từ các bảng aggregate rời rạc thành mô hình phân tích chuẩn **Kimball** gồm **fact + dimensions**, có **surrogate key**, **grain rõ ràng**, và **SCD Type 2** để phục vụ BI/dashboard ổn định.

---

## 1. Vì Sao Cần Một Phase Riêng Cho Kimball?

Ở nhiều dự án mới học Databricks, Gold thường dừng ở mức:

- `daily_revenue`
- `top_products`
- `customer_360`

Các bảng này hữu ích cho demo nhanh, nhưng chưa đủ tốt cho hệ thống analytics lâu dài vì:

| Vấn đề | Hậu quả |
|:--|:--|
| Không khai báo **grain** rõ | Dễ double count khi join |
| Không có **surrogate key** | Khó quản lý history dimension |
| Không có **SCD policy** | Báo cáo lịch sử sai khi customer đổi tier/city |
| Mỗi dashboard tự join theo cách riêng | KPI không nhất quán |

> 💡 Kimball không thay thế Medallion.  
> **Medallion** trả lời câu hỏi "pipeline đi qua các tầng nào".  
> **Kimball** trả lời câu hỏi "dữ liệu analytics ở Gold nên model ra sao để business dùng ổn định".

---

## 2. Khái Niệm Cốt Lõi Của Kimball

### 📌 Grain — Hạt Dữ Liệu

Trước khi tạo fact table, phải chốt đúng câu này:

> "Mỗi row trong fact table đại diện cho cái gì?"

Ví dụ cho bài sales:

- `fact_sales`: **1 dòng = 1 transaction line item**
- Không phải: 1 ngày
- Không phải: 1 customer
- Không phải: 1 product

Nếu grain mơ hồ, toàn bộ model phía sau sẽ sai.

### 📌 Fact vs Dimension

| Loại bảng | Chứa gì | Ví dụ |
|:--|:--|:--|
| **Fact** | Metrics, sự kiện phát sinh | `fact_sales` |
| **Dimension** | Ngữ cảnh mô tả | `dim_customer`, `dim_product`, `dim_store`, `dim_date` |

### 📌 Star Schema

```text
                 dim_date
                    |
                    |
dim_customer --- fact_sales --- dim_product
                    |
                    |
                 dim_store
```

### 📌 Surrogate Key

- `customer_id`, `product_id` từ source là **business key**
- `customer_key`, `product_key` trong dimension là **surrogate key**

Surrogate key giúp:

- quản lý SCD Type 2
- tách business logic khỏi id gốc
- join fact ổn định theo đúng version của dimension tại thời điểm giao dịch

---

## 3. Thiết Kế Model Trước Khi Viết SQL

### 🧭 Mẫu Thiết Kế Tối Thiểu

| Bảng | Grain | Business key | Surrogate key | Ghi chú |
|:--|:--|:--|:--|:--|
| `dim_date` | 1 row / 1 calendar date | `full_date` | `date_key` | key dạng `yyyymmdd` |
| `dim_product` | 1 row / 1 product hiện hành | `product_id` | `product_key` | thường SCD1 |
| `dim_store` | 1 row / 1 store hiện hành | `store_id` | `store_key` | thường SCD1 |
| `dim_customer` | 1 row / 1 version của customer | `customer_id` | `customer_key` | SCD2 |
| `fact_sales` | 1 row / 1 transaction line item | `transaction_id` | không bắt buộc | chứa measures |

### 📌 Quy Tắc Vàng

1. Fact chỉ chứa **measures + foreign keys + degenerate dimensions**.
2. Không nhét text mô tả dài vào fact.
3. Mỗi dimension phải có chính sách rõ: **SCD1 hay SCD2**.
4. Tên cột nên ổn định: `*_key`, `*_id`, `is_current`, `effective_from`, `effective_to`.

---

## 4. Lab 12.1: Tạo `dim_date`

```sql
-- Cell 1: Tạo date dimension
%sql
CREATE OR REPLACE TABLE sales_learning.gold.dim_date AS
SELECT
    CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
    d AS full_date,
    YEAR(d) AS year_num,
    QUARTER(d) AS quarter_num,
    MONTH(d) AS month_num,
    date_format(d, 'MMMM') AS month_name,
    DAY(d) AS day_num,
    date_format(d, 'E') AS day_name,
    CASE WHEN dayofweek(d) IN (1, 7) THEN true ELSE false END AS is_weekend
FROM (
    SELECT explode(sequence(
        TO_DATE('2024-01-01'),
        TO_DATE('2025-12-31'),
        INTERVAL 1 DAY
    )) AS d
);
```

### ✅ Kỳ vọng

- `date_key` dễ đọc với BI tools
- Không cần join trực tiếp vào calendar logic trong mỗi dashboard

---

## 5. Lab 12.2: Tạo Các Dimension SCD1

### 🔧 `dim_product`

```sql
-- Cell 2: Product dimension
%sql
CREATE OR REPLACE TABLE sales_learning.gold.dim_product AS
SELECT
    ROW_NUMBER() OVER (ORDER BY product_id) AS product_key,
    product_id,
    product_name,
    category,
    base_price,
    current_timestamp() AS _loaded_at
FROM sales_learning.silver.products;
```

### 🔧 `dim_store`

```sql
-- Cell 3: Store dimension
%sql
CREATE OR REPLACE TABLE sales_learning.gold.dim_store AS
SELECT
    ROW_NUMBER() OVER (ORDER BY store_id) AS store_key,
    store_id,
    store_name,
    city,
    region,
    current_timestamp() AS _loaded_at
FROM sales_learning.silver.stores;
```

> Nếu workspace của bạn đang dùng tên Silver khác như `clean_transactions`, `products_silver`, `stores_silver`, hãy map lại cho đúng.

---

## 6. Lab 12.3: Tạo `dim_customer` Với SCD Type 2

### 📖 Khi Nào Dùng SCD2?

Dùng khi business hỏi theo kiểu:

- "Doanh thu của khách hàng khi họ còn ở tier Silver là bao nhiêu?"
- "Tháng trước customer thuộc city nào ở thời điểm mua?"

Nếu update đè trực tiếp, bạn sẽ **mất lịch sử**.

### 🔧 Bước 1: Tạo bảng dimension

```sql
-- Cell 4: Customer SCD2 dimension
%sql
CREATE OR REPLACE TABLE sales_learning.gold.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY,
    customer_id INT,
    customer_name STRING,
    email STRING,
    city STRING,
    tier STRING,
    customer_segment STRING,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN,
    _loaded_at TIMESTAMP
)
USING DELTA;
```

### 🔧 Bước 2: Initial load

```sql
-- Cell 5: Nạp dữ liệu ban đầu
%sql
INSERT INTO sales_learning.gold.dim_customer (
    customer_id,
    customer_name,
    email,
    city,
    tier,
    customer_segment,
    effective_from,
    effective_to,
    is_current,
    _loaded_at
)
SELECT
    customer_id,
    customer_name,
    email,
    city,
    tier,
    customer_segment,
    CURRENT_DATE() AS effective_from,
    DATE '9999-12-31' AS effective_to,
    true AS is_current,
    current_timestamp() AS _loaded_at
FROM sales_learning.silver.customers;
```

### 🔧 Bước 3: Xử lý bản ghi thay đổi

```sql
-- Cell 6: Tạo staging view chứa các customer mới hoặc thay đổi
%sql
CREATE OR REPLACE TEMP VIEW customer_delta AS
SELECT
    s.customer_id,
    s.customer_name,
    s.email,
    s.city,
    s.tier,
    s.customer_segment
FROM sales_learning.silver.customers s
LEFT JOIN sales_learning.gold.dim_customer d
    ON s.customer_id = d.customer_id
   AND d.is_current = true
WHERE d.customer_id IS NULL
   OR COALESCE(s.customer_name, '') <> COALESCE(d.customer_name, '')
   OR COALESCE(s.email, '') <> COALESCE(d.email, '')
   OR COALESCE(s.city, '') <> COALESCE(d.city, '')
   OR COALESCE(s.tier, '') <> COALESCE(d.tier, '')
   OR COALESCE(s.customer_segment, '') <> COALESCE(d.customer_segment, '');
```

```sql
-- Cell 7: Đóng version hiện tại
%sql
UPDATE sales_learning.gold.dim_customer
SET
    effective_to = date_sub(CURRENT_DATE(), 1),
    is_current = false
WHERE is_current = true
  AND customer_id IN (SELECT customer_id FROM customer_delta);
```

```sql
-- Cell 8: Chèn version mới
%sql
INSERT INTO sales_learning.gold.dim_customer (
    customer_id,
    customer_name,
    email,
    city,
    tier,
    customer_segment,
    effective_from,
    effective_to,
    is_current,
    _loaded_at
)
SELECT
    customer_id,
    customer_name,
    email,
    city,
    tier,
    customer_segment,
    CURRENT_DATE(),
    DATE '9999-12-31',
    true,
    current_timestamp()
FROM customer_delta;
```

### 📌 Trạng Thái Sau Khi Chạy

| customer_id | customer_key | tier | effective_from | effective_to | is_current |
|:--|:--|:--|:--|:--|:--|
| 1001 | 1 | Silver | 2024-01-01 | 2024-03-31 | false |
| 1001 | 8 | Gold | 2024-04-01 | 9999-12-31 | true |

---

## 7. Lab 12.4: Tạo `fact_sales`

```sql
-- Cell 9: Fact table ở grain transaction line item
%sql
CREATE OR REPLACE TABLE sales_learning.gold.fact_sales AS
SELECT
    d.date_key,
    c.customer_key,
    p.product_key,
    sdim.store_key,
    s.transaction_id,                 -- degenerate dimension
    s.customer_id,
    s.product_id,
    s.store_id,
    s.quantity,
    s.unit_price,
    s.discount_pct,
    s.gross_amount,
    s.discount_amount,
    s.net_amount,
    s._processed_at AS pipeline_processed_at
FROM sales_learning.silver.sales s
JOIN sales_learning.gold.dim_date d
    ON s.transaction_date = d.full_date
JOIN sales_learning.gold.dim_customer c
    ON s.customer_id = c.customer_id
   AND s.transaction_date BETWEEN c.effective_from AND c.effective_to
JOIN sales_learning.gold.dim_product p
    ON s.product_id = p.product_id
JOIN sales_learning.gold.dim_store sdim
    ON s.store_id = sdim.store_id;
```

### 📌 Tại Sao Join `dim_customer` Theo Date Range?

Vì customer có thể đổi:

- tier
- city
- segment

Fact phải trỏ tới **đúng version** của customer tại thời điểm giao dịch, không phải version hiện tại.

---

## 8. Lab 12.5: Quality Checks Cho Star Schema

```sql
-- Cell 10: Check 1 - fact có bị orphan key không?
%sql
SELECT COUNT(*) AS orphan_customer_keys
FROM sales_learning.gold.fact_sales
WHERE customer_key IS NULL;
```

```sql
-- Cell 11: Check 2 - revenue fact có khớp Silver không?
%sql
SELECT
    (SELECT ROUND(SUM(net_amount), 2) FROM sales_learning.silver.sales) AS silver_revenue,
    (SELECT ROUND(SUM(net_amount), 2) FROM sales_learning.gold.fact_sales) AS fact_revenue;
```

```sql
-- Cell 12: Check 3 - mỗi customer chỉ có 1 bản ghi current
%sql
SELECT customer_id, COUNT(*) AS current_rows
FROM sales_learning.gold.dim_customer
WHERE is_current = true
GROUP BY customer_id
HAVING COUNT(*) > 1;
```

---

## 9. Best Practices Kimball Trên Databricks

| # | Best practice | Lý do |
|:--|:--|:--|
| 1 | Viết rõ **grain** trước khi code | Tránh sai mô hình ngay từ đầu |
| 2 | Dùng dimension tables riêng, không nhét text vào fact | Fact gọn, query nhanh hơn |
| 3 | SCD2 chỉ áp dụng cho thuộc tính cần history | Giảm độ phức tạp không cần thiết |
| 4 | Fact join dimension bằng surrogate key | Bảo toàn history đúng thời điểm |
| 5 | Kiểm tra reconciliation giữa Silver và Fact | Tránh mất hoặc double data |
| 6 | Tách `analytics`/`gold` views cho dashboard | Không để BI query thẳng bảng thô |

---

## 10. Tổng Kết Phase 12

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Phân biệt fact và dimension | ⬜ |
| 2 | Viết grain statement trước khi model | ⬜ |
| 3 | Tạo `dim_date`, `dim_product`, `dim_store` | ⬜ |
| 4 | Tạo `dim_customer` kiểu SCD Type 2 | ⬜ |
| 5 | Tạo `fact_sales` join đúng version dimension | ⬜ |
| 6 | Viết quality checks cho star schema | ⬜ |

---

## 🧪 Quiz Phase 12

1. Tại sao `fact_sales` không nên chứa `customer_name` trực tiếp?
2. Khác biệt chính giữa business key và surrogate key là gì?
3. Khi nào nên dùng SCD2 thay vì SCD1?
4. Vì sao join fact vào `dim_customer` phải theo `effective_from/effective_to`?
5. Một Gold table aggregate như `daily_revenue` có thay thế hoàn toàn star schema không?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. Vì `customer_name` là thuộc tính mô tả, nên nằm ở dimension. Để trong fact làm tăng lặp dữ liệu và khó quản lý history.
2. Business key là id từ source; surrogate key là id nội bộ của warehouse để quản lý dimension/history.
3. Khi business cần xem đúng thuộc tính lịch sử tại thời điểm giao dịch, ví dụ tier/city cũ của customer.
4. Vì customer có thể có nhiều version. Fact phải join vào version đang hiệu lực ở ngày giao dịch.
5. Không. Aggregate table phù hợp cho use case hẹp; star schema là semantic model ổn định hơn cho BI và nhiều dashboard.

</details>

> ✅ Hoàn thành Phase 12! Tiếp theo: **Phase 13 — Databricks SQL, AI/BI Dashboards & Serving Layer** 📊
