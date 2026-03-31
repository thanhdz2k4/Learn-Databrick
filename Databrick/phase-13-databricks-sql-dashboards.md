# 🎓 Phase 13 — Databricks SQL, AI/BI Dashboards & Serving Layer

> **Mục tiêu Phase này**: Học cách đưa dữ liệu từ Gold/Kimball model ra cho analyst và business bằng **SQL Warehouse**, **SQL queries**, **AI/BI dashboards**, subscriptions và semantic views trên Databricks.

---

## 1. Vì Sao Data Engineer Cần Biết Databricks SQL?

Nếu bạn chỉ dừng ở việc build pipeline mà không biết cách dữ liệu được tiêu thụ, bạn sẽ thiếu một mảnh rất quan trọng:

- bảng nào nên expose cho analyst
- view nào nên giữ làm semantic layer
- warehouse nào đủ cho BI workload
- dashboard nào đang đọc sai grain hoặc sai filter

### 🧭 Luồng Phục Vụ Analytics

```text
Bronze -> Silver -> Gold / Kimball -> SQL Warehouse -> AI/BI Dashboard -> Business Users
```

### 📌 Vai Trò Của Databricks SQL

| Thành phần | Dùng để làm gì |
|:--|:--|
| **SQL Warehouse** | Compute tối ưu cho SQL/BI workloads |
| **SQL Editor / Queries** | Viết và lưu các truy vấn dùng lại |
| **Views / Materialized logic** | Semantic layer cho analyst |
| **AI/BI Dashboards** | Trực quan hóa KPI và chia sẻ cho business |

---

## 2. Serving Layer Khác Gold Tables Ở Điểm Nào?

Gold/Kimball model vẫn là **data model**.  
Serving layer là lớp giúp business dùng an toàn và nhất quán hơn.

### 📌 Mô Hình Khuyến Nghị

```text
sales_learning.gold.fact_sales
sales_learning.gold.dim_customer
sales_learning.gold.dim_product
         ↓
sales_learning.analytics.v_daily_revenue
sales_learning.analytics.v_top_products_30d
sales_learning.analytics.v_customer_segment_kpi
         ↓
AI/BI dashboards
```

### 📌 Không Nên

- Cho analyst query trực tiếp Bronze/Silver
- Mỗi dashboard tự viết lại logic revenue khác nhau
- Dashboard đọc thẳng fact table mà không có view chuẩn hóa

---

## 3. Lab 13.1: Tạo Analytics Schema Và Semantic Views

> Trong phase này, giả sử bạn đã materialize các bảng sạch vào Unity Catalog dưới schema `sales_learning.gold`.

```sql
-- Cell 1: Schema riêng cho serving layer
%sql
CREATE SCHEMA IF NOT EXISTS sales_learning.analytics;
```

```sql
-- Cell 2: Daily revenue view
%sql
CREATE OR REPLACE VIEW sales_learning.analytics.v_daily_revenue AS
SELECT
    d.full_date AS business_date,
    SUM(f.net_amount) AS total_revenue,
    SUM(f.quantity) AS total_units,
    COUNT(DISTINCT f.transaction_id) AS total_orders
FROM sales_learning.gold.fact_sales f
JOIN sales_learning.gold.dim_date d
    ON f.date_key = d.date_key
GROUP BY d.full_date;
```

```sql
-- Cell 3: Top products 30 ngày gần nhất
%sql
CREATE OR REPLACE VIEW sales_learning.analytics.v_top_products_30d AS
SELECT
    p.category,
    p.product_name,
    SUM(f.net_amount) AS revenue_30d,
    SUM(f.quantity) AS units_30d
FROM sales_learning.gold.fact_sales f
JOIN sales_learning.gold.dim_product p
    ON f.product_key = p.product_key
JOIN sales_learning.gold.dim_date d
    ON f.date_key = d.date_key
WHERE d.full_date >= date_sub(CURRENT_DATE(), 30)
GROUP BY p.category, p.product_name;
```

```sql
-- Cell 4: Customer segment KPI
%sql
CREATE OR REPLACE VIEW sales_learning.analytics.v_customer_segment_kpi AS
SELECT
    c.customer_segment,
    c.tier,
    SUM(f.net_amount) AS revenue,
    COUNT(DISTINCT f.transaction_id) AS orders,
    COUNT(DISTINCT f.customer_key) AS customers
FROM sales_learning.gold.fact_sales f
JOIN sales_learning.gold.dim_customer c
    ON f.customer_key = c.customer_key
GROUP BY c.customer_segment, c.tier;
```

---

## 4. Lab 13.2: Chọn SQL Warehouse Đúng

### 📌 Rule Of Thumb

| Nhu cầu | Chọn gì |
|:--|:--|
| Dashboard cho business, latency ổn định | **Serverless SQL Warehouse** nếu workspace hỗ trợ |
| Team nhỏ, budget chặt, không có serverless | Warehouse nhỏ với auto-stop |
| Dev/debug truy vấn | Warehouse cỡ nhỏ, concurrency thấp |

### ✅ Cấu Hình Tối Thiểu Khuyến Nghị

- Auto stop: `10-15 minutes`
- Bật Photon
- Tách warehouse cho `dev` và `prod`
- Đặt tags/cost center nếu workspace hỗ trợ

### 🧪 Kiểm Tra Nhanh

```sql
-- Cell 5: Smoke test warehouse
%sql
SELECT CURRENT_TIMESTAMP() AS warehouse_time, COUNT(*) AS fact_rows
FROM sales_learning.gold.fact_sales;
```

---

## 5. Lab 13.3: Freshness Query Cho Dashboard

```sql
-- Cell 6: View theo dõi freshness dữ liệu
%sql
CREATE OR REPLACE VIEW sales_learning.analytics.v_data_freshness AS
SELECT
    'fact_sales' AS asset_name,
    MAX(pipeline_processed_at) AS last_processed_at,
    TIMESTAMPDIFF(HOUR, MAX(pipeline_processed_at), CURRENT_TIMESTAMP()) AS lag_hours
FROM sales_learning.gold.fact_sales;
```

```sql
-- Cell 7: Truy vấn kiểm tra SLA
%sql
SELECT *,
       CASE
           WHEN lag_hours <= 4 THEN 'healthy'
           WHEN lag_hours <= 8 THEN 'warning'
           ELSE 'breach'
       END AS sla_status
FROM sales_learning.analytics.v_data_freshness;
```

> Query này rất phù hợp để gắn vào dashboard vận hành hoặc một alert/query monitor trong SQL persona.

---

## 6. Lab 13.4: Build AI/BI Dashboard Từ Views

### 🧭 Cách Dựng Dashboard Đúng

1. Tạo dashboard mới trong Databricks SQL / AI/BI.
2. Thêm dataset từ các views:
   - `v_daily_revenue`
   - `v_top_products_30d`
   - `v_customer_segment_kpi`
   - `v_data_freshness`
3. Thêm 4 nhóm tile:
   - KPI cards
   - trend line
   - category breakdown
   - freshness/status panel

### 📊 Layout Khuyến Nghị

```text
┌──────────────────────────────────────────────┐
│ Revenue KPI | Orders KPI | Units KPI | SLA   │
├──────────────────────────────────────────────┤
│ Daily Revenue Trend                          │
├──────────────────────────┬───────────────────┤
│ Top Products             │ Customer Segments │
├──────────────────────────┴───────────────────┤
│ Freshness / Pipeline Status                  │
└──────────────────────────────────────────────┘
```

### 📌 Dashboard Checklist

- Mỗi chart phải đọc từ **semantic view**, không query lại logic khác
- Title dùng ngôn ngữ business, không dùng tên cột kỹ thuật
- Có tile freshness hoặc last refresh timestamp
- Có filter ngày rõ ràng
- Không nhồi quá nhiều chart vào 1 trang

---

## 7. Lab 13.5: Security Cho Serving Layer

### 🔧 Chỉ Expose Analytics Schema Cho Analyst

```sql
-- Cell 8: Analyst chỉ đọc serving layer
%sql
GRANT USE CATALOG ON CATALOG sales_learning TO `analyst_team`;
GRANT USE SCHEMA ON SCHEMA sales_learning.analytics TO `analyst_team`;
GRANT SELECT ON SCHEMA sales_learning.analytics TO `analyst_team`;
```

### 🔧 Dynamic View Cho Role-Based Access

```sql
-- Cell 9: Ví dụ giới hạn phạm vi dữ liệu theo nhóm người dùng
%sql
CREATE OR REPLACE VIEW sales_learning.analytics.v_daily_revenue_secure AS
SELECT *
FROM sales_learning.analytics.v_daily_revenue
WHERE
    CASE
        WHEN is_account_group_member('finance_team') THEN true
        WHEN is_account_group_member('restricted_team') THEN business_date >= date_sub(CURRENT_DATE(), 30)
        ELSE false
    END;
```

> Dynamic views rất hữu ích khi cần kiểm soát dữ liệu hiển thị theo vai trò mà không nhân bản bảng.

---

## 8. Kết Nối Với BI Tools Bên Ngoài

Databricks SQL không bắt buộc thay thế Power BI/Tableau.  
Một pattern thực tế là:

- Databricks làm storage + semantic layer
- Power BI/Tableau làm presentation layer cuối

### 📌 Khi Nào Dùng Dashboard Ngay Trong Databricks?

| Nên dùng ngay trong Databricks | Nên dùng BI tool ngoài |
|:--|:--|
| Team DE/DA cùng làm trên 1 platform | Tổ chức đã chuẩn hóa Power BI/Tableau |
| Cần dashboard vận hành pipeline/cost/data freshness | Cần semantic model doanh nghiệp rộng hơn |
| Muốn tận dụng nhanh AI/BI dashboards | Cần pixel-perfect reporting hoặc governance riêng |

---

## 9. Best Practices Cho Databricks SQL & Dashboards

| # | Best practice | Lý do |
|:--|:--|:--|
| 1 | Dùng view làm semantic layer | Giảm lặp logic giữa các dashboard |
| 2 | Tách warehouse `dev` và `prod` | Tránh analyst ảnh hưởng workload production |
| 3 | Bật auto-stop | Giảm chi phí idle |
| 4 | Theo dõi freshness trong cùng dashboard | Business biết dữ liệu mới tới đâu |
| 5 | Tránh query trực tiếp Bronze/Silver | Giảm sai logic và scan không cần thiết |
| 6 | Governance bằng schema riêng `analytics` | Dễ cấp quyền và review lineage |

---

## 10. Tổng Kết Phase 13

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu vai trò của SQL Warehouse | ⬜ |
| 2 | Tạo semantic views cho serving layer | ⬜ |
| 3 | Viết freshness query cho dashboard | ⬜ |
| 4 | Build AI/BI dashboard từ views chuẩn | ⬜ |
| 5 | Cấp quyền analyst chỉ trên `analytics` schema | ⬜ |
| 6 | Biết khi nào dùng Databricks dashboard vs BI tool ngoài | ⬜ |

---

## 🧪 Quiz Phase 13

1. Tại sao không nên cho dashboard query trực tiếp `fact_sales` với logic tự viết?
2. SQL Warehouse khác cluster notebook ở mục đích gì?
3. Vì sao nên có `v_data_freshness` trong dashboard business?
4. Khi analyst chỉ cần xem dữ liệu đã chuẩn hóa, nên cấp quyền ở schema nào?
5. Dynamic view giúp gì cho serving layer?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. Vì mỗi dashboard có thể tự định nghĩa KPI khác nhau, dẫn tới số liệu lệch nhau và khó governance.
2. SQL Warehouse tối ưu cho workload SQL/BI, concurrency và phục vụ analyst/dashboard; cluster notebook tối ưu cho engineering/dev.
3. Vì dashboard đẹp nhưng dữ liệu cũ vẫn là dashboard sai. Freshness làm rõ độ tin cậy của số liệu.
4. `sales_learning.analytics`, không phải Bronze/Silver.
5. Dynamic view cho phép áp dụng row-level security hoặc logic hiển thị theo vai trò người dùng.

</details>

> ✅ Hoàn thành Phase 13! Tiếp theo: **Phase 14 — Platform Security, Secrets & External Storage** 🔐
