# 🎓 Phase 6 — Unity Catalog & Data Governance

> **Mục tiêu Phase này**: Quản lý quyền truy cập dữ liệu, Data Lineage, và Audit Logs bằng **Unity Catalog** — hệ thống governance tập trung của Databricks.

---

## 1. Unity Catalog Là Gì?

### 🏛️ Ví Dụ Đời Thực

Hãy tưởng tượng **thư viện quốc gia** 📚:
- **Catalog** = Tầng nhà (Tầng 1: Kinh tế, Tầng 2: Khoa học...)
- **Schema** = Kệ sách (Kệ A: Tài chính, Kệ B: Marketing...)
- **Table** = Cuốn sách cụ thể
- **Thủ thư** = Unity Catalog — quản lý ai được mượn sách gì

### 🧩 3-Level Namespace

```
┌─────────────────────────────────────────────────┐
│                  METASTORE                       │
│         (1 per Databricks account region)        │
├─────────────────────────────────────────────────┤
│                                                  │
│  ┌──────────────────────────────────────────┐   │
│  │           CATALOG: sales_prod             │   │  ← "Tầng nhà"
│  ├──────────────────────────────────────────┤   │
│  │                                          │   │
│  │  ┌────────────────┐  ┌───────────────┐   │   │
│  │  │ SCHEMA: bronze │  │ SCHEMA: silver│   │   │  ← "Kệ sách"
│  │  ├────────────────┤  ├───────────────┤   │   │
│  │  │ transactions   │  │ clean_txn     │   │   │
│  │  │ customers      │  │ dim_customer  │   │   │  ← "Cuốn sách"
│  │  │ products       │  │ dim_product   │   │   │
│  │  └────────────────┘  └───────────────┘   │   │
│  │                                          │   │
│  │  ┌────────────────┐                      │   │
│  │  │ SCHEMA: gold   │                      │   │
│  │  ├────────────────┤                      │   │
│  │  │ daily_revenue  │                      │   │
│  │  │ customer_360   │                      │   │
│  │  └────────────────┘                      │   │
│  └──────────────────────────────────────────┘   │
│                                                  │
└─────────────────────────────────────────────────┘
```

### 📌 Trước vs Sau Unity Catalog

| Trước (Legacy) | Sau (Unity Catalog) |
|:--|:--|
| `default.my_table` (2 levels) | `catalog.schema.table` (3 levels) |
| Quyền quản riêng từng workspace | Quyền tập trung 1 nơi |
| Không có lineage | Lineage tự động |
| Không audit | Audit logs đầy đủ |

---

## 2. Tạo Catalog & Schema

### 🔧 Lab 6.1: Tạo 3-Level Namespace

```sql
-- Cell 1: Tạo Catalog
%sql
CREATE CATALOG IF NOT EXISTS sales_learning;
USE CATALOG sales_learning;
```

```sql
-- Cell 2: Tạo Schemas cho Medallion Architecture
%sql
CREATE SCHEMA IF NOT EXISTS sales_learning.bronze;
CREATE SCHEMA IF NOT EXISTS sales_learning.silver;
CREATE SCHEMA IF NOT EXISTS sales_learning.gold;

-- Xem cấu trúc
SHOW SCHEMAS IN sales_learning;
```

```sql
-- Cell 3: Tạo table trong namespace mới
%sql
USE CATALOG sales_learning;
USE SCHEMA bronze;

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id STRING,
    transaction_date DATE,
    customer_id INT,
    product_id INT,
    store_id INT,
    quantity INT,
    unit_price DOUBLE,
    discount_pct DOUBLE,
    _source_file STRING,
    _ingested_at TIMESTAMP
)
USING DELTA;
```

```sql
-- Cell 4: Truy vấn bằng Full Qualified Name
%sql
-- 3 cách truy vấn cùng 1 bảng:

-- Cách 1: Full path
SELECT * FROM sales_learning.bronze.transactions;

-- Cách 2: Sau khi USE CATALOG + USE SCHEMA
USE CATALOG sales_learning;
USE SCHEMA bronze;
SELECT * FROM transactions;

-- Cách 3: Chỉ cần USE CATALOG
USE CATALOG sales_learning;
SELECT * FROM bronze.transactions;
```

---

## 3. Quản Lý Quyền Truy Cập (GRANT/REVOKE)

### 📖 Mô Hình Quyền

```
METASTORE (root)
├── CATALOG (CREATE CATALOG, USE CATALOG)
│   ├── SCHEMA (CREATE SCHEMA, USE SCHEMA)
│   │   ├── TABLE (SELECT, MODIFY, CREATE TABLE)
│   │   ├── VIEW (SELECT, CREATE VIEW)
│   │   └── FUNCTION (EXECUTE, CREATE FUNCTION)
│   └── VOLUME (READ VOLUME, WRITE VOLUME)
```

### 🔧 Lab 6.2: GRANT & REVOKE

```sql
-- Cell 5: Cấp quyền đọc cho team analyst
%sql
-- Analyst chỉ được ĐỌC gold tables
GRANT USE CATALOG ON CATALOG sales_learning TO `analyst_team`;
GRANT USE SCHEMA ON SCHEMA sales_learning.gold TO `analyst_team`;
GRANT SELECT ON SCHEMA sales_learning.gold TO `analyst_team`;

-- Lưu ý:
-- SELECT ON SCHEMA sẽ áp dụng cho các object hiện tại và object tạo mới trong schema đó.
```

```sql
-- Cell 5.1: (Khuyến nghị) Thu hồi quyền cũ để test rõ ràng
%sql
-- Đảm bảo analyst KHÔNG có quyền ở Bronze/Silver
REVOKE ALL PRIVILEGES ON SCHEMA sales_learning.bronze FROM `analyst_team`;
REVOKE ALL PRIVILEGES ON SCHEMA sales_learning.silver FROM `analyst_team`;
```

```sql
-- Cell 6: Cấp quyền cho Data Engineer
%sql
-- DE được đọc/ghi tất cả schemas
GRANT USE CATALOG ON CATALOG sales_learning TO `de_team`;
GRANT USE SCHEMA ON SCHEMA sales_learning.bronze TO `de_team`;
GRANT USE SCHEMA ON SCHEMA sales_learning.silver TO `de_team`;
GRANT USE SCHEMA ON SCHEMA sales_learning.gold TO `de_team`;
GRANT ALL PRIVILEGES ON SCHEMA sales_learning.bronze TO `de_team`;
GRANT ALL PRIVILEGES ON SCHEMA sales_learning.silver TO `de_team`;
GRANT ALL PRIVILEGES ON SCHEMA sales_learning.gold TO `de_team`;
```

```sql
-- Cell 7: Thu hồi quyền
%sql
REVOKE SELECT ON SCHEMA sales_learning.bronze FROM `analyst_team`;
```

```sql
-- Cell 8: Xem quyền hiện tại
%sql
SHOW GRANTS ON SCHEMA sales_learning.gold;
SHOW GRANTS ON TABLE sales_learning.gold.daily_revenue;
```

### ✅ Lab 6.2B: Cách test đã cấp quyền thành công

#### Bước 1: Kiểm tra grant từ tài khoản admin/de
```sql
%sql
-- Kiểm tra quyền của chính group analyst_team trên schema Gold
SHOW GRANTS `analyst_team` ON SCHEMA sales_learning.gold;

-- Kiểm tra quyền ở Bronze (kỳ vọng: không có SELECT)
SHOW GRANTS `analyst_team` ON SCHEMA sales_learning.bronze;
```

#### Bước 2: Chuẩn bị user test thuộc group `analyst_team`
- Vào **Account Console** (không phải workspace UI).
- Thêm user ví dụ `analyst1@company.com` vào group `analyst_team`.
- Đăng nhập workspace bằng user này (hoặc mở trình duyệt ẩn danh).

#### Bước 3: Test dương tính (được phép)
Chạy bằng user `analyst1@company.com`:

```sql
%sql
USE CATALOG sales_learning;
USE SCHEMA gold;

SHOW TABLES;
SELECT * FROM sales_learning.gold.daily_revenue LIMIT 10;
```

Kỳ vọng:
- Chạy thành công.
- Đọc được bảng Gold.

#### Bước 4: Test âm tính (không được phép)
Vẫn bằng user analyst:

```sql
%sql
-- Không được vào Bronze
SELECT * FROM sales_learning.bronze.transactions LIMIT 10;
```

```sql
%sql
-- Không được ghi dữ liệu vào Gold
DELETE FROM sales_learning.gold.daily_revenue
WHERE 1 = 0;
```

Kỳ vọng:
- Báo lỗi thiếu quyền (`PERMISSION_DENIED` hoặc tương đương).

#### Bước 5: Test từ góc nhìn nhóm analyst_team "dùng như thế nào"
Với analyst, workflow chuẩn chỉ nên là:
```sql
%sql
USE CATALOG sales_learning;
USE SCHEMA gold;

-- Query phục vụ dashboard
SELECT * 
FROM sales_learning.gold.daily_revenue
LIMIT 20;
```

Tóm tắt:
- Analyst chỉ cần `USE CATALOG` + `USE SCHEMA` + `SELECT`.
- Analyst không có quyền tạo/sửa/xóa bảng.

### 📌 Bảng Quyền Phổ Biến

| Quyền | Áp dụng cho | Cho phép |
|:--|:--|:--|
| `USE CATALOG` | Catalog | "Mở cửa" catalog |
| `USE SCHEMA` | Schema | "Vào phòng" schema |
| `SELECT` | Table/View | Đọc dữ liệu |
| `MODIFY` | Table | INSERT, UPDATE, DELETE |
| `CREATE TABLE` | Schema | Tạo bảng mới |
| `ALL PRIVILEGES` | Any | Tất cả quyền |
| `OWNERSHIP` | Any | Quyền chủ sở hữu tuyệt đối |

### 💡 Best Practice Quyền — Principle of Least Privilege

| Role | Bronze | Silver | Gold |
|:--|:--|:--|:--|
| **Data Engineer** | READ + WRITE | READ + WRITE | READ + WRITE |
| **Analyst** | ❌ Không | ❌ Không | READ only |
| **Data Scientist** | ❌ Không | READ only | READ only |
| **Manager/BI** | ❌ Không | ❌ Không | READ only |

---

## 4. Data Lineage — Dữ Liệu Đến Từ Đâu?

### 📖 Lineage Là Gì?

**Data Lineage** = Bản đồ cho thấy dữ liệu **đi từ đâu → qua đâu → đến đâu**.

```
┌───────────┐     ┌───────────┐     ┌───────────────┐     ┌───────────┐
│ CSV Files │────→│  Bronze   │────→│    Silver      │────→│   Gold    │
│ (Source)  │     │ raw_txn   │     │ clean_txn      │     │ revenue   │
└───────────┘     └───────────┘     └───────────────┘     └───────────┘
                                            │
                                    ┌───────▼───────┐
                                    │   Silver      │
                                    │ dim_customer  │
                                    └───────────────┘
```

### 🔧 Lab 6.3: Xem Lineage

**Qua UI**: 
1. Vào **Catalog** → Chọn table (ví dụ `gold.daily_revenue`)
2. Tab **Lineage** → Thấy upstream và downstream tables

**Qua SQL**:
```sql
-- Cell 9: Tạo bảng có lineage rõ ràng
%sql
CREATE OR REPLACE TABLE sales_learning.gold.top_products AS
SELECT 
    product_id,
    SUM(net_amount) AS total_revenue
FROM sales_learning.silver.clean_transactions
GROUP BY product_id
ORDER BY total_revenue DESC
LIMIT 10;

-- Giờ vào Catalog > gold.top_products > Lineage 
-- → sẽ thấy nó phụ thuộc silver.clean_transactions
```

### 💡 Ứng Dụng Thực Tế Lineage

| Tình huống | Lineage giúp gì |
|:--|:--|
| **"Số revenue sai!"** | Trace ngược: Gold → Silver → Bronze → Source file → tìm lỗi ở đâu |
| **"Muốn đổi schema Bronze"** | Xem downstream: Bronze → ảnh hưởng Silver nào → Gold nào |
| **"Ai dùng table này?"** | Xem downstream consumers |
| **"Data freshness"** | Xem khi nào upstream table cập nhật lần cuối |

---

## 5. Volumes — Quản Lý Non-Tabular Data

### 📖 Volumes Là Gì?

**Volumes** = Nơi lưu trữ **files** (CSV, JSON, images, ML models...) trong Unity Catalog với quyền quản lý.

```sql
-- Cell 10: Tạo Volume
%sql
CREATE VOLUME IF NOT EXISTS sales_learning.bronze.raw_files;

-- Upload files vào Volume
-- Path: /Volumes/sales_learning/bronze/raw_files/
```

```python
# Cell 11: Sử dụng Volume path
# Đọc file từ Volume
df = spark.read.csv("/Volumes/sales_learning/bronze/raw_files/sales.csv", 
                     header=True, inferSchema=True)

# Ghi file vào Volume
df.write.mode("overwrite").parquet("/Volumes/sales_learning/bronze/raw_files/sales_parquet/")
```

### 📌 Managed vs External Volume

| Loại | Storage | Khi DROP VOLUME |
|:--|:--|:--|
| **Managed** | Databricks quản lý | Data bị xóa theo |
| **External** | Bạn chỉ định path (S3, ADLS) | Chỉ mất metadata, data còn |

---

## 6. Tags & Comments — Tài Liệu Hóa

### 🔧 Lab 6.4: Thêm Tags và Comments

```sql
-- Cell 12: Thêm Comment cho table
%sql
COMMENT ON TABLE sales_learning.gold.daily_revenue IS 
    'Doanh thu hàng ngày, aggregate từ silver.clean_transactions. Refresh: daily 6AM UTC.';

COMMENT ON COLUMN sales_learning.gold.daily_revenue.total_net_revenue IS 
    'Tổng doanh thu sau giảm giá (VND). Formula: SUM(quantity * unit_price * (1 - discount_pct))';
```

```sql
-- Cell 13: Thêm Tags
%sql
ALTER TABLE sales_learning.gold.daily_revenue 
    SET TAGS ('domain' = 'finance', 'pii' = 'false', 'refresh' = 'daily');

ALTER SCHEMA sales_learning.gold 
    SET TAGS ('layer' = 'gold', 'team' = 'data-engineering');
```

---

## 7. Tổng Kết Phase 6

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu 3-level namespace (Catalog.Schema.Table) | ⬜ |
| 2 | Tạo Catalog và Schema | ⬜ |
| 3 | GRANT / REVOKE permissions | ⬜ |
| 4 | Hiểu Data Lineage và cách xem | ⬜ |
| 5 | Dùng Volumes cho non-tabular data | ⬜ |
| 6 | Thêm Comments và Tags | ⬜ |
| 7 | Hiểu Principle of Least Privilege | ⬜ |

---

## 🧪 Quiz Phase 6

1. **3-level namespace** trong Unity Catalog là gì? So sánh với Hive Metastore.
2. Bạn muốn team Analyst chỉ đọc Gold tables. Viết SQL GRANT.
3. **Data Lineage** giúp gì khi dashboad hiển thị sai số liệu?
4. **Managed Volume** khác **External Volume** thế nào?
5. Tại sao cần **Principle of Least Privilege**?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. `catalog.schema.table` (3 levels). Hive Metastore chỉ có `database.table` (2 levels). Unity Catalog cho phép quản lý nhiều catalogs (dev, staging, prod) trong cùng 1 workspace.

2. ```sql
GRANT USE CATALOG ON CATALOG sales_prod TO `analyst_team`;
GRANT USE SCHEMA ON SCHEMA sales_prod.gold TO `analyst_team`;
GRANT SELECT ON SCHEMA sales_prod.gold TO `analyst_team`;
```

3. Lineage cho phép **trace ngược** từ dashboard → Gold table → Silver table → Bronze table → Source file. Tìm ra LỖI xảy ra ở tầng nào.

4. **Managed**: Databricks quản lý storage → DROP VOLUME = mất data. **External**: Bạn chỉ định storage path → DROP VOLUME = chỉ mất metadata, data files vẫn còn.

5. Mỗi người/team chỉ có quyền **tối thiểu** cần thiết → giảm rủi ro xóa nhầm, sửa nhầm, rò rỉ dữ liệu nhạy cảm.

</details>

> ✅ Hoàn thành Phase 6! Tiếp theo: **Phase 7 — Performance & Production** 🚀
