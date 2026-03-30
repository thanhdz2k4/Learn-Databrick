# 🎓 Phase 1 — Databricks Workspace & Lakehouse Fundamentals

> **Mục tiêu Phase này**: Tạo cluster đầu tiên, viết notebook đầu tiên, tạo Delta Table đầu tiên. Làm quen với "nhà" của bạn trên Databricks.

---

## 1. Hiểu Về Cluster — "Đội Công Nhân" Của Bạn

### 🏗️ Cluster Là Gì?

**Cluster** = một nhóm máy tính (VMs) làm việc cùng nhau để chạy Spark.

```
                    ┌─────────────┐
                    │   DRIVER    │  ← "Đội trưởng"
                    │  (1 node)   │     Nhận lệnh, phân công, tổng hợp
                    └──────┬──────┘
                           │
              ┌────────────┼────────────┐
              │            │            │
        ┌─────▼────┐ ┌────▼─────┐ ┌────▼─────┐
        │ WORKER 1 │ │ WORKER 2 │ │ WORKER 3 │  ← "Công nhân"
        │          │ │          │ │          │     Xử lý data song song
        └──────────┘ └──────────┘ └──────────┘
```

### 📋 Các Loại Cluster

| Loại | Mô tả | Khi nào dùng |
|:--|:--|:--|
| **All-Purpose** | Cluster chia sẻ, nhiều người dùng | Phát triển, ad-hoc analysis |
| **Job Cluster** | Cluster tạo riêng cho 1 job, xong tự xóa | Production pipeline |
| **SQL Warehouse** | Cluster tối ưu cho SQL queries | BI/Reporting, SQL Editor |

### 🔧 Lab 1.1: Tạo Cluster Đầu Tiên

**Bước 1**: Menu trái → **Compute** → **Create Cluster**

**Bước 2**: Điền thông tin:

| Setting | Giá trị | Giải thích |
|:--|:--|:--|
| **Cluster Name** | `learning-cluster` | Đặt tên dễ nhận biết |
| **Cluster Mode** | Single Node | Đủ cho học tập, tiết kiệm chi phí |
| **Databricks Runtime** | `15.4 LTS` (hoặc mới nhất LTS) | LTS = Long Term Support, ổn định |
| **Node Type** | Nhỏ nhất có sẵn | Tiết kiệm chi phí |
| **Auto Termination** | 30 minutes | Tự tắt khi không dùng → tiết kiệm tiền |

> ⚠️ **Community Edition**: Cluster tự tạo, bạn chỉ cần nhấn **Create Cluster** và chờ.

**Bước 3**: Nhấn **Create Cluster** → Chờ 3-5 phút

**Bước 4**: Khi thấy trạng thái **Running** (🟢) → Cluster sẵn sàng!

### 💡 Mẹo Quan Trọng

| Mẹo | Chi tiết |
|:--|:--|
| **Luôn bật Auto Termination** | Tránh quên tắt cluster → bị charge tiền |
| **Dùng LTS Runtime** | Ổn định hơn, ít bug hơn |
| **Single Node cho học** | Tiết kiệm, đủ xài |
| **Multi-node cho production** | Cần xử lý song song |

---

## 2. Notebook — "Sổ Ghi Chép Thông Minh"

### 📓 Notebook Là Gì?

Notebook = Nơi bạn **viết code + chạy ngay + xem kết quả** ngay trên browser.

Hỗ trợ nhiều ngôn ngữ trong cùng 1 notebook:
- **Python** (PySpark)
- **SQL** (Spark SQL)
- **Scala**
- **R**

### 🔧 Lab 1.2: Tạo Notebook Đầu Tiên

**Bước 1**: Menu trái → **Workspace** → **Users** → Click vào tên bạn → **Create** → **Notebook**

**Bước 2**: Đặt tên: `01-getting-started`

**Bước 3**: Chọn Default Language: **Python**

**Bước 4**: Attach cluster: Chọn `learning-cluster`

### 🔧 Lab 1.3: Chạy Code Đầu Tiên

Gõ vào cell đầu tiên và nhấn **Shift + Enter** hoặc **Ctrl + Enter**:

```python
# Cell 1: Hello World
print("Xin chào Databricks! 🎉")
print(f"Spark Version: {spark.version}")
```

**Kết quả mong đợi:**
```
Xin chào Databricks! 🎉
Spark Version: 3.5.0
```

### 🔄 Chuyển Ngôn Ngữ Trong Cùng 1 Notebook

Bạn có thể dùng **magic command** ở đầu cell:

```sql
-- Cell 2: Chạy SQL trong notebook Python
%sql
SELECT 'Hello from SQL!' AS greeting, current_timestamp() AS now
```

```python
# Cell 3: Trở lại Python
%python
print("Trở lại Python!")
```

```md
<!-- Cell 4: Viết Markdown mô tả -->
%md
## 📝 Ghi Chú
Đây là notebook đầu tiên của tôi trên Databricks.
- [x] Đã tạo cluster
- [x] Đã chạy Python
- [x] Đã chạy SQL
```

### 📌 Phím Tắt Quan Trọng

| Phím tắt | Tác dụng |
|:--|:--|
| `Shift + Enter` | Chạy cell hiện tại → nhảy cell tiếp |
| `Ctrl + Enter` | Chạy cell hiện tại → ở yên |
| `Ctrl + Alt + P` | Chạy tất cả cells ở trên cell hiện tại |
| `Ctrl + Shift + -` | Tách cell tại vị trí cursor |
| `B` | Thêm cell mới bên dưới |
| `A` | Thêm cell mới bên trên |
| `DD` | Xóa cell (nhấn D hai lần) |

---

## 3. DBFS — Hệ Thống File Của Databricks

### 📂 DBFS Là Gì?

**DBFS** (Databricks File System) = Lớp trừu tượng hóa file system, cho phép bạn truy cập storage bằng đường dẫn đơn giản.

```
Đường dẫn thật (Cloud):     s3://my-bucket/data/file.csv
                              ↕ (DBFS mapping)
Đường dẫn DBFS:             /mnt/data/file.csv
                              hoặc
                             dbfs:/mnt/data/file.csv
```

### 🔧 Lab 1.4: Khám Phá DBFS

```python
# Cell 5: Xem nội dung DBFS root
display(dbutils.fs.ls("/"))
```

```python
# Cell 6: Xem sample datasets có sẵn
display(dbutils.fs.ls("/databricks-datasets/"))
```

```python
# Cell 7: Xem chi tiết 1 dataset
display(dbutils.fs.ls("/databricks-datasets/airlines/"))
```

### 📌 Các Lệnh dbutils.fs Cần Biết

| Lệnh | Chức năng | Ví dụ |
|:--|:--|:--|
| `dbutils.fs.ls(path)` | Liệt kê files/folders | `dbutils.fs.ls("/")` |
| `dbutils.fs.head(path)` | Xem vài dòng đầu file | `dbutils.fs.head("/databricks-datasets/README.md")` |
| `dbutils.fs.cp(src, dst)` | Copy file | `dbutils.fs.cp("/src/a.csv", "/dst/a.csv")` |
| `dbutils.fs.mv(src, dst)` | Di chuyển file | `dbutils.fs.mv("/old/a.csv", "/new/a.csv")` |
| `dbutils.fs.rm(path, True)` | Xóa file/folder | `dbutils.fs.rm("/tmp/test", True)` |
| `dbutils.fs.mkdirs(path)` | Tạo thư mục | `dbutils.fs.mkdirs("/tmp/my-project")` |

---

## 4. Tạo Delta Table Đầu Tiên

### 🔧 Lab 1.5: Từ CSV → DataFrame → Delta Table

**Bước 1: Đọc dữ liệu mẫu**

```python
# Cell 8: Đọc CSV từ Databricks Datasets
df = (spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/databricks-datasets/retail-org/customers/customers.csv")
)

# Xem 5 dòng đầu
display(df.limit(5))
```

**Bước 2: Khám phá dữ liệu**

```python
# Cell 9: Xem schema (cấu trúc cột)
df.printSchema()
```

```python
# Cell 10: Đếm số dòng
print(f"Tổng số dòng: {df.count():,}")
```

```python
# Cell 11: Mô tả thống kê
display(df.describe())
```

**Bước 3: Ghi thành Delta Table**

```python
# Cell 12: Ghi DataFrame thành Delta Table
(df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("default.customers_bronze")
)

print("✅ Đã tạo Delta Table: default.customers_bronze")
```

**Bước 4: Truy vấn bằng SQL**

```sql
-- Cell 13: Truy vấn Delta Table vừa tạo
%sql
SELECT * FROM default.customers_bronze LIMIT 10
```

```sql
-- Cell 14: Đếm số khách hàng theo thành phố
%sql
SELECT 
    customer_city,
    COUNT(*) AS total_customers
FROM default.customers_bronze
GROUP BY customer_city
ORDER BY total_customers DESC
LIMIT 10
```

### 🔍 Kiểm Tra Delta Table

```sql
-- Cell 15: Xem chi tiết Delta Table
%sql
DESCRIBE EXTENDED default.customers_bronze
```

```sql
-- Cell 16: Xem lịch sử thay đổi (Time Travel!)
%sql
DESCRIBE HISTORY default.customers_bronze
```

---

## 5. Hiểu DataFrame vs Table vs View

### 📊 So Sánh

| Khái niệm | Tồn tại ở đâu | Khi nào mất | Giống gì |
|:--|:--|:--|:--|
| **DataFrame** | Trong bộ nhớ (RAM) | Khi cluster tắt | Biến tạm trong code |
| **Temp View** | Trong session Spark | Khi notebook detach | Bảng tạm trên bảng trắng |
| **Table (Managed)** | Lưu trên storage (Delta) | Khi DROP TABLE | Bảng chính thức trong DB |
| **Table (External)** | Metadata trỏ đến file ngoài | Khi DROP → chỉ mất metadata | Bookmark trỏ đến tài liệu |

### 🔧 Lab 1.6: Thực Hành Tạo View & Table

```python
# Cell 17: Tạo DataFrame
df_filtered = df.filter("customer_city = 'New York'")

# Tạo Temp View
df_filtered.createOrReplaceTempView("ny_customers_view")
```

```sql
-- Cell 18: Query từ Temp View
%sql
SELECT * FROM ny_customers_view LIMIT 5
```

```sql
-- Cell 19: Tạo Managed Table từ query
%sql
CREATE OR REPLACE TABLE default.ny_customers AS
SELECT * FROM ny_customers_view
```

```sql
-- Cell 20: So sánh Managed Table vs Temp View
%sql
-- Cái này LUÔN tồn tại (kể cả restart cluster)
SELECT COUNT(*) AS managed_table_count FROM default.ny_customers;

-- Cái này CHỈ tồn tại trong session hiện tại
-- (nếu restart cluster thì sẽ lỗi "Table not found")
-- SELECT COUNT(*) AS view_count FROM ny_customers_view;
```

---

## 6. Tổ Chức Workspace — Best Practices

### 📁 Cấu Trúc Thư Mục Khuyến Nghị

```
Workspace/
├── Users/
│   └── your-email/
│       ├── 📁 learning/              ← Thư mục học tập
│       │   ├── 📓 01-getting-started
│       │   ├── 📓 02-data-ingestion
│       │   └── ...
│       ├── 📁 projects/              ← Dự án thực tế
│       │   ├── 📁 sales-pipeline/
│       │   └── 📁 customer-360/
│       └── 📁 shared/                ← Notebooks chia sẻ team
```

### 🔧 Lab 1.7: Tổ Chức Workspace

```python
# Cell 21: Tạo cấu trúc thư mục trên DBFS
dbutils.fs.mkdirs("/mnt/learning/bronze")
dbutils.fs.mkdirs("/mnt/learning/silver")
dbutils.fs.mkdirs("/mnt/learning/gold")

print("✅ Đã tạo cấu trúc Medallion trên DBFS:")
display(dbutils.fs.ls("/mnt/learning/"))
```

---

## 7. Widgets — Tạo Tham Số Cho Notebook

### 📌 Widgets Là Gì?

Widgets cho phép bạn tạo **dropdown, text input, date picker** ngay trên notebook — biến notebook thành "ứng dụng mini".

### 🔧 Lab 1.8: Tạo Widgets

```python
# Cell 22: Tạo dropdown widget
dbutils.widgets.dropdown("environment", "dev", ["dev", "staging", "prod"], "Chọn Environment")
dbutils.widgets.text("start_date", "2024-01-01", "Ngày bắt đầu")
```

```python
# Cell 23: Sử dụng widget value
env = dbutils.widgets.get("environment")
start = dbutils.widgets.get("start_date")

print(f"Environment: {env}")
print(f"Start Date: {start}")

# Dùng trong logic
if env == "prod":
    print("⚠️ CẢNH BÁO: Đang ở Production!")
else:
    print(f"✅ Đang ở {env} — an toàn để thử nghiệm")
```

```python
# Cell 24: Xóa widgets (khi không cần nữa)
# dbutils.widgets.removeAll()
```

---

## 8. Tổng Kết Phase 1

### ✅ Checklist — Bạn Đã Biết

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Tạo và quản lý Cluster | ⬜ |
| 2 | Tạo Notebook, chạy code Python & SQL | ⬜ |
| 3 | Dùng magic commands (%sql, %md, %python) | ⬜ |
| 4 | Dùng dbutils.fs để quản lý files trên DBFS | ⬜ |
| 5 | Đọc CSV → DataFrame → Delta Table | ⬜ |
| 6 | Phân biệt DataFrame vs Temp View vs Table | ⬜ |
| 7 | Truy vấn Delta Table bằng SQL | ⬜ |
| 8 | Xem History (DESCRIBE HISTORY) | ⬜ |
| 9 | Dùng Widgets để tạo tham số | ⬜ |

---

## 🧪 Quiz Phase 1

1. **All-Purpose Cluster** khác **Job Cluster** ở điểm nào?
2. Bạn muốn chạy SQL trong notebook Python. Bạn viết gì ở đầu cell?
3. **Managed Table** khác **External Table** ra sao? Khi DROP, data bị mất trong trường hợp nào?
4. Bạn có Delta Table `sales`. Làm sao để xem lịch sử thay đổi của nó?
5. `dbutils.fs.ls("/")` trả về gì?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **All-Purpose**: Chạy liên tục, nhiều người dùng cùng lúc, dùng cho phát triển. **Job Cluster**: Tạo riêng cho 1 job, xong thì tự xóa, dùng cho production, tiết kiệm chi phí.

2. Gõ `%sql` ở dòng đầu tiên của cell.

3. **Managed Table**: Databricks quản lý cả metadata VÀ data files. DROP TABLE → mất cả metadata lẫn data. **External Table**: Databricks chỉ quản lý metadata, data ở bên ngoài. DROP TABLE → chỉ mất metadata, data files vẫn còn.

4. `DESCRIBE HISTORY sales` hoặc `DESCRIBE HISTORY default.sales`.

5. Trả về danh sách files và folders trong thư mục root của DBFS (FileInfo objects với name, path, size).

</details>

> ✅ Hoàn thành Phase 1! Tiếp theo: **Phase 2 — Data Ingestion** 🚀
