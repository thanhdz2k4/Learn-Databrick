# 🎓 Phase 2 — Data Ingestion: Đưa Dữ Liệu Vào Databricks

> **Mục tiêu Phase này**: Học cách đưa dữ liệu từ bên ngoài vào Databricks bằng nhiều phương pháp: Upload thủ công, COPY INTO, và **Auto Loader** — vũ khí chính của Data Engineer.

---

## 1. Tổng Quan Các Phương Pháp Ingestion

### 🚚 Ví Dụ Nhà Bếp

| Phương pháp | Nhà Bếp | Data Engineering |
|:--|:--|:--|
| **Upload UI** | Mang tay vào bếp | Upload file qua giao diện web |
| **COPY INTO** | Nhân viên kho lấy hàng theo đơn | Load batch files từ cloud storage |
| **Auto Loader** | Băng chuyền tự động phát hiện hàng mới | Streaming ingestion, tự detect file mới |
| **Kafka/Event Hub** | Đường ống dẫn trực tiếp từ trang trại | Real-time streaming |

### 📊 So Sánh Chi Tiết

| Tiêu chí | Upload UI | COPY INTO | Auto Loader | Streaming |
|:--|:--|:--|:--|:--|
| **Tần suất** | Thỉnh thoảng | Batch (giờ/ngày) | Near real-time | Real-time |
| **Tự động** | ❌ Thủ công | 🟡 Cần lên lịch | ✅ Tự động | ✅ Tự động |
| **Khối lượng** | Nhỏ (< 2GB) | Vừa đến Lớn | Lớn | Rất Lớn |
| **Idempotent** | N/A | ✅ Có | ✅ Có | 🟡 Tùy config |
| **Dùng khi** | Dev/test | Batch pipeline | **Production DE** | IoT, logs |
| **Độ khó** | ⭐ | ⭐⭐ | ⭐⭐⭐ | ⭐⭐⭐⭐ |

---

## 2. Phương Pháp 1: Upload Qua UI

### 🔧 Lab 2.1: Upload CSV Qua Giao Diện

**Bước 1**: Chuẩn bị file CSV trên máy local

Tạo file `sales_sample.csv`:
```csv
transaction_id,transaction_date,customer_id,product_id,store_id,quantity,unit_price,discount_pct
TXN-001,2024-01-15,1001,501,10,3,29.99,0.1
TXN-002,2024-01-15,1002,502,10,1,49.99,0.0
TXN-003,2024-01-16,1001,503,11,2,19.99,0.05
TXN-004,2024-01-16,1003,501,12,5,29.99,0.15
TXN-005,2024-01-17,1004,504,10,1,99.99,0.0
TXN-006,2024-01-17,1002,501,11,2,29.99,0.1
TXN-007,2024-01-18,1005,505,12,4,14.99,0.0
TXN-008,2024-01-18,1001,502,10,1,49.99,0.2
TXN-009,2024-01-19,1003,506,11,3,39.99,0.05
TXN-010,2024-01-19,1006,501,10,2,29.99,0.0
```

**Bước 2**: Trong Databricks:
1. Vào **Catalog** (menu trái) → Chọn Catalog → Chọn Schema
2. Nhấn **Create Table** → **Upload File**
3. Kéo file CSV vào → Preview → **Create Table**

**Hoặc** upload vào Unity Catalog Volume (khuyến nghị):
1. Vào **Catalog** → `learn` → `de` → `landing` (Volume)
2. Upload file vào đường dẫn: `/Volumes/learn/de/landing/sales_sample.csv`

```python
# Sau khi upload, đọc file
df = (spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/learn/de/landing/sales_sample.csv")
)
display(df)
```

---

## 3. Phương Pháp 2: COPY INTO — Batch Loading

### 📖 COPY INTO Là Gì?

`COPY INTO` = Lệnh SQL **idempotent** để load files từ cloud storage vào Delta Table.

**Idempotent** nghĩa là: Chạy lại 100 lần vẫn cho kết quả giống nhau — file đã load rồi sẽ **KHÔNG** load lại.

### 🧩 Cú Pháp

```sql
COPY INTO target_table
FROM source_location
FILEFORMAT = format
FORMAT_OPTIONS ('key' = 'value')
COPY_OPTIONS ('key' = 'value')
```

### 🔧 Lab 2.2: Dùng COPY INTO

**Bước 1**: Tạo Delta Table đích (trống)

```sql
%sql
-- Tạo bảng đích với schema cụ thể
CREATE CATALOG IF NOT EXISTS learn;
CREATE SCHEMA IF NOT EXISTS learn.de;

CREATE TABLE IF NOT EXISTS learn.de.sales_bronze (
    transaction_id STRING,
    transaction_date DATE,
    customer_id INT,
    product_id INT,
    store_id INT,
    quantity INT,
    unit_price DOUBLE,
    discount_pct DOUBLE,
    _source_file STRING,          -- Metadata: file nào
    _ingested_at TIMESTAMP        -- Metadata: ingest lúc nào
)
USING DELTA;
```

**Bước 2**: Load dữ liệu bằng COPY INTO

```sql
%sql
COPY INTO learn.de.sales_bronze
FROM '/Volumes/learn/de/landing/sales_sample.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true',
    'dateFormat' = 'yyyy-MM-dd'
)
COPY_OPTIONS (
    'mergeSchema' = 'true'
);
```

**Bước 3**: Kiểm tra kết quả

```sql
%sql
SELECT COUNT(*) AS total_rows FROM learn.de.sales_bronze;

-- Lại chạy COPY INTO lần nữa → sẽ KHÔNG duplicate!
```

### 💡 Các FORMAT_OPTIONS Quan Trọng

| Option | Mô tả | Ví dụ |
|:--|:--|:--|
| `header` | File có dòng header không | `'true'` |
| `inferSchema` | Tự suy ra kiểu dữ liệu | `'true'` |
| `delimiter` | Ký tự phân cách | `','` hoặc `'\t'` |
| `dateFormat` | Format ngày | `'yyyy-MM-dd'` |
| `multiLine` | JSON nhiều dòng | `'true'` |
| `encoding` | Encoding file | `'UTF-8'` |

### 💡 Các COPY_OPTIONS Quan Trọng

| Option | Mô tả | Ví dụ |
|:--|:--|:--|
| `mergeSchema` | Tự thêm cột mới nếu file có thêm cột | `'true'` |
| `force` | Bắt buộc load lại (bỏ idempotent) | `'true'` |

---

## 4. Phương Pháp 3: Auto Loader — "Vũ Khí Chính" ⭐

### 📖 Auto Loader Là Gì?

Auto Loader = Cơ chế **streaming ingestion** của Databricks:
- Tự **phát hiện file mới** trong folder (dùng cloud event notifications)
- Tự **ingest** file mới → Delta Table
- **KHÔNG** load lại file cũ (built-in checkpoint)
- Hỗ trợ: CSV, JSON, Parquet, Avro, ORC, Text, Binary

### 🆚 COPY INTO vs Auto Loader

| Tiêu chí | COPY INTO | Auto Loader |
|:--|:--|:--|
| **Phát hiện file mới** | Scan toàn bộ folder | Cloud event notifications (nhanh hơn) |
| **Performance với nhiều files** | Chậm dần khi files tăng | Ổn định dù triệu files |
| **Schema evolution** | Hạn chế | Tự động rescue, evolve |
| **Checkpoint** | Dựa vào file list | Built-in checkpoint |
| **Khi nào dùng** | < 10K files, batch | **> 10K files, near real-time** |
| **Khuyến nghị** | Dev/test, batch | **Production** ⭐ |

### 🔧 Lab 2.3: Dùng Auto Loader (PySpark)

> **Quan trọng**: Nếu workspace bật Unity Catalog và tắt Public DBFS root, không dùng đường dẫn `/mnt/...`.
> Hãy dùng Unity Catalog Volumes như dưới đây.

```sql
%sql
CREATE CATALOG IF NOT EXISTS learn;
CREATE SCHEMA IF NOT EXISTS learn.de;

CREATE VOLUME IF NOT EXISTS learn.de.landing;
CREATE VOLUME IF NOT EXISTS learn.de.checkpoints;
```

**Bước 1**: Chuẩn bị — tạo thêm file CSV

```python
# Cell 1: Tạo folder và sample data trên Unity Catalog Volume
import json

# Tạo thư mục nguồn
dbutils.fs.mkdirs("dbfs:/Volumes/learn/de/landing/sales")

# Tạo file CSV thứ nhất
csv_data_1 = """transaction_id,transaction_date,customer_id,product_id,store_id,quantity,unit_price,discount_pct
TXN-101,2024-02-01,1001,501,10,2,29.99,0.1
TXN-102,2024-02-01,1002,502,10,1,49.99,0.0
TXN-103,2024-02-02,1003,503,11,3,19.99,0.05"""

dbutils.fs.put("dbfs:/Volumes/learn/de/landing/sales/batch_001.csv", csv_data_1, overwrite=True)
print("✅ Đã tạo batch_001.csv")
```

**Bước 2**: Viết Auto Loader pipeline

```python
# Cell 2: Auto Loader — core pipeline
from pyspark.sql.functions import current_timestamp, col

# Đọc từ source bằng Auto Loader (cloudFiles)
raw_stream = (spark.readStream
    .format("cloudFiles")                              # ← Auto Loader format
    .option("cloudFiles.format", "csv")                # ← File format
    .option("cloudFiles.schemaLocation",               # ← Nơi lưu schema đã infer
            "/Volumes/learn/de/checkpoints/sales_schema")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("/Volumes/learn/de/landing/sales")           # ← Source folder
)

# Enrichment: thêm metadata columns
enriched_stream = (raw_stream
    .withColumn("_source_file", col("_metadata.file_path"))  # ← File nào
    .withColumn("_ingested_at", current_timestamp())   # ← Ingest lúc nào
)

# Ghi vào Delta Table
(enriched_stream.writeStream
    .format("delta")
    .option("checkpointLocation",                      # ← Checkpoint (QUAN TRỌNG!)
            "/Volumes/learn/de/checkpoints/sales_bronze")
    .outputMode("append")
    .trigger(availableNow=True)                        # ← Xử lý tất cả file sẵn có rồi dừng
    .toTable("learn.de.sales_auto_bronze")             # ← Target Delta Table
)

print("✅ Auto Loader pipeline hoàn tất!")
```

**Bước 3**: Kiểm tra kết quả

```sql
%sql
SELECT * FROM learn.de.sales_auto_bronze;
```

**Bước 4**: Thêm file mới — Auto Loader tự xử lý!

```python
# Cell 3: Simulate thêm dữ liệu mới đến
csv_data_2 = """transaction_id,transaction_date,customer_id,product_id,store_id,quantity,unit_price,discount_pct
TXN-104,2024-02-03,1004,504,12,1,99.99,0.0
TXN-105,2024-02-03,1005,505,10,4,14.99,0.1"""

dbutils.fs.put("dbfs:/Volumes/learn/de/landing/sales/batch_002.csv", csv_data_2, overwrite=True)
print("✅ Đã tạo batch_002.csv (file MỚI)")
```

```python
# Cell 4: Chạy lại Auto Loader → CHỈ ingest batch_002.csv (không lặp batch_001)
raw_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", "/Volumes/learn/de/checkpoints/sales_schema")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("/Volumes/learn/de/landing/sales")
)

enriched_stream = (raw_stream
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
)

(enriched_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "/Volumes/learn/de/checkpoints/sales_bronze")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("learn.de.sales_auto_bronze")
)
```

```sql
-- Cell 5: Kiểm tra — bây giờ có 5 rows (3 + 2), KHÔNG bị duplicate
%sql
SELECT COUNT(*) AS total FROM learn.de.sales_auto_bronze;
SELECT _source_file, COUNT(*) AS rows_per_file 
FROM learn.de.sales_auto_bronze 
GROUP BY _source_file;
```

### 📌 Các Option Quan Trọng Của Auto Loader

| Option | Mô tả | Giá trị |
|:--|:--|:--|
| `cloudFiles.format` | Format file nguồn | `csv`, `json`, `parquet`, `avro` |
| `cloudFiles.schemaLocation` | Nơi lưu inferred schema | Path trên Volume/cloud |
| `cloudFiles.schemaEvolutionMode` | Cách xử lý khi schema thay đổi | `addNewColumns`, `rescue`, `none` |
| `cloudFiles.maxFilesPerTrigger` | Số file tối đa mỗi batch | `100` (default), `1000` |
| `cloudFiles.useNotifications` | Dùng cloud events (nhanh hơn scan) | `true` |

### 📌 Trigger Modes

| Mode | Mô tả | Khi nào dùng |
|:--|:--|:--|
| `trigger(availableNow=True)` | Xử lý tất cả file mới, rồi **dừng** | Batch-style, dùng trong Jobs |
| `trigger(processingTime="5 minutes")` | Chạy mỗi 5 phút | Near real-time |
| Không có trigger | Chạy liên tục (continuous) | Real-time streaming |

---

## 5. Ingestion Multi-Format

### 🔧 Lab 2.4: Ingest JSON Data

```python
# Cell 6: Tạo sample JSON data
json_data = [
    {"customer_id": 1001, "name": "Nguyễn Văn A", "email": "a@email.com", "city": "Hà Nội", "tier": "Gold"},
    {"customer_id": 1002, "name": "Trần Thị B", "email": "b@email.com", "city": "HCM", "tier": "Silver"},
    {"customer_id": 1003, "name": "Lê Văn C", "email": "c@email.com", "city": "Đà Nẵng", "tier": "Bronze"}
]

for i, record in enumerate(json_data):
    dbutils.fs.put(
        f"dbfs:/Volumes/learn/de/landing/customers/customer_{record['customer_id']}.json",
        json.dumps(record),
        overwrite=True
    )

print("✅ Đã tạo 3 file JSON customers")
```

```python
# Cell 7: Auto Loader cho JSON
customer_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/learn/de/checkpoints/customers_schema")
    .load("/Volumes/learn/de/landing/customers")
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
)

(customer_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "/Volumes/learn/de/checkpoints/customers_bronze")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("learn.de.customers_auto_bronze")
)
```

### 🔧 Lab 2.5: Ingest Parquet Data

```python
# Cell 8: Tạo sample Parquet data
from pyspark.sql.types import *

products_data = [
    (501, "Áo Thun", "Quần Áo", 29.99),
    (502, "Quần Jean", "Quần Áo", 49.99),
    (503, "Giày Sneaker", "Giày Dép", 19.99),
    (504, "Túi Xách", "Phụ Kiện", 99.99),
    (505, "Nón Lưỡi Trai", "Phụ Kiện", 14.99),
    (506, "Kính Mát", "Phụ Kiện", 39.99)
]

schema = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("base_price", DoubleType(), False)
])

df_products = spark.createDataFrame(products_data, schema)
df_products.write.mode("overwrite").parquet("/Volumes/learn/de/landing/products")

print("✅ Đã tạo Parquet files cho products")
```

```python
# Cell 9: Đọc Parquet → Delta (không cần Auto Loader vì hiếm khi streaming Parquet)
df_products = spark.read.parquet("/Volumes/learn/de/landing/products")

(df_products.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("learn.de.products_bronze")
)

display(spark.sql("SELECT * FROM learn.de.products_bronze"))
```

---

## 6. Schema Evolution — Khi Dữ Liệu Thay Đổi Cấu Trúc

### 🤔 Vấn Đề

Trong thực tế, nguồn dữ liệu **hay thay đổi schema**:
- Thêm cột mới (thêm trường `loyalty_points`)
- Đổi kiểu dữ liệu (`quantity`: string → int)
- Đổi tên cột (`price` → `unit_price`)

### 🔧 Lab 2.6: Schema Evolution Với Auto Loader

```python
# Cell 10: Tạo file CSV với cột MỚI (thêm "loyalty_points")
csv_data_new_schema = """transaction_id,transaction_date,customer_id,product_id,store_id,quantity,unit_price,discount_pct,loyalty_points
TXN-201,2024-03-01,1001,501,10,2,29.99,0.1,50
TXN-202,2024-03-01,1002,502,10,1,49.99,0.0,30"""

dbutils.fs.put("dbfs:/Volumes/learn/de/landing/sales/batch_003.csv", csv_data_new_schema, overwrite=True)
print("✅ Đã tạo batch_003.csv (có thêm cột loyalty_points)")
```

```python
# Cell 11: Auto Loader với Schema Evolution
raw_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", "/Volumes/learn/de/checkpoints/sales_schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # ← TỰ THÊM CỘT MỚI
    .option("header", "true")
    .option("inferSchema", "true")
    .load("/Volumes/learn/de/landing/sales")
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
)

(raw_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "/Volumes/learn/de/checkpoints/sales_bronze")
    .option("mergeSchema", "true")    # ← Cho phép Delta merge schema
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("learn.de.sales_auto_bronze")
)
```

```sql
-- Cell 12: Kiểm tra — cột loyalty_points đã được thêm tự động
%sql
SELECT * FROM learn.de.sales_auto_bronze ORDER BY transaction_id;
-- Rows cũ sẽ có loyalty_points = NULL
-- Rows mới sẽ có loyalty_points = 50, 30
```

### 📌 Schema Evolution Modes

| Mode | Hành vi | Khi nào dùng |
|:--|:--|:--|
| `addNewColumns` | Tự thêm cột mới vào bảng | Schema thêm cột (phổ biến nhất) |
| `rescue` | Cột không khớp → ghi vào `_rescued_data` | Muốn giữ data không mất, debug sau |
| `failOnNewColumns` | Dừng pipeline nếu có cột mới | Production strict |
| `none` | Bỏ qua cột mới | Chỉ quan tâm schema cố định |

---

## 7. Best Practices Ingestion

### ✅ Checklist Ingestion Production

| # | Best Practice | Lý do |
|:--|:--|:--|
| 1 | **Luôn thêm metadata columns** (`_source_file`, `_ingested_at`) | Debug khi có lỗi dữ liệu |
| 2 | **Dùng Auto Loader thay COPY INTO** cho production | Scalable, idempotent, nhanh |
| 3 | **Đặt `checkpointLocation` cố định** | Tránh reprocess files cũ |
| 4 | **Dùng `trigger(availableNow=True)`** trong Jobs | Batch-style, tiết kiệm cluster |
| 5 | **Bật Schema Evolution** (`rescue` mode) | Không mất data khi schema đổi |
| 6 | **Bronze = Raw, as-is** | KHÔNG clean/transform ở Bronze |
| 7 | **Partition Bronze table theo date** nếu dữ liệu lớn | Query nhanh hơn |

---

## 8. Tổng Kết Phase 2

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Upload file qua UI | ⬜ |
| 2 | Dùng COPY INTO để load batch files | ⬜ |
| 3 | Dùng Auto Loader (cloudFiles) để streaming ingest | ⬜ |
| 4 | Thêm metadata columns (_source_file, _ingested_at) | ⬜ |
| 5 | Hiểu trigger modes (availableNow, processingTime) | ⬜ |
| 6 | Xử lý Schema Evolution | ⬜ |
| 7 | Ingest multi-format: CSV, JSON, Parquet | ⬜ |

---

## 🧪 Quiz Phase 2

1. **COPY INTO** có gì đặc biệt so với `INSERT INTO ... SELECT * FROM csv.file`? 
2. **Auto Loader** tại sao nhanh hơn khi folder có hàng triệu files?
3. Bạn có pipeline Auto Loader đang chạy. Bạn thêm file mới vào source folder. Chuyện gì xảy ra?
4. File CSV mới có thêm cột `loyalty_points`. Bạn cần config gì để Auto Loader xử lý?
5. Tại sao cần `checkpointLocation`? Nếu xóa checkpoint, chuyện gì xảy ra?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. `COPY INTO` là **idempotent** — nó theo dõi file nào đã load rồi và KHÔNG load lại. `INSERT INTO ... SELECT` sẽ load duplicate mỗi lần chạy.

2. Auto Loader dùng **cloud event notifications** (AWS SQS, Azure Event Grid) → được thông báo khi có file mới, không cần scan toàn bộ folder. COPY INTO phải **list tất cả files** để so sánh → chậm dần.

3. Auto Loader tự detect file mới → đọc → ghi vào Delta Table. File cũ KHÔNG bị reprocess nhờ checkpoint.

4. Cần 2 config: (a) `cloudFiles.schemaEvolutionMode = "addNewColumns"` trên readStream, (b) `.option("mergeSchema", "true")` trên writeStream.

5. Checkpoint lưu thông tin **file nào đã xử lý**. Nếu xóa → Auto Loader nghĩ chưa xử lý file nào → **load lại TẤT CẢ files** → duplicate!

</details>

> ✅ Hoàn thành Phase 2! Tiếp theo: **Phase 3 — Delta Lake Deep Dive** 🚀
