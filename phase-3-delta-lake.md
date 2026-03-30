# 🎓 Phase 3 — Delta Lake Deep Dive

> **Mục tiêu Phase này**: Hiểu sâu về Delta Lake — "trái tim" của Lakehouse. Thực hành ACID Transactions, Time Travel, MERGE/UPSERT, Schema Evolution, và Optimize.

---

## 1. Delta Lake Là Gì? — Hiểu Thật Sâu

### 📖 Định Nghĩa

**Delta Lake** = Open-source storage layer bổ sung **ACID transactions** lên trên Parquet files.

### 🏗️ Cấu Trúc Bên Trong Delta Table

```
📁 delta_table/
├── 📂 _delta_log/                    ← "Sổ nhật ký" (Transaction Log)
│   ├── 00000000000000000000.json     ← Version 0: CREATE TABLE
│   ├── 00000000000000000001.json     ← Version 1: INSERT 100 rows
│   ├── 00000000000000000002.json     ← Version 2: UPDATE 5 rows
│   └── 00000000000000000003.json     ← Version 3: DELETE 2 rows
│
├── part-00000-xxx.parquet            ← Data files (Parquet format)
├── part-00001-xxx.parquet
├── part-00002-xxx.parquet
└── part-00003-xxx.parquet
```

### 🔑 Ý Nghĩa

| Thành phần | Vai trò | Ví dụ đời thực |
|:--|:--|:--|
| **Parquet files** | Lưu dữ liệu thực tế | Các trang sách |
| **_delta_log** | Ghi lại MỌI thay đổi (append, update, delete) | Sổ nhật ký chỉnh sửa |
| **Version** | Mỗi lần thay đổi = 1 version mới | Phiên bản draft 1, draft 2, draft 3 |

> 💡 **Insight quan trọng**: Delta Lake KHÔNG sửa Parquet files. Nó **tạo file mới** và cập nhật `_delta_log` để chỉ ra "file nào là mới nhất".

---

## 2. ACID Transactions

### 📖 ACID Là Gì?

| Chữ cái | Ý nghĩa | Ví dụ |
|:--|:--|:--|
| **A** — Atomicity | Toàn bộ hoặc không gì cả | Chuyển tiền: trừ TK A VÀ cộng TK B, hoặc hủy cả hai |
| **C** — Consistency | Dữ liệu luôn hợp lệ | Số dư không bao giờ âm |
| **I** — Isolation | Các transaction không ảnh hưởng lẫn nhau | 2 người cùng update khác row → OK |
| **D** — Durability | Đã commit = không mất | Mất điện → data vẫn có |

### 🔧 Lab 3.1: Chứng Minh ACID

```python
# Cell 1: Tạo Delta Table
data = [
    ("ACC-001", "Nguyễn Văn A", 1000000.0),
    ("ACC-002", "Trần Thị B", 2000000.0),
    ("ACC-003", "Lê Văn C", 500000.0)
]

df = spark.createDataFrame(data, ["account_id", "name", "balance"])
df.write.format("delta").mode("overwrite").saveAsTable("default.bank_accounts")

display(spark.sql("SELECT * FROM default.bank_accounts"))
```

```sql
-- Cell 2: ACID in action — Atomicity
-- Chuyển 300,000 từ ACC-001 sang ACC-002
%sql
-- Cả 2 lệnh này chạy trong 1 transaction
BEGIN;
    UPDATE default.bank_accounts SET balance = balance - 300000 WHERE account_id = 'ACC-001';
    UPDATE default.bank_accounts SET balance = balance + 300000 WHERE account_id = 'ACC-002';
COMMIT;

-- Nếu 1 lệnh lỗi → cả 2 đều rollback (Atomicity)
SELECT * FROM default.bank_accounts;
```

---

## 3. Time Travel — "Du Hành Thời Gian" ⏰

### 📖 Time Travel Là Gì?

Time Travel cho phép bạn **truy vấn dữ liệu ở bất kỳ phiên bản nào trước đó**.

### 🔧 Lab 3.2: Time Travel

```sql
-- Cell 3: Xem lịch sử thay đổi
%sql
DESCRIBE HISTORY default.bank_accounts
```

**Kết quả:**
```
version | timestamp           | operation  | operationParameters
--------|---------------------|------------|--------------------
2       | 2024-01-15 10:30:00 | UPDATE     | {predicate: account_id = ...}
1       | 2024-01-15 10:25:00 | UPDATE     | {predicate: account_id = ...}
0       | 2024-01-15 10:20:00 | WRITE      | {mode: Overwrite}
```

```sql
-- Cell 4: Truy vấn dữ liệu ở Version 0 (trước khi chuyển tiền)
%sql
SELECT * FROM default.bank_accounts VERSION AS OF 0
```

```sql
-- Cell 5: Truy vấn theo timestamp
%sql
SELECT * FROM default.bank_accounts TIMESTAMP AS OF '2024-01-15 10:20:00'
```

```sql
-- Cell 6: So sánh dữ liệu giữa 2 versions
%sql
SELECT 
    old.account_id,
    old.balance AS old_balance,
    new.balance AS new_balance,
    new.balance - old.balance AS difference
FROM default.bank_accounts VERSION AS OF 0 AS old
JOIN default.bank_accounts AS new
    ON old.account_id = new.account_id
WHERE old.balance != new.balance
```

### 🔄 Restore — Khôi Phục Về Phiên Bản Cũ

```sql
-- Cell 7: Khôi phục về version 0 (nếu muốn "undo" mọi thay đổi)
%sql
RESTORE TABLE default.bank_accounts TO VERSION AS OF 0;

SELECT * FROM default.bank_accounts;
-- Dữ liệu trở về trạng thái ban đầu!
```

> ⚠️ **RESTORE** tạo thêm 1 version mới (không xóa history). Bạn luôn có thể RESTORE lại.

### 💡 Ứng Dụng Thực Tế Time Travel

| Use Case | Cách dùng |
|:--|:--|
| **Debug data** | So sánh before/after khi pipeline lỗi |
| **Audit** | Xem dữ liệu tại thời điểm cụ thể |
| **Rollback** | RESTORE khi chạy nhầm UPDATE/DELETE |
| **ML Reproducibility** | Training model trên data version cụ thể |

---

## 4. MERGE (UPSERT) — Cập Nhật Thông Minh ⭐

### 📖 MERGE Là Gì?

**MERGE** = UPDATE nếu đã tồn tại + INSERT nếu chưa tồn tại (= **UPSERT**)

Đây là operation **quan trọng nhất** trong ETL pipeline.

### 🧩 Cú Pháp

```sql
MERGE INTO target_table AS target
USING source_table AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

### 🔧 Lab 3.3: MERGE Thực Hành

```python
# Cell 8: Tạo source data (có cả update và insert)
updates_data = [
    ("ACC-001", "Nguyễn Văn A", 1500000.0),  # ← UPDATE: balance thay đổi
    ("ACC-004", "Phạm Thị D", 3000000.0)     # ← INSERT: account mới
]

df_updates = spark.createDataFrame(updates_data, ["account_id", "name", "balance"])
df_updates.createOrReplaceTempView("account_updates")
```

```sql
-- Cell 9: MERGE operation
%sql
MERGE INTO default.bank_accounts AS target
USING account_updates AS source
ON target.account_id = source.account_id

-- Nếu đã có → UPDATE
WHEN MATCHED THEN 
    UPDATE SET 
        target.name = source.name,
        target.balance = source.balance

-- Nếu chưa có → INSERT
WHEN NOT MATCHED THEN 
    INSERT (account_id, name, balance)
    VALUES (source.account_id, source.name, source.balance)
```

```sql
-- Cell 10: Kiểm tra kết quả
%sql
SELECT * FROM default.bank_accounts ORDER BY account_id;
-- ACC-001: balance = 1,500,000 (đã update)
-- ACC-002, ACC-003: giữ nguyên
-- ACC-004: 3,000,000 (mới insert)
```

### 🔧 Lab 3.4: MERGE Nâng Cao — Với Điều Kiện DELETE

```sql
-- Cell 11: MERGE với DELETE condition
%sql
MERGE INTO default.bank_accounts AS target
USING account_updates AS source
ON target.account_id = source.account_id

WHEN MATCHED AND source.balance = 0 THEN DELETE        -- Nếu match VÀ balance = 0 → XÓA
WHEN MATCHED THEN UPDATE SET *                          -- Nếu match → UPDATE
WHEN NOT MATCHED THEN INSERT *                          -- Nếu không match → INSERT
```

### 📌 MERGE Patterns Phổ Biến

| Pattern | Mô tả | SQL |
|:--|:--|:--|
| **Simple UPSERT** | Update hoặc Insert | `WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT` |
| **Insert Only** | Chỉ insert record mới | `WHEN NOT MATCHED THEN INSERT` |
| **SCD Type 1** | Update trực tiếp (mất history) | Simple UPSERT |
| **Delete & Insert** | Xóa cũ, ghi mới | `WHEN MATCHED AND condition THEN DELETE` |
| **Deduplication** | Loại bỏ duplicate | Insert với `NOT MATCHED` condition |

---

## 5. Schema Evolution — Schema Thay Đổi

### 🔧 Lab 3.5: Thêm Cột Mới

```python
# Cell 12: Thêm data có cột mới
new_data = [
    ("ACC-005", "Hoàng Văn E", 750000.0, "VIP")  # ← Thêm cột "tier"
]

df_new = spark.createDataFrame(new_data, ["account_id", "name", "balance", "tier"])

# Ghi với mergeSchema
(df_new.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")    # ← Cho phép thêm cột
    .saveAsTable("default.bank_accounts")
)
```

```sql
-- Cell 13: Kiểm tra — cột "tier" đã được thêm
%sql
SELECT * FROM default.bank_accounts;
-- Rows cũ: tier = NULL
-- Row mới: tier = "VIP"
```

### 📌 Schema Enforcement vs Evolution

| | Schema Enforcement | Schema Evolution |
|:--|:--|:--|
| **Default** | ✅ Bật | ❌ Tắt |
| **Hành vi** | Từ chối data không khớp schema | Tự động điều chỉnh schema |
| **Bật bằng** | Mặc định | `.option("mergeSchema", "true")` |
| **Khi nào dùng** | Production strict | Schema thay đổi thường xuyên |

---

## 6. Optimize & Vacuum — Bảo Trì Delta Table

### 🧹 Tại Sao Cần Bảo Trì?

Khi bạn UPDATE/DELETE/MERGE nhiều lần:
- Nhiều **small files** dư thừa (file rác)
- **Performance query** giảm (phải scan nhiều files)

### 🔧 Lab 3.6: OPTIMIZE — Gộp Small Files

```sql
-- Cell 14: Xem kích thước files hiện tại
%sql
DESCRIBE DETAIL default.bank_accounts
```

```sql
-- Cell 15: OPTIMIZE — gộp small files thành files lớn hơn
%sql
OPTIMIZE default.bank_accounts
```

### 🔧 Lab 3.7: Z-ORDER — Sắp Xếp Data Theo Cột

```sql
-- Cell 16: Z-ORDER theo cột hay query nhất
%sql
OPTIMIZE default.bank_accounts ZORDER BY (account_id)
```

> 💡 **Z-ORDER** sắp xếp data theo cột chỉ định → queries filter theo cột đó sẽ **nhanh gấp nhiều lần** (data skipping).

### 🔧 Lab 3.8: VACUUM — Xóa Files Rác

```sql
-- Cell 17: Xem files sẽ bị xóa (dry run)
%sql
VACUUM default.bank_accounts DRY RUN
```

```sql
-- Cell 18: VACUUM — xóa files cũ hơn 7 ngày (default)
%sql
VACUUM default.bank_accounts RETAIN 168 HOURS  -- 7 ngày = 168 giờ
```

> ⚠️ **QUAN TRỌNG**: Sau khi VACUUM, **KHÔNG THỂ** Time Travel về versions cũ hơn retention period!

### 📌 Bảo Trì Tổng Hợp

| Lệnh | Tác dụng | Tần suất khuyến nghị |
|:--|:--|:--|
| `OPTIMIZE` | Gộp small files → giảm số files | Hàng ngày hoặc sau mỗi batch lớn |
| `ZORDER BY` | Sắp xếp data theo cột hay filter | Cùng với OPTIMIZE |
| `VACUUM` | Xóa files rác cũ | Hàng tuần |
| `ANALYZE TABLE` | Cập nhật statistics cho optimizer | Sau schema thay đổi lớn |

---

## 7. Constraints — Ràng Buộc Dữ Liệu

### 🔧 Lab 3.9: Thêm Constraints

```sql
-- Cell 19: NOT NULL constraint
%sql
ALTER TABLE default.bank_accounts 
ALTER COLUMN account_id SET NOT NULL;

-- CHECK constraint
ALTER TABLE default.bank_accounts 
ADD CONSTRAINT balance_positive CHECK (balance >= 0);
```

```sql
-- Cell 20: Test constraint — sẽ BỊ LỖI
%sql
-- Cố INSERT balance âm → BỊ TỪ CHỐI
INSERT INTO default.bank_accounts VALUES ('ACC-099', 'Test', -100, NULL);
-- Error: CHECK constraint balance_positive violated
```

---

## 8. Tổng Kết Phase 3

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu cấu trúc Delta Table (_delta_log + Parquet) | ⬜ |
| 2 | Hiểu ACID Transactions | ⬜ |
| 3 | Time Travel: VERSION AS OF, TIMESTAMP AS OF | ⬜ |
| 4 | RESTORE TABLE | ⬜ |
| 5 | MERGE (UPSERT) — simple & advanced | ⬜ |
| 6 | Schema Evolution (mergeSchema) | ⬜ |
| 7 | OPTIMIZE + ZORDER BY | ⬜ |
| 8 | VACUUM (xóa files rác) | ⬜ |
| 9 | Constraints (NOT NULL, CHECK) | ⬜ |

---

## 🧪 Quiz Phase 3

1. Delta Lake lưu data bằng format gì? Transaction log nằm ở đâu?
2. Bạn chạy nhầm `DELETE FROM sales WHERE year = 2024`. Làm sao khôi phục?
3. **MERGE** khác gì `INSERT` + `UPDATE` riêng lẻ?
4. **OPTIMIZE** và **VACUUM** khác nhau thế nào? Cái nào xóa files?
5. Bạn chạy `VACUUM table RETAIN 0 HOURS`. Hậu quả là gì?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **Parquet** format. Transaction log nằm trong thư mục `_delta_log/` — mỗi version là 1 file JSON.

2. Dùng `DESCRIBE HISTORY sales` để tìm version trước khi delete → `RESTORE TABLE sales TO VERSION AS OF <version_number>`.

3. MERGE là **atomic** (1 transaction duy nhất), kiểm tra tồn tại rồi mới quyết định UPDATE hay INSERT. INSERT + UPDATE riêng lẻ = 2 transactions → có thể race condition, duplicate.

4. **OPTIMIZE** gộp small files thành files lớn → cải thiện read performance, KHÔNG xóa file nào. **VACUUM** xóa files cũ không còn được reference → tiết kiệm storage, MẤT Time Travel về versions cũ.

5. Xóa TẤT CẢ files cũ → **mất hoàn toàn khả năng Time Travel**. Rất nguy hiểm! Default retain = 168 hours (7 ngày).

</details>

> ✅ Hoàn thành Phase 3! Tiếp theo: **Phase 4 — ELT with Spark SQL & PySpark** 🚀
