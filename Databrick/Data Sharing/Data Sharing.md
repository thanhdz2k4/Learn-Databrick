# 🎓 Databricks Data Sharing — Tài Liệu Thực Hành

> **Mục tiêu**: Thực hành chia sẻ dữ liệu trên Databricks theo 2 mô hình:
> 1) **Databricks-to-Databricks sharing** (khuyến nghị cho nội bộ/đối tác có Databricks)  
> 2) **Open sharing (TOKEN)** cho bên ngoài không có Databricks workspace.

---

## 0. Kết Quả Sau Khi Làm Xong

Bạn sẽ làm được:
- Tạo dataset Gold để publish.
- Tạo `SHARE` và thêm table vào share.
- Tạo `RECIPIENT` (DATABRICKS hoặc TOKEN).
- Grant quyền cho recipient bằng `GRANT SELECT ON SHARE`.
- (Consumer side) Mount share thành catalog và query như bảng Unity Catalog bình thường.
- Thu hồi quyền, rotate token, cleanup.

---

## 1. Kiến Trúc Thực Hành

```text
Provider Workspace (Unity Catalog)
  sales_learning.gold.daily_revenue_share_demo
          |
          |  ALTER SHARE + GRANT ON SHARE
          v
      Delta Share (sales_gold_share)
          |
          +--> Recipient A (DATABRICKS) -> Consumer tạo catalog: USING SHARE provider.share
          |
          +--> Recipient B (TOKEN)      -> Download credential -> đọc bằng client
```

---

## 2. Điều Kiện Tiên Quyết

- Workspace đã bật **Unity Catalog**.
- User chạy lab có tối thiểu:
  - `CREATE SHARE`
  - `CREATE RECIPIENT`
  - Quyền `SELECT` trên bảng cần share
  - (Consumer side) `CREATE CATALOG` + `USE PROVIDER`
- Dùng Databricks SQL Warehouse hoặc cluster có UC.
- Nếu làm Track A (Databricks-to-Databricks), cần thêm 1 workspace consumer khác metastore (hoặc tổ chức khác).

---

## 3. Lab DS.0 — Setup Dữ Liệu Provider

```sql
-- Cell 1: Tạo catalog/schema demo
%sql
CREATE CATALOG IF NOT EXISTS sales_learning;
CREATE SCHEMA IF NOT EXISTS sales_learning.gold;
```

```sql
-- Cell 2: Tạo bảng Gold để chia sẻ
%sql
CREATE OR REPLACE TABLE sales_learning.gold.daily_revenue_share_demo (
  revenue_date DATE,
  country STRING,
  channel STRING,
  total_orders BIGINT,
  total_net_revenue DECIMAL(18,2),
  refreshed_at TIMESTAMP
)
USING DELTA;
```

```sql
-- Cell 3: Nạp dữ liệu mẫu
%sql
INSERT OVERWRITE sales_learning.gold.daily_revenue_share_demo VALUES
  (DATE '2026-03-25', 'VN', 'online', 1240, 452345000.50, current_timestamp()),
  (DATE '2026-03-26', 'VN', 'store',   980, 321120000.00, current_timestamp()),
  (DATE '2026-03-27', 'US', 'online',  430, 215550000.75, current_timestamp()),
  (DATE '2026-03-28', 'SG', 'partner', 275, 118990000.20, current_timestamp()),
  (DATE '2026-03-29', 'VN', 'online', 1395, 489770000.10, current_timestamp());
```

```sql
-- Cell 4: Kiểm tra data
%sql
SELECT *
FROM sales_learning.gold.daily_revenue_share_demo
ORDER BY revenue_date;
```

---

## 4. Lab DS.1 — Tạo Share (Provider)

```sql
-- Cell 5: Tạo share
%sql
CREATE SHARE IF NOT EXISTS sales_gold_share
COMMENT 'Gold revenue dataset for partners';
```

```sql
-- Cell 6: Add table vào share
%sql
ALTER SHARE sales_gold_share
ADD TABLE sales_learning.gold.daily_revenue_share_demo;
```

```sql
-- Cell 7: Kiểm tra metadata share
%sql
SHOW SHARES;
DESCRIBE SHARE sales_gold_share;
SHOW ALL IN SHARE sales_gold_share;
```

> Gợi ý nâng cao: nếu cần time travel cho recipient, cập nhật table trong share với `WITH HISTORY`.

---

## 5. Lab DS.2 — Tạo Recipient

## Track A: Databricks-to-Databricks (Khuyến Nghị)

### Bước A1 (Recipient gửi sharing identifier)
Ở workspace recipient, chạy:

```sql
%sql
SELECT CURRENT_METASTORE();
```

Kết quả có dạng: `<cloud>:<region>:<uuid>` (ví dụ `aws:us-west-2:xxxx-xxxx`).

### Bước A2 (Provider tạo recipient)

```sql
-- Cell 8A
%sql
CREATE RECIPIENT IF NOT EXISTS partner_databricks
USING ID 'aws:us-west-2:replace-this-with-real-metastore-id'
COMMENT 'Partner Databricks workspace';
```

```sql
-- Cell 9A
%sql
SHOW RECIPIENTS;
DESCRIBE RECIPIENT partner_databricks;
```

## Track B: Open Sharing (TOKEN)

```sql
-- Cell 8B
%sql
CREATE RECIPIENT IF NOT EXISTS partner_open_token
COMMENT 'External BI consumer via token';
```

```sql
-- Cell 9B
%sql
DESCRIBE RECIPIENT partner_open_token;
```

Trong output, lấy `activation_link` và gửi qua kênh bảo mật cho đối tác.

---

## 6. Lab DS.3 — Grant Quyền Share Cho Recipient

```sql
-- Cell 10A: Grant cho Databricks recipient
%sql
GRANT SELECT ON SHARE sales_gold_share
TO RECIPIENT partner_databricks;
```

```sql
-- Cell 10B: Hoặc grant cho open-token recipient
%sql
GRANT SELECT ON SHARE sales_gold_share
TO RECIPIENT partner_open_token;
```

```sql
-- Cell 11: Kiểm tra grants
%sql
SHOW GRANTS ON SHARE sales_gold_share;
SHOW GRANTS TO RECIPIENT partner_databricks;
SHOW GRANTS TO RECIPIENT partner_open_token;
```

---

## 7. Lab DS.4 — Consumer Đọc Data (Track A)

Thực hiện ở workspace recipient (Databricks).

```sql
-- Cell C1: Xem provider/share khả dụng
%sql
SHOW PROVIDERS;
SHOW SHARES IN PROVIDER <provider_name>;
```

```sql
-- Cell C2: Mount share thành catalog
%sql
CREATE CATALOG IF NOT EXISTS shared_sales_from_partner
USING SHARE <provider_name>.sales_gold_share;
```

```sql
-- Cell C3: Query dữ liệu shared
%sql
SHOW SCHEMAS IN shared_sales_from_partner;
SHOW TABLES IN shared_sales_from_partner.gold;

SELECT *
FROM shared_sales_from_partner.gold.daily_revenue_share_demo
ORDER BY revenue_date DESC;
```

### Test read-only

```sql
-- Cell C4: Kỳ vọng fail (shared table read-only)
%sql
DELETE FROM shared_sales_from_partner.gold.daily_revenue_share_demo
WHERE 1 = 0;
```

Kỳ vọng: lỗi quyền ghi hoặc read-only object.

---

## 8. Lab DS.5 — Consumer Đọc Data (Track B, không có Databricks)

Sau khi recipient bấm `activation_link` và tải file credential (`*.share`), có thể đọc bằng Python client.

```bash
pip install delta-sharing pandas
```

```python
import delta_sharing

profile_file = "C:/path/to/credential.share"
client = delta_sharing.SharingClient(profile_file)

# Liệt kê table recipient nhìn thấy
print(client.list_all_tables())

# Đọc table: profile#share.schema.table
table_url = f"{profile_file}#sales_gold_share.gold.daily_revenue_share_demo"
df = delta_sharing.load_as_pandas(table_url)
print(df.head())
```

---

## 9. Lab DS.6 — Revoke, Rotate, Cleanup

### Revoke quyền recipient

```sql
%sql
REVOKE SELECT ON SHARE sales_gold_share
FROM RECIPIENT partner_databricks;

REVOKE SELECT ON SHARE sales_gold_share
FROM RECIPIENT partner_open_token;
```

### Rotate token (open sharing, dùng CLI)

```bash
databricks recipients rotate-token partner_open_token 0
# 0 = token cũ hết hạn ngay lập tức
```

### Cleanup (tùy chọn)

```sql
%sql
ALTER SHARE sales_gold_share REMOVE TABLE sales_learning.gold.daily_revenue_share_demo;
DROP RECIPIENT IF EXISTS partner_databricks;
DROP RECIPIENT IF EXISTS partner_open_token;
DROP SHARE IF EXISTS sales_gold_share;
DROP TABLE IF EXISTS sales_learning.gold.daily_revenue_share_demo;
```

---

## 10. Troubleshooting Nhanh

| Lỗi | Nguyên nhân thường gặp | Cách xử lý |
|:--|:--|:--|
| `PERMISSION_DENIED` khi `CREATE SHARE` | Thiếu `CREATE SHARE` | Nhờ metastore admin cấp quyền |
| `TABLE_OR_VIEW_NOT_FOUND` khi `ALTER SHARE ... ADD TABLE` | Sai FQN `catalog.schema.table` | Kiểm tra lại tên object và quyền `SELECT` |
| Không thấy `activation_link` trong `DESCRIBE RECIPIENT` | Recipient đã activate rồi | Rotate token để tạo activation link mới |
| Consumer không thấy provider/share | Chưa `GRANT SELECT ON SHARE ... TO RECIPIENT` hoặc sai recipient | Kiểm tra `SHOW GRANTS TO RECIPIENT ...` |
| Không tạo được catalog từ share | Thiếu `CREATE CATALOG` hoặc `USE PROVIDER` | Cấp quyền ở consumer metastore |

---

## 11. Best Practices Khi Làm Thật

- Chỉ share từ lớp **Gold/curated**, không share raw Bronze.
- Nếu dữ liệu nhạy cảm: share qua **view đã masking/ẩn cột**.
- Đặt tên rõ ràng: `sales_gold_share`, `partner_databricks`.
- Luôn kiểm tra trước/sau khi grant bằng:
  - `SHOW ALL IN SHARE ...`
  - `SHOW GRANTS ON SHARE ...`
  - `SHOW GRANTS TO RECIPIENT ...`
- Với open sharing:
  - Xem token như secret.
  - Rotate ngay khi nghi ngờ lộ credential.

---

## 12. Bài Tập Tự Luyện

1. Tạo thêm bảng `sales_learning.gold.top_products_share_demo` và add vào cùng share.
2. Tạo 2 recipient khác nhau (`partner_vn`, `partner_us`) rồi grant/revoke độc lập.
3. Viết checklist vận hành 1 tháng/lần: review recipient nào không còn dùng để revoke.
4. Mô phỏng sự cố lộ activation link và thực hành rotate token + cấp lại quyền.

---

## ✅ Hoàn Thành

Sau tài liệu này, bạn đã nắm luồng end-to-end của Databricks Data Sharing ở mức có thể triển khai PoC thực tế:

1. Provider chuẩn bị dữ liệu.  
2. Tạo share + recipient.  
3. Grant quyền.  
4. Consumer mount và đọc dữ liệu.  
5. Vận hành bảo mật bằng revoke/rotate.
