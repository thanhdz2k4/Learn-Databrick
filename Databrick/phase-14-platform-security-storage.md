# 🎓 Phase 14 — Platform Security, Secrets & External Storage

> **Mục tiêu Phase này**: Hoàn thiện phần còn thiếu của Databricks platform engineering gồm **service principals**, **secret management**, **storage credentials**, **external locations**, **volumes**, và **compute policies** để pipeline production an toàn hơn.

---

## 1. 4 Lớp Bảo Mật Mà Data Engineer Phải Kiểm Soát

```text
Identity -> Secrets -> Storage -> Compute
```

| Lớp | Câu hỏi cần trả lời |
|:--|:--|
| **Identity** | Pipeline chạy dưới danh tính nào? |
| **Secrets** | Password/token được lưu ở đâu? |
| **Storage** | Ai được đọc/ghi bucket hoặc container nào? |
| **Compute** | Team có được tạo cluster tùy ý không? |

Nếu thiếu một lớp, production rất dễ gặp các lỗi kiểu:

- notebook chạy bằng user cá nhân
- hardcode key vào code
- ai cũng có thể mount hoặc đọc storage
- cluster bật quá lớn, quá tốn tiền

---

## 2. Service Principals — Tách Máy Khỏi Người

### 📌 Tư Duy Đúng

- Người dùng thật: phát triển, review, debug
- **Service principal**: chạy jobs, CI/CD, automation

### ✅ Vì Sao Cần

| Không dùng service principal | Dùng service principal |
|:--|:--|
| Job phụ thuộc tài khoản cá nhân | Job sống độc lập với nhân sự |
| User nghỉ việc có thể làm job fail | Rotation an toàn hơn |
| Audit khó | Audit rõ actor máy vs người |

### 🔧 Mẫu Quyền Khuyến Nghị

- `spn_dataeng_dev` cho deploy dev
- `spn_dataeng_prod` cho deploy prod
- cấp quyền đúng catalog/schema/job cần thiết, không cấp tràn

---

## 3. Lab 14.1: Quản Lý Secrets Đúng Cách

### ❌ Anti-pattern

```python
jdbc_password = "SuperSecret123"
api_token = "abcd-1234"
```

### ✅ Cách Đúng: Secret Scope

```bash
# Tạo scope
databricks secrets create-scope de-platform

# Thêm secret
databricks secrets put-secret de-platform jdbc_password
databricks secrets put-secret de-platform crm_api_token
```

```python
# Cell 1: Đọc secret trong notebook
jdbc_password = dbutils.secrets.get(scope="de-platform", key="jdbc_password")
crm_api_token = dbutils.secrets.get(scope="de-platform", key="crm_api_token")

print("✅ Secrets loaded without hardcoding")
```

### 📌 Quy Tắc Đặt Tên

- Scope theo ứng dụng hoặc môi trường: `de-dev`, `de-staging`, `de-prod`
- Không đặt theo tên người
- Secret key nên mô tả rõ mục đích: `salesforce_client_secret`, `snowflake_password`

---

## 4. Lab 14.2: Storage Credential + External Location

### 📖 Vì Sao Không Nên Dùng DBFS Root Cho Production Data?

- khó governance
- dễ phát sinh dữ liệu "ngoài luồng"
- không khớp best practice Unity Catalog hiện đại

### 🧭 Pattern Đúng Với Unity Catalog

```text
Cloud storage path
   -> Storage Credential
   -> External Location
   -> External Table / External Volume / Managed storage
```

### 🔧 Ví Dụ AWS

```sql
-- Cell 2: Tạo storage credential
%sql
CREATE STORAGE CREDENTIAL IF NOT EXISTS sales_raw_cred
WITH AWS IAM ROLE 'arn:aws:iam::<account-id>:role/databricks-sales-raw';
```

```sql
-- Cell 3: Tạo external location
%sql
CREATE EXTERNAL LOCATION IF NOT EXISTS sales_raw_ext
URL 's3://company-sales-raw/'
WITH (STORAGE CREDENTIAL sales_raw_cred);
```

```sql
-- Cell 4: Cấp quyền cho team data engineering
%sql
GRANT READ FILES, WRITE FILES ON EXTERNAL LOCATION sales_raw_ext TO `de_team`;
```

> Nếu bạn dùng Azure hoặc GCP, ý tưởng vẫn y hệt:  
> tạo credential ở mức cloud, rồi ánh xạ nó thành **storage credential** và **external location** trong Unity Catalog.

---

## 5. Lab 14.3: External Volume Và External Table

```sql
-- Cell 5: External volume cho raw files
%sql
CREATE EXTERNAL VOLUME IF NOT EXISTS sales_learning.bronze.raw_dropzone
LOCATION 's3://company-sales-raw/dropzone/';
```

```python
# Cell 6: Đọc file từ volume path
df = (spark.read
    .option("header", True)
    .csv("/Volumes/sales_learning/bronze/raw_dropzone/transactions/"))

display(df.limit(10))
```

```sql
-- Cell 7: External table trỏ tới dữ liệu đã có sẵn
%sql
CREATE TABLE IF NOT EXISTS sales_learning.bronze.transactions_ext
USING DELTA
LOCATION 's3://company-sales-raw/delta/transactions/';
```

### 📌 Khi Nào Dùng External Table?

| Dùng external table khi | Dùng managed table khi |
|:--|:--|
| Data lifecycle do platform khác quản lý | Muốn Databricks/UC quản lý trọn vòng đời |
| Cần đăng ký data đã tồn tại sẵn ngoài Databricks | Xây lakehouse mới từ đầu |
| Có nhu cầu chia sẻ storage với nhiều hệ thống | Governance tập trung hoàn toàn trong Databricks |

---

## 6. Lab 14.4: Compute Policy Để Chặn Sai Cấu Hình

Cluster policy giúp khóa các cấu hình "dễ gây cháy ngân sách" hoặc "sai chuẩn bảo mật".

```json
{
  "autotermination_minutes": {
    "type": "fixed",
    "value": 20
  },
  "num_workers": {
    "type": "range",
    "minValue": 1,
    "maxValue": 4
  },
  "data_security_mode": {
    "type": "fixed",
    "value": "USER_ISOLATION"
  },
  "spark_version": {
    "type": "allowlist",
    "values": [
      "14.3.x-scala2.12",
      "15.4.x-scala2.12"
    ]
  },
  "custom_tags.CostCenter": {
    "type": "fixed",
    "value": "data-eng"
  }
}
```

### ✅ Nên Khóa Những Gì

- auto termination
- max workers
- approved runtime versions
- access mode
- cost center tags

---

## 7. Lab 14.5: Least Privilege Cho Pipeline Production

```sql
-- Cell 8: Production service principal chỉ dùng schema cần thiết
%sql
GRANT USE CATALOG ON CATALOG sales_learning TO `spn_dataeng_prod`;
GRANT USE SCHEMA ON SCHEMA sales_learning.bronze TO `spn_dataeng_prod`;
GRANT USE SCHEMA ON SCHEMA sales_learning.silver TO `spn_dataeng_prod`;
GRANT USE SCHEMA ON SCHEMA sales_learning.gold TO `spn_dataeng_prod`;

GRANT SELECT, MODIFY ON SCHEMA sales_learning.bronze TO `spn_dataeng_prod`;
GRANT SELECT, MODIFY ON SCHEMA sales_learning.silver TO `spn_dataeng_prod`;
GRANT SELECT, MODIFY ON SCHEMA sales_learning.gold TO `spn_dataeng_prod`;
```

### 📌 Đừng Làm

- cấp `ALL PRIVILEGES` cho mọi catalog
- dùng token cá nhân để deploy production
- cho analyst quyền write vào external location

---

## 8. Checklist Bảo Mật Production

| Hạng mục | Trạng thái mong muốn |
|:--|:--|
| Job/CI chạy bằng service principal | ✅ |
| Không hardcode secret trong notebook/repo | ✅ |
| External storage đi qua Unity Catalog | ✅ |
| Compute bị giới hạn bằng policy | ✅ |
| Quyền catalog/schema tách theo role | ✅ |
| Có comment/tag mô tả external location quan trọng | ✅ |

---

## 9. Best Practices Cho Platform Security

| # | Best practice | Lý do |
|:--|:--|:--|
| 1 | Tách danh tính người và máy | Audit và rotation tốt hơn |
| 2 | Dùng secret scope hoặc cơ chế secret được quản lý | Tránh lộ bí mật trong repo/notebook |
| 3 | Dùng external location thay vì truy cập path trực tiếp bừa bãi | Governance tập trung |
| 4 | Áp policy cho cluster/compute | Giảm rủi ro bảo mật và chi phí |
| 5 | Tối thiểu hóa quyền service principal | Giảm blast radius khi có sự cố |
| 6 | Tránh DBFS root cho production data | Đúng hướng Unity Catalog hơn |

---

## 10. Tổng Kết Phase 14

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu vai trò của service principal | ⬜ |
| 2 | Quản lý secrets không hardcode | ⬜ |
| 3 | Tạo storage credential và external location | ⬜ |
| 4 | Dùng external volume/table đúng chỗ | ⬜ |
| 5 | Áp compute policy cho team | ⬜ |
| 6 | Thiết kế quyền theo principle of least privilege | ⬜ |

---

## 🧪 Quiz Phase 14

1. Tại sao production jobs không nên chạy bằng token cá nhân?
2. `storage credential` khác `external location` ở đâu?
3. Khi nào nên dùng external table?
4. Cluster policy giúp gì ngoài chuyện tiết kiệm chi phí?
5. Vì sao DBFS root không phải lựa chọn tốt cho production data mới?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. Vì job sẽ phụ thuộc user thật, audit kém và dễ fail khi user bị vô hiệu hóa hoặc nghỉ việc.
2. Storage credential là cơ chế xác thực với cloud storage; external location là đối tượng Unity Catalog gắn path cụ thể với credential đó.
3. Khi dữ liệu đã tồn tại sẵn ngoài Databricks hoặc lifecycle của data do hệ thống khác quản lý.
4. Nó còn giúp chuẩn hóa bảo mật, access mode, runtime version và kiểm soát cấu hình sai chuẩn.
5. Vì DBFS root là hướng legacy, governance yếu hơn và không phù hợp best practice Unity Catalog cho production mới.

</details>

> ✅ Hoàn thành Phase 14! Tiếp theo: **Phase 15 — Observability, Cost Control & Operational Excellence** 📈
