# 🎓 Phase 0 — Hiểu Bức Tranh Tổng Thể: Databricks & Data Engineering

> **Mục tiêu Phase này**: Trước khi động vào Databricks, bạn cần **hiểu TẠI SAO** Databricks tồn tại, nó giải quyết vấn đề gì, và bạn sẽ học những gì trong toàn bộ khóa học này.

---

## 1. Data Engineering Là Gì? — Nhắc Lại Nhanh

Hãy tưởng tượng bạn là **kiến trúc sư hệ thống nước** của một thành phố 🏙️:

- **Nguồn nước** (sông, suối, mưa) → **Raw Data** (dữ liệu thô từ nhiều nguồn)
- **Nhà máy lọc nước** → **Data Processing** (làm sạch, chuẩn hóa)
- **Bể chứa nước sạch** → **Data Lake / Data Warehouse** (lưu trữ có tổ chức)
- **Đường ống dẫn nước** → **Data Pipeline** (vận chuyển tự động)
- **Vòi nước tại nhà dân** → **Dashboard / Analytics** (người dùng cuối sử dụng)

**Data Engineer** = Người xây dựng **toàn bộ hệ thống đường ống** đó.

---

## 2. Databricks Là Gì? — Giải Thích Đơn Giản

### 🏭 Ví Dụ Đời Thực

Trước khi có Databricks, Data Engineer phải **tự ráp** mọi thứ:

| Việc cần làm | Tool truyền thống | Vấn đề |
|:--|:--|:--|
| Xử lý Big Data | Apache Spark (tự cài) | Phải setup cluster, quản lý server |
| Lưu trữ dữ liệu | HDFS / S3 / GCS | Phải quản lý storage riêng |
| Quản lý metadata | Hive Metastore (tự cài) | Phức tạp, hay lỗi |
| Lên lịch pipeline | Airflow (tự cài) | Phải maintain thêm 1 hệ thống |
| Quản lý quyền truy cập | Ranger / IAM | Mỗi tool 1 hệ thống riêng |

**Databricks** = **"Tất cả trong một"** — Một nền tảng giải quyết TẤT CẢ các vấn đề trên.

### 📝 Định Nghĩa Chính Thức

> **Databricks** là nền tảng **Lakehouse** thống nhất, kết hợp ưu điểm của Data Lake (lưu trữ rẻ, linh hoạt) và Data Warehouse (truy vấn nhanh, ACID transactions) trên nền tảng Apache Spark.

### 🧩 Các Thành Phần Chính Của Databricks

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATABRICKS PLATFORM                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐   │
│  │ Notebooks│  │ Workflows│  │  Repos   │  │ Unity Catalog│   │
│  │ (Code)   │  │ (Jobs)   │  │  (Git)   │  │ (Governance) │   │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──────┬───────┘   │
│       │              │             │                │            │
│  ┌────▼──────────────▼─────────────▼────────────────▼───────┐  │
│  │              COMPUTE LAYER (Clusters)                     │  │
│  │         Apache Spark + Photon Engine                      │  │
│  └──────────────────────┬───────────────────────────────────┘  │
│                         │                                       │
│  ┌──────────────────────▼───────────────────────────────────┐  │
│  │              STORAGE LAYER (Delta Lake)                    │  │
│  │      Cloud Storage: AWS S3 / Azure ADLS / GCP GCS         │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Lakehouse Architecture — Kiến Trúc Nền Tảng

### ❓ Data Lake vs Data Warehouse vs Lakehouse

| Tiêu chí | Data Lake | Data Warehouse | **Lakehouse** |
|:--|:--|:--|:--|
| **Lưu trữ** | File thô (CSV, JSON, Parquet) | Bảng có schema cố định | **Delta Lake** (file + ACID) |
| **Chi phí lưu trữ** | Rẻ ✅ | Đắt ❌ | Rẻ ✅ |
| **Truy vấn SQL** | Chậm ❌ | Nhanh ✅ | Nhanh ✅ |
| **ACID Transactions** | Không ❌ | Có ✅ | Có ✅ |
| **Schema Enforcement** | Không (schema-on-read) | Có (schema-on-write) | **Cả hai** ✅ |
| **Hỗ trợ ML/AI** | Tốt ✅ | Kém ❌ | Tốt ✅ |
| **Time Travel** | Không ❌ | Hạn chế | Có ✅ |
| **Ví dụ** | S3 + Parquet files | Snowflake, BigQuery | **Databricks Lakehouse** |

### 🏗️ Kiến Trúc Medallion (Bronze → Silver → Gold)

Đây là pattern **cốt lõi** trong Databricks:

```
📦 SOURCE DATA           🥉 BRONZE              🥈 SILVER              🥇 GOLD
(Raw files, APIs,    →   (Raw, as-is,       →   (Cleaned,          →   (Aggregated,
 databases, streams)      append-only)            validated,              business-ready,
                                                  deduplicated)           analytics-ready)

Ví dụ:                   Ví dụ:                  Ví dụ:                  Ví dụ:
- CSV files              - raw_transactions       - clean_transactions    - daily_revenue
- API responses          - raw_customers          - dim_customers         - monthly_kpi
- Database CDC           - raw_products           - dim_products          - customer_360
```

### 🍳 Ví Dụ Nhà Bếp

| Layer | Nhà Bếp | Data |
|:--|:--|:--|
| **Source** | Nguyên liệu vừa giao đến (có thể bẩn, lẫn lộn) | CSV files, API JSON responses |
| **Bronze** | Đổ tất cả vào kho lạnh AS-IS (giữ nguyên, không đụng) | Ingest raw → Delta table, append-only |
| **Silver** | Rửa, cắt, bỏ hư → nguyên liệu sạch | Clean, validate, deduplicate, join |
| **Gold** | Món ăn hoàn chỉnh phục vụ thực khách | Aggregate → KPI tables for BI |

---

## 4. Tại Sao Chọn Databricks?

### 🆚 So Sánh Với Các Nền Tảng Khác

| Tiêu chí | Databricks | Snowflake | BigQuery | Self-managed Spark |
|:--|:--|:--|:--|:--|
| **Spark native** | ✅ Gốc | ❌ Riêng | ❌ Riêng | ✅ Nhưng tự quản lý |
| **Delta Lake** | ✅ Built-in | ❌ Iceberg | ❌ Riêng | 🟡 Phải cài thêm |
| **Notebooks** | ✅ Tuyệt vời | 🟡 Worksheets | 🟡 BigQuery Studio | ❌ Jupyter riêng |
| **ML/AI support** | ✅ MLflow, AutoML | 🟡 Snowpark ML | 🟡 Vertex AI | 🟡 Tự làm |
| **Auto-scaling** | ✅ Tự động | ✅ Tự động | ✅ Serverless | ❌ Tự config |
| **Multi-cloud** | ✅ AWS, Azure, GCP | ✅ | ❌ GCP only | 🟡 Tuỳ |
| **Phù hợp DE** | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ | ⭐⭐⭐ | ⭐⭐ |

### 💡 Khi Nào Nên Dùng Databricks?

✅ **Nên dùng khi:**
- Dữ liệu lớn (GB → TB → PB)
- Cần xử lý batch VÀ streaming
- Team cần collaboration (Notebooks chia sẻ)
- Cần ML/AI tích hợp
- Muốn Lakehouse architecture

❌ **Không cần khi:**
- Dữ liệu nhỏ (< vài GB) → Pandas đủ
- Chỉ cần SQL đơn giản → BigQuery/Snowflake đơn giản hơn
- Budget hạn chế → Self-managed Spark rẻ hơn

---

## 5. Các Khái Niệm Cốt Lõi Bạn Sẽ Gặp

### 📖 Bảng Thuật Ngữ

| Thuật ngữ | Giải thích đơn giản | Ví dụ đời thực |
|:--|:--|:--|
| **Workspace** | "Phòng làm việc" chung của team trên Databricks | Văn phòng công ty |
| **Cluster** | "Cụm máy tính" để chạy Spark | Đội công nhân trong xưởng |
| **Notebook** | "Sổ ghi chép" — viết code + chạy ngay | Bảng trắng tương tác |
| **Delta Table** | "Bảng thông minh" — có version, ACID, time travel | Sổ kế toán có lịch sử chỉnh sửa |
| **Catalog** | "Danh mục" — quản lý tất cả tables, views, functions | Thư mục thư viện |
| **Schema (Database)** | "Ngăn kệ" — nhóm các tables liên quan | Kệ sách theo chủ đề |
| **Workflow (Job)** | "Lịch làm việc" — tự động chạy pipeline | Lịch sản xuất nhà máy |
| **Auto Loader** | "Máy tự lấy hàng" — tự detect & ingest file mới | Băng chuyền nhận hàng tự động |
| **Unity Catalog** | "Sổ đăng ký tài sản" — quản lý quyền + lineage | Hệ thống quản lý tài sản công ty |
| **Photon** | "Turbo boost" — engine tăng tốc truy vấn | Chip tăng tốc trong máy tính |

---

## 6. Lộ Trình Học — 16 Phases (0 → 15)

| Phase | Chủ Đề | Bạn Sẽ Làm Gì | Thời Gian |
|:--|:--|:--|:--|
| **0** | Big Picture & Setup | Hiểu Lakehouse, cài đặt Databricks | 1-2 giờ |
| **1** | Workspace & Lakehouse | Tạo cluster, notebook, Delta Table đầu tiên | 2-3 giờ |
| **2** | Data Ingestion | Auto Loader, COPY INTO, ingest multi-format | 3-4 giờ |
| **3** | Delta Lake Deep Dive | ACID, Time Travel, Schema Evolution, Optimize | 3-4 giờ |
| **4** | ELT with Spark SQL & PySpark | Transform Bronze → Silver → Gold | 4-5 giờ |
| **5** | Workflows & Orchestration | Tạo Jobs, Dependencies, Scheduling | 3-4 giờ |
| **6** | Unity Catalog & Governance | Quản lý quyền, Data Lineage, Audit | 3-4 giờ |
| **7** | Performance & Production | Tuning, Monitoring, Best Practices | 3-4 giờ |
| **8** | Delta Live Tables (DLT) | Declarative pipelines, expectations, quality rules | 4-5 giờ |
| **9** | MLflow & ML Engineering | Experiment tracking, registry, serving, feature store | 5-6 giờ |
| **10** | Structured Streaming | Real-time processing, watermark, stream joins, monitoring | 4-5 giờ |
| **11** | CI/CD, Repos & Capstone | Git flow, testing, deploy đa môi trường, dự án tốt nghiệp | 10-16 giờ |
| **12** | Kimball Dimensional Modeling | Fact/dim, grain, surrogate keys, SCD2, star schema | 4-5 giờ |
| **13** | Databricks SQL & Dashboards | SQL Warehouse, semantic views, AI/BI dashboards | 3-4 giờ |
| **14** | Platform Security & Storage | Secrets, service principals, external locations, policies | 4-5 giờ |
| **15** | Observability & Cost Ops | System tables, query history, DBU monitoring, runbooks | 4-5 giờ |

> **💡 Lưu ý**:
> - Phase **0-7**: Core Data Engineering track (bắt buộc).
> - Phase **8-10**: Advanced track (khuyến nghị mạnh nếu muốn làm Production/Realtime/ML platform).
> - Phase **11**: Capstone tốt nghiệp (bắt buộc để đạt chuẩn đi làm).
> - Phase **12-15**: Enterprise Databricks track, rất nên học nếu muốn bù phần còn thiếu về Kimball, dashboards, security và platform operations.

---

## 7. Chuẩn Bị Môi Trường

### ✅ Kiến Thức Cơ Bản Cần Có

- [ ] **SQL cơ bản** — SELECT, JOIN, GROUP BY, Window Functions
- [ ] **Python cơ bản** — biến, hàm, list, dict, class
- [ ] **Hiểu biết về file formats** — CSV, JSON, Parquet (biết tên là đủ)
- [ ] **Git cơ bản** — clone, commit, push (không bắt buộc nhưng nên có)

### ✅ Tạo Tài Khoản Databricks

**Option 1: Databricks Community Edition (MIỄN PHÍ)**
1. Truy cập: [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Đăng ký bằng email → Xác nhận email → Đăng nhập
3. **Hạn chế**: 
   - Cluster nhỏ (1 node, 15GB RAM)
   - Không có Unity Catalog
   - Không có Workflows đầy đủ
   - Cluster tự tắt sau 2 giờ idle

**Option 2: Trial trên Cloud Provider (14 ngày miễn phí)**
1. **Azure Databricks**: Tạo qua Azure Portal → "Azure Databricks" → Free Trial
2. **AWS Databricks**: Truy cập [databricks.com/try](https://www.databricks.com/try-databricks)  
3. **GCP Databricks**: Tạo qua GCP Marketplace

> **💡 Khuyến nghị**:
> - **Community Edition**: phù hợp Phase 0-4.
> - **Cloud Trial/Paid Workspace**: cần cho Phase 5-15 (Workflows, Unity Catalog, DLT, Serving, Dashboards, system tables, CI/CD).

### ✅ Chuẩn Bị Dataset

Chúng ta sẽ dùng **dataset bán hàng** (Sales Transactions) xuyên suốt khóa học:

```
📁 sales_data/
├── transactions/          ← Dữ liệu giao dịch (Bronze)
│   ├── 2024-01-01.csv
│   ├── 2024-01-02.csv
│   └── ...
├── customers.csv          ← Thông tin khách hàng
├── products.csv           ← Thông tin sản phẩm
└── stores.csv             ← Thông tin cửa hàng
```

**Schema dự kiến cho `transactions`:**

| Column | Type | Mô tả | Ví dụ |
|:--|:--|:--|:--|
| `transaction_id` | STRING | Mã giao dịch | "TXN-001" |
| `transaction_date` | DATE | Ngày giao dịch | "2024-01-15" |
| `customer_id` | INT | Mã khách hàng | 1001 |
| `product_id` | INT | Mã sản phẩm | 501 |
| `store_id` | INT | Mã cửa hàng | 10 |
| `quantity` | INT | Số lượng mua | 3 |
| `unit_price` | DOUBLE | Đơn giá | 29.99 |
| `discount_pct` | DOUBLE | % Giảm giá | 0.1 |

---

## 8. Hướng Dẫn Đăng Nhập Databricks Lần Đầu

### Bước 1: Đăng nhập
- Truy cập workspace URL → Đăng nhập bằng email đã đăng ký

### Bước 2: Làm Quen Giao Diện

```
┌─────────────────────────────────────────────────────────┐
│  DATABRICKS WORKSPACE                                    │
├────────┬────────────────────────────────────────────────┤
│        │                                                │
│  📁    │   🏠 Home                                      │
│  Home  │                                                │
│        │   Chào mừng bạn đến Databricks!                │
│  🔍    │                                                │
│  Search│   Quick Actions:                               │
│        │   [+ New] [Import] [Create Notebook]           │
│  📊    │                                                │
│  SQL   │   Recent:                                      │
│  Editor│   📓 Untitled Notebook                         │
│        │   📓 Quick Start Tutorial                      │
│  💼    │                                                │
│  Work- │                                                │
│  flows │                                                │
│        │                                                │
│  ⚡    │                                                │
│  Com-  │                                                │
│  pute  │                                                │
│        │                                                │
│  📦    │                                                │
│  Cata- │                                                │
│  log   │                                                │
│        │                                                │
└────────┴────────────────────────────────────────────────┘
```

### Bước 3: Các Menu Chính

| Menu | Chức năng | Bạn sẽ dùng khi |
|:--|:--|:--|
| **Home** | Trang chủ, quick actions | Bắt đầu làm việc |
| **Workspace** | Quản lý notebooks, folders | Tổ chức code |
| **Repos** | Kết nối Git repositories | Version control |
| **SQL Editor** | Viết & chạy SQL queries | Truy vấn dữ liệu |
| **Workflows** | Tạo & quản lý scheduled jobs | Tự động hóa pipeline |
| **Compute** | Quản lý clusters | Khởi tạo máy tính |
| **Catalog** | Duyệt tables, schemas, catalogs | Quản lý dữ liệu |
| **Data Engineering** | Tổng quan pipeline, Delta Live Tables | Monitor pipelines |

---

## 🧪 Quiz Kiểm Tra Hiểu Phase 0

Trả lời các câu hỏi sau:

1. **Lakehouse** khác Data Lake và Data Warehouse ở điểm nào quan trọng nhất?
2. **Medallion Architecture** gồm mấy layer? Kể tên và vai trò từng layer.
3. **Delta Lake** giải quyết vấn đề gì mà Parquet thuần không giải quyết được?
4. **Auto Loader** khác gì với việc đọc file thủ công bằng `spark.read.csv()`?
5. **Unity Catalog** quản lý những gì?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **Lakehouse** kết hợp: lưu trữ RẺ của Data Lake + truy vấn NHANH và ACID Transactions của Data Warehouse. Quan trọng nhất: **ACID trên file storage**.

2. Ba layers: **Bronze** (raw, as-is) → **Silver** (cleaned, validated) → **Gold** (aggregated, business-ready).

3. Delta Lake thêm: **ACID transactions** (không bị corrupt khi ghi lỗi), **Time Travel** (xem dữ liệu lịch sử), **Schema Enforcement** (từ chối dữ liệu sai format), **MERGE/UPSERT** (cập nhật từng dòng).

4. Auto Loader: **tự phát hiện file mới** bằng cloud event notifications → chỉ ingest file chưa xử lý → idempotent. `spark.read.csv()` đọc TẤT CẢ file mỗi lần → duplicate, chậm.

5. Unity Catalog quản lý: **Catalogs → Schemas → Tables/Views/Functions**, **Quyền truy cập** (GRANT/REVOKE), **Data Lineage** (dữ liệu đến từ đâu), **Audit Logs** (ai truy cập gì).

</details>

> ✅ Khi bạn trả lời được 5/5 câu, bạn sẵn sàng cho **Phase 1**!
