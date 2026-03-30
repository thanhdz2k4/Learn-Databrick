# 🎓 Phase 11 — CI/CD, Repos & Capstone Graduation

> **Mục tiêu Phase này**: Chuyển từ trạng thái "học kỹ thuật rời rạc" sang trạng thái **job-ready end-to-end**.  
> Bạn sẽ hoàn thiện workflow làm việc chuẩn công ty: Git, test, CI/CD, deploy đa môi trường, và bảo vệ một dự án capstone có rubric tốt nghiệp.

---

## 1. Vì Sao Phase 11 Là "Cửa Tốt Nghiệp"

Ở công ty, nhà tuyển dụng không chỉ hỏi "viết Spark được không?".  
Họ đánh giá bạn ở 4 lớp năng lực:

| Lớp năng lực | Câu hỏi tuyển dụng thực tế |
|:--|:--|
| **Xây đúng** | Bạn model dữ liệu, viết pipeline có đúng business logic không? |
| **Chạy ổn định** | Pipeline fail thì xử lý sao? Có retry, alert, idempotent không? |
| **Làm theo team** | Có dùng Git flow, PR, code review, branch strategy không? |
| **Deploy được** | Có CI/CD và promotion dev → staging → prod không? |

Phase 11 đóng đúng phần còn thiếu này.

---

## 2. Repos & Git Workflow Chuẩn Team

### 📌 Branching Strategy Khuyến Nghị

| Branch | Mục đích |
|:--|:--|
| `main` | Code production ổn định |
| `develop` | Nhánh tích hợp cho sprint hiện tại |
| `feature/*` | Mỗi task 1 nhánh riêng |
| `release/*` | Chốt bản release trước khi lên prod |
| `hotfix/*` | Sửa lỗi khẩn cấp trên production |

### 🔧 Lab 11.1: Làm Việc Với Repos

```bash
# Clone repo khóa học/capstone
git clone https://github.com/<org>/<repo>.git
cd <repo>

# Tạo feature branch
git checkout -b feature/silver-quality-rules

# Commit theo logical unit
git add .
git commit -m "feat(silver): add quality filters for sales pipeline"

# Push và mở Pull Request
git push -u origin feature/silver-quality-rules
```

### 📌 Pull Request Checklist

- [ ] Code chạy được end-to-end trên môi trường dev
- [ ] Có test mới hoặc cập nhật test cũ
- [ ] Không hardcode secrets/path production
- [ ] Có mô tả impact và rollback plan trong PR

---

## 3. Cấu Trúc Project Nên Dùng (Production-friendly)

### 📁 Layout Khuyến Nghị

```text
learn-kimball-capstone/
├── notebooks/
│   ├── 01_ingest_bronze
│   ├── 02_transform_silver
│   ├── 03_model_gold_kimball
│   └── 04_data_quality_checks
├── src/
│   ├── transforms/
│   ├── quality/
│   └── utils/
├── tests/
│   ├── unit/
│   ├── integration/
│   └── data_contract/
├── bundles/
│   └── databricks.yml
├── sql/
│   ├── ddl/
│   └── marts/
├── docs/
│   ├── architecture.md
│   ├── runbook.md
│   └── sla_slo.md
└── .github/workflows/
    ├── ci.yml
    └── cd.yml
```

### 📌 Nguyên tắc

- Notebook để orchestration và demo.
- Business logic để trong `src/` để test/reuse dễ.
- SQL DDL/marts tách riêng để review rõ.
- Tài liệu vận hành (`runbook`, `sla_slo`) bắt buộc như code.

---

## 4. Testing Strategy Bắt Buộc Trước Khi Deploy

### 🧩 3 Lớp Test

| Loại test | Mục tiêu | Ví dụ |
|:--|:--|:--|
| **Unit test** | Test logic hàm transform | parse timestamp, tính `net_amount` |
| **Data contract test** | Đảm bảo schema + constraint | `customer_id NOT NULL`, `quantity > 0` |
| **Integration test** | Test flow nhỏ end-to-end | ingest 1 batch → tạo Silver/Gold đúng |

### 🔧 Lab 11.2: Ví Dụ Unit Test

```python
# src/transforms/sales.py
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, round

def enrich_sales(df: DataFrame) -> DataFrame:
    return (df
        .filter(col("customer_id").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("unit_price") > 0)
        .withColumn("gross_amount", round(col("quantity") * col("unit_price"), 2))
        .withColumn("discount_amount", round(col("gross_amount") * col("discount_pct"), 2))
        .withColumn("net_amount", round(col("gross_amount") - col("discount_amount"), 2))
    )
```

```python
# tests/unit/test_sales_transform.py
from src.transforms.sales import enrich_sales

def test_enrich_sales_filters_invalid_rows(spark):
    data = [
        ("TXN-1", 1001, 2, 10.0, 0.1),
        ("TXN-2", None, 2, 10.0, 0.1),   # invalid customer
        ("TXN-3", 1002, -1, 10.0, 0.1),  # invalid quantity
    ]
    cols = ["transaction_id", "customer_id", "quantity", "unit_price", "discount_pct"]

    df = spark.createDataFrame(data, cols)
    out = enrich_sales(df)

    assert out.count() == 1
    assert out.select("net_amount").first()[0] == 18.0
```

### 🔧 Lab 11.3: Chạy Test Local/CI

```bash
pytest tests/unit -q
pytest tests/integration -q
```

---

## 5. CI Pipeline (GitHub Actions) — Tự Động Kiểm Tra Mỗi PR

### 🔧 Lab 11.4: `ci.yml`

```yaml
name: CI

on:
  pull_request:
    branches: [ "develop", "main" ]
  push:
    branches: [ "develop" ]

jobs:
  test-and-validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install dependencies
        run: |
          pip install -r requirements.txt
          pip install pytest

      - name: Run unit tests
        run: pytest tests/unit -q

      - name: Run integration tests
        run: pytest tests/integration -q

      - name: Validate Databricks bundle
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle validate -t dev
```

### 📌 CI Gate Rules

- PR không merge nếu test fail.
- PR không merge nếu bundle config invalid.
- Mỗi PR bắt buộc tối thiểu 1 reviewer approve.

---

## 6. CD: Deploy Dev → Staging → Prod

### 📌 Promotion Flow

1. Merge vào `develop` → deploy tự động lên **dev**.
2. Tạo `release/*` → deploy lên **staging** để UAT.
3. Merge `release/*` vào `main` → manual approval → deploy **prod**.

### 🔧 Lab 11.5: Databricks Bundle Commands

```bash
# Validate
databricks bundle validate -t dev

# Deploy từng môi trường
databricks bundle deploy -t dev
databricks bundle deploy -t staging
databricks bundle deploy -t prod

# Chạy job sau deploy
databricks bundle run -t dev daily_etl_job
```

### 📌 Nguyên tắc CD

- Cùng 1 codebase cho mọi môi trường, khác ở biến config.
- Không sửa tay trực tiếp trên prod workspace.
- Mọi thay đổi production phải đi qua PR + pipeline.

---

## 7. Capstone End-to-End (Bắt Buộc Tốt Nghiệp)

### 🏭 Bài Toán

Xây platform phân tích bán lẻ đa kênh:
- Batch data: đơn hàng cuối ngày, danh mục sản phẩm, khách hàng.
- Streaming data: sự kiện click/view/add-to-cart.
- Mục tiêu: tạo bộ dữ liệu analytics và dashboard phục vụ vận hành + marketing.

### 🎯 Yêu Cầu Bắt Buộc

1. Ingestion batch + streaming vào Bronze (có metadata columns).
2. Làm sạch Silver với quality rules (NULL, duplicate, invalid values).
3. Thiết kế **Kimball model** ở Gold:
   - `fact_sales`
   - `dim_customer` (SCD Type 2)
   - `dim_product`
   - `dim_store`
   - `dim_date`
4. Có ít nhất 3 data mart/query phục vụ business:
   - Daily revenue
   - Customer cohort / retention
   - Product performance
5. Pipeline orchestration bằng Workflows/DLT.
6. Governance: catalog/schema chuẩn, phân quyền theo role.
7. CI/CD deploy qua ít nhất 2 môi trường (`dev`, `staging`).
8. Monitoring + alert + runbook xử lý sự cố.

### 📦 Deliverables Phải Nộp

- Repo Git đầy đủ code + test + pipeline config
- 1 kiến trúc tổng thể (diagram + mô tả data flow)
- 1 tài liệu data model Kimball (grain, keys, SCD policy)
- 1 runbook vận hành (failure modes, rollback, reprocessing)
- Video demo 10-15 phút hoặc live demo trước hội đồng

---

## 8. Rubric Tốt Nghiệp (100 Điểm)

| Nhóm tiêu chí | Điểm | Điều kiện đạt |
|:--|:--|:--|
| **Data modeling & Kimball** | 20 | Fact/dim đúng grain, join logic đúng, có SCD2 |
| **Pipeline reliability** | 20 | Idempotent, retry, checkpoint, re-run an toàn |
| **Data quality** | 15 | Có rule rõ ràng, fail/drop policy hợp lý, metrics theo dõi |
| **Performance & cost** | 15 | Có tối ưu (OPTIMIZE/ZORDER/partition hợp lý), giải thích được trade-off |
| **Governance & security** | 10 | Unity Catalog, quyền truy cập đúng vai trò, không lộ secret |
| **CI/CD & testing** | 10 | Có pipeline CI/CD chạy được, test pass ổn định |
| **Communication** | 10 | Trình bày rõ kiến trúc, quyết định kỹ thuật, rủi ro và hướng xử lý |

### ✅ Quy Định Pass/Fail

- Pass khi **>= 80/100**.
- Không có lỗi nghiêm trọng ở các mục: sai mô hình Kimball, pipeline không idempotent, không có test, hoặc không deploy được.

---

## 9. Bộ Hồ Sơ "Sẵn Sàng Đi Làm"

Sau capstone, học viên cần có ngay:

- 1 GitHub repo public (hoặc private share link) của dự án capstone.
- 1 README chuẩn tuyển dụng: kiến trúc, stack, cách chạy, impact.
- 1 portfolio note dạng STAR (Situation-Task-Action-Result).
- 1 danh sách 10 câu hỏi phỏng vấn + câu trả lời từ chính dự án.

### 🔧 Lab 11.6: 5 Câu Phỏng Vấn Mô Phỏng

1. Tại sao bạn chọn SCD2 cho `dim_customer`, không phải SCD1?
2. Làm sao đảm bảo pipeline chạy lại không bị duplicate?
3. Nếu stream bị backlog, bạn kiểm tra metric nào đầu tiên?
4. Vì sao bạn partition hoặc không partition bảng `fact_sales`?
5. Nếu prod fail lúc 2AM, runbook của bạn xử lý theo thứ tự nào?

---

## 10. Tổng Kết Phase 11

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Dùng Git flow + PR + review đúng quy trình team | ⬜ |
| 2 | Tách business logic để test được | ⬜ |
| 3 | Viết unit/integration/data quality tests | ⬜ |
| 4 | Dựng CI pipeline cho PR gate | ⬜ |
| 5 | Deploy đa môi trường bằng CD pipeline | ⬜ |
| 6 | Hoàn thành capstone Kimball end-to-end | ⬜ |
| 7 | Viết docs vận hành + architecture | ⬜ |
| 8 | Bảo vệ giải pháp trước hội đồng | ⬜ |

---

## 🧪 Quiz Phase 11

1. Vì sao CI/CD là bắt buộc khi làm Data Engineering production?
2. Khác biệt chính giữa `develop` và `main` là gì?
3. Trong capstone, lỗi nào khiến fail ngay dù tổng điểm cao?
4. Kimball model bắt buộc phải có những bảng nào trong bài này?
5. Vì sao runbook quan trọng ngang với code?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. Vì giúp chuẩn hóa chất lượng, giảm lỗi manual deploy, và tăng tốc release an toàn.
2. `develop` để tích hợp thay đổi trong sprint; `main` là nhánh production ổn định.
3. Sai mô hình Kimball cốt lõi, pipeline không idempotent, không có test, hoặc không deploy được.
4. `fact_sales`, `dim_customer` (SCD2), `dim_product`, `dim_store`, `dim_date`.
5. Vì khi sự cố xảy ra, team cần quy trình xử lý rõ ràng để khôi phục nhanh và nhất quán.

</details>

---

## 🎓 Chúc Mừng! Bạn Đã Hoàn Thành End-to-End Program

> Nếu hoàn thành Phase 11 theo rubric, bạn đã có một portfolio đủ mạnh để ứng tuyển vị trí **Junior Data Engineer / Analytics Engineer (Databricks stack)** với bằng chứng thực chiến rõ ràng.

> Nếu muốn lộ trình sát thực tế doanh nghiệp hơn, hãy học tiếp **Phase 12 → 15** để bổ sung các phần còn thiếu về **Kimball modeling, Databricks SQL / AI-BI dashboards, platform security, observability và cost control**.
