# 01 - Data Architecture Fundamentals

## Mục tiêu module
- Hiểu Data Architecture là gì và vì sao quan trọng.
- Hiểu rõ Data Engineer làm gì trong bài toán thực tế.
- Biết đọc dữ liệu nguồn, làm sạch, mô hình hóa, và xuất báo cáo có SLA.

## Data Architecture là gì
Data Architecture là cách tổ chức con người, quy trình, và công nghệ để dữ liệu đi từ nguồn đến nơi sử dụng một cách ổn định, an toàn, và có thể mở rộng.

Nó không chỉ là sơ đồ. Nó là tập quyết định:
- Dữ liệu nào là nguồn sự thật (source of truth)?
- Độ trễ chấp nhận được là bao lâu?
- Mức chất lượng cần đạt là gì?
- Nếu hệ thống lỗi thì phục hồi trong bao lâu?

## Data Engineer làm gì hằng ngày
1. Kết nối dữ liệu từ hệ thống nguồn (app, POS, CRM, ERP, API).
2. Xây pipeline ingest dữ liệu tự động.
3. Làm sạch dữ liệu: loại bản ghi lỗi, xử lý trùng, chuẩn hóa schema.
4. Tạo bảng phục vụ phân tích (fact, dimension, mart).
5. Thiết lập quality checks, cảnh báo lỗi, theo dõi SLA.
6. Phối hợp với Analyst/BI/DS để đảm bảo dữ liệu “dùng được”.

## 6 yếu tố phi chức năng cần chốt sớm
1. Reliability: Pipeline có chạy ổn định không?
2. Scalability: Data tăng 10 lần thì có chịu được không?
3. Security: Dữ liệu nhạy cảm được bảo vệ thế nào?
4. Governance: Ai được xem, ai được sửa?
5. Cost: Chi phí mỗi ngày có được kiểm soát?
6. Observability: Lỗi xảy ra có phát hiện nhanh không?

## Đáp án mẫu cho 6 yếu tố phi chức năng (theo case study bán lẻ)
| Yếu tố | Trả lời mẫu (cụ thể) | Cách đo |
| --- | --- | --- |
| Reliability | Tỷ lệ job thành công >= 99%/tháng. Có retry 3 lần (backoff 5-10-20 phút). Có backfill theo `run_date`. | `successful_runs / total_runs` theo tháng; số lần backfill thành công |
| Scalability | Thiết kế chịu tải 10x: từ 2.4M lên 24M giao dịch/ngày (80GB lên ~800GB/ngày) nhưng vẫn hoàn thành trước 07:45. | Thời gian pipeline khi test tải 10x; chi phí/GB xử lý |
| Security | Dữ liệu có PII gián tiếp qua `customer_id` (join được CRM). Không lưu PAN/CVV (PCI). Không có PHI. Bắt buộc mã hóa at-rest/in-transit và masking ở lớp Gold. | Audit quyền truy cập; tỷ lệ bảng có policy masking; số vi phạm truy cập |
| Governance | Owner dữ liệu: Data Platform Team. Data consumer: BI Finance/Ops. Mọi thay đổi schema phải tăng version và thông báo trước 7 ngày. | Catalog có owner 100%; change log schema; số lần change không báo trước |
| Cost | Ngân sách xử lý dữ liệu tối đa 300 USD/ngày. Cảnh báo khi vượt 85% ngân sách ngày. | Cost dashboard theo ngày; cảnh báo budget; chi phí cho mỗi 1M giao dịch |
| Observability | Alert trong 5 phút khi job fail hoặc có nguy cơ trễ SLA. Theo dõi 4 metric: runtime, freshness lag, duplicate rate, null rate. | MTTR < 30 phút; độ trễ alert; tần suất false alert |

## Case study thực tế: Chuỗi bán lẻ 120 cửa hàng

### Bối cảnh nghiệp vụ
- Mỗi ngày ~2.4 triệu giao dịch.
- Trung bình 80 GB dữ liệu thô/ngày.
- Dashboard doanh thu phải sẵn sàng trước 08:00 sáng.
- Sai số doanh thu chấp nhận <= 0.5%.

### Nguồn dữ liệu đầu vào
1. `pos_transactions` (từ hệ thống thu ngân):
- ~2.4M dòng/ngày.

2. `crm_customers` (từ CRM):
- ~8M khách hàng.

3. `product_master` (từ ERP):
- ~120k sản phẩm.

### Dữ liệu mẫu cụ thể
`pos_transactions` (raw):

| transaction_id | store_id | customer_id | product_id | quantity | unit_price | discount_pct | txn_time |
| --- | --- | --- | --- | --- | --- | --- | --- |
| TXN-1001 | S001 | C01002 | P0501 | 2 | 120000 | 0.10 | 2026-03-29 09:15:32 |
| TXN-1002 | S001 | C02111 | P0104 | 1 | 350000 | 0.00 | 2026-03-29 09:17:01 |
| TXN-1002 | S001 | C02111 | P0104 | 1 | 350000 | 0.00 | 2026-03-29 09:17:01 |
| TXN-1003 | S015 | C18881 | P2088 | -1 | 490000 | 0.05 | 2026-03-29 09:20:15 |

Điểm cần xử lý:
- `TXN-1002` bị trùng.
- `quantity = -1` là bản ghi lỗi nghiệp vụ.

## Data Engineer xử lý case này như thế nào

### Bước 1: Ingest vào Bronze (giữ nguyên dữ liệu gốc)
- Mục tiêu: lưu toàn bộ dữ liệu “as-is”.
- Không chỉnh sửa giá trị business ở lớp này.

### Bước 2: Làm sạch ở Silver
- Loại bản ghi trùng theo `transaction_id`.
- Loại bản ghi có `quantity <= 0` hoặc `unit_price < 0`.
- Chuẩn hóa kiểu dữ liệu thời gian.

Ví dụ SQL làm sạch:
```sql
WITH ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY transaction_id
      ORDER BY txn_time DESC
    ) AS rn
  FROM bronze.pos_transactions
)
SELECT
  transaction_id,
  store_id,
  customer_id,
  product_id,
  quantity,
  unit_price,
  discount_pct,
  txn_time
FROM ranked
WHERE rn = 1
  AND quantity > 0
  AND unit_price >= 0;
```

### Bước 3: Tính metric ở Gold
- Tạo bảng `daily_revenue_by_store`.
- Công thức doanh thu:
`revenue = quantity * unit_price * (1 - discount_pct)`

Ví dụ SQL tổng hợp:
```sql
SELECT
  DATE(txn_time) AS business_date,
  store_id,
  SUM(quantity * unit_price * (1 - discount_pct)) AS gross_revenue
FROM silver.clean_transactions
GROUP BY DATE(txn_time), store_id;
```

## Kết quả đầu ra cụ thể
Ví dụ kết quả cho ngày `2026-03-29` trên toàn bộ dữ liệu ngày (không chỉ 4 dòng minh họa ở trên):

| business_date | store_id | gross_revenue |
| --- | --- | --- |
| 2026-03-29 | S001 | 5660000 |
| 2026-03-29 | S015 | 4870000 |
| 2026-03-29 | S020 | 6215000 |

Dashboard sẽ đọc từ bảng Gold này, không đọc trực tiếp dữ liệu raw.

## SLA, SLO, và kiểm soát chất lượng
- SLA với business: dashboard có dữ liệu trước 08:00.
- SLO nội bộ: 99% job hoàn thành trước 07:45.
- Quality rule:
- Tỷ lệ duplicate `transaction_id` < 0.1%.
- Tỷ lệ bản ghi lỗi nghiệp vụ < 0.5%.
- Nếu vượt ngưỡng -> fail pipeline và gửi cảnh báo.

## Khung đặt câu hỏi trước khi thiết kế
1. Câu hỏi kinh doanh cần trả lời là gì?
2. Nguồn dữ liệu nào là bắt buộc?
3. Freshness cần theo phút, giờ hay ngày?
4. Mức sai số chấp nhận được bao nhiêu?
5. RPO/RTO mong muốn là gì?
6. Dữ liệu có PII/PCI/PHI không?

## Anti-pattern phổ biến
- Gom tất cả vào một pipeline lớn duy nhất.
- Không version schema.
- Không có idempotency.
- Coi dashboard là “truth” thay vì data model.
- Tối ưu hiệu năng quá sớm trước khi có baseline.

## Bài tập trên lớp (bản thực hành)
1. Từ dữ liệu mẫu trên, tính tay doanh thu đúng của `S001` sau khi loại trùng.
2. Viết 3 quality rule mới cho `pos_transactions`.
3. Thiết kế thêm một bảng Gold `daily_revenue_by_product`.
4. Đề xuất 1 cảnh báo khi job có nguy cơ trễ SLA.

## Output học sinh phải nộp
- `problem-framing.md`: business goal, SLA, assumptions.
- `silver-cleaning.sql`: SQL làm sạch dữ liệu.
- `gold-aggregation.sql`: SQL tổng hợp doanh thu.
- `quality-rules.md`: ngưỡng kiểm tra dữ liệu và hành động khi fail.

## Thực hành trực tiếp trên Databricks
- Hướng dẫn lab: `Databrick/labs/01-data-architecture-fundamentals/README.md`
- Script chạy theo thứ tự:
- `01_setup_and_bronze.sql`
- `02_silver_cleaning.sql`
- `03_gold_aggregation.sql`
- `04_quality_checks.sql`
- `05_validation_queries.sql`
