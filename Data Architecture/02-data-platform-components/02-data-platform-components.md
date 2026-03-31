# 02 - Data Platform Components (Bản có ví dụ thực tế)

## Mục tiêu module
- Hiểu 7 thành phần của một data platform qua một ví dụ cụ thể.
- Biết mỗi thành phần nhận dữ liệu gì, xử lý gì, trả ra gì.
- Biết Data Engineer làm gì ở từng thành phần.

## Case study xuyên suốt: Công ty bán lẻ OmniShop

### Bối cảnh
- 50 cửa hàng vật lý + 1 website.
- 1.8 triệu giao dịch/ngày.
- 120 GB dữ liệu mới/ngày.
- Dashboard doanh thu cần sẵn trước `08:00` mỗi sáng.

### Nguồn dữ liệu thực tế
1. `orders_oltp` (MySQL):
- ~1.2M dòng/ngày.
- Dữ liệu thay đổi liên tục (insert/update/cancel).

2. `payments_oltp` (PostgreSQL):
- ~700k dòng/ngày.

3. `clickstream_events` (Kafka):
- ~80M events/ngày.

4. `refunds_csv` (file CSV từ đối tác):
- 1 file/ngày, ~250MB.

Ví dụ record:

| source | key | sample value |
| --- | --- | --- |
| orders_oltp | order_id | `OD-2026-000001` |
| orders_oltp | order_status | `PAID` |
| payments_oltp | payment_method | `CARD` |
| clickstream_events | event_type | `add_to_cart` |
| refunds_csv | refund_amount | `120000` |

---

## 7 thành phần cốt lõi (giải thích bằng ví dụ cụ thể)

## 1) Sources
Nguồn dữ liệu gốc của OmniShop:
- MySQL đơn hàng.
- PostgreSQL thanh toán.
- Kafka sự kiện hành vi.
- CSV hoàn tiền từ đối tác.

Data Engineer làm gì:
- Xác định “source of truth”.
- Chốt business key (`order_id`, `payment_id`).
- Làm data contract sơ bộ với team nguồn.

## 2) Ingestion
Cách lấy dữ liệu vào platform:
- CDC cho MySQL/PostgreSQL.
- Streaming consumer cho Kafka.
- Auto Loader cho file CSV hàng ngày.

Ví dụ lịch ingest:
- CDC: liên tục (độ trễ 1-2 phút).
- Kafka: liên tục.
- CSV refunds: quét file mới mỗi 10 phút.

Data Engineer làm gì:
- Tạo pipeline ingest idempotent.
- Gắn metadata `_ingested_at`, `_source_file`.
- Thiết lập checkpoint để không đọc trùng.

## 3) Storage
Lưu trữ theo lớp:
- Bronze:
- `bronze.orders_cdc`
- `bronze.payments_cdc`
- `bronze.clickstream_raw`
- `bronze.refunds_raw`

- Silver:
- `silver.orders_clean`
- `silver.payments_clean`
- `silver.refunds_clean`

- Gold:
- `gold.daily_revenue_by_store`
- `gold.daily_refund_rate`

Data Engineer làm gì:
- Chọn Delta table format.
- Quy định partition (ví dụ theo `business_date`).
- Quản lý retention/VACUUM/OPTIMIZE.

## 4) Processing
Biến đổi dữ liệu:
- Bronze -> Silver:
- Loại trùng `order_id`.
- Loại bản ghi `quantity <= 0`.
- Chuẩn hóa timezone.

- Silver -> Gold:
- Tính doanh thu theo ngày/cửa hàng.
- Tính tỷ lệ hoàn tiền.

Ví dụ SQL Gold:
```sql
SELECT
  business_date,
  store_id,
  SUM(net_amount) AS gross_revenue
FROM silver.orders_clean
GROUP BY business_date, store_id;
```

Data Engineer làm gì:
- Viết transform logic.
- Viết quality checks.
- Thiết kế backfill khi đổi business rule.

## 5) Serving
Nơi dữ liệu được tiêu thụ:
- Dashboard BI: đọc `gold.daily_revenue_by_store`.
- Team CRM: nhận segment khách hàng qua Reverse ETL.
- Team DS: lấy feature từ `silver`/`gold`.

Data Engineer làm gì:
- Thiết kế bảng phục vụ truy vấn nhanh.
- Quản lý semantic layer/view.
- Đảm bảo SLA cho data consumer.

## 6) Governance
Kiểm soát dữ liệu:
- Catalog: `omni`.
- Schema theo domain: `sales`, `finance`, `marketing`.
- Quyền:
- Analyst chỉ đọc Gold.
- Data Engineer đọc/ghi Bronze, Silver, Gold.

Ví dụ rule:
- Cột `customer_phone` bị mask với role Analyst.

Data Engineer làm gì:
- Gắn owner cho dataset.
- Quản lý quyền truy cập theo role.
- Theo dõi lineage từ dashboard -> gold -> silver -> source.

## 7) Observability
Theo dõi hệ thống:
- Metric runtime từng job.
- Freshness lag của bảng Gold.
- Duplicate rate ở Silver.
- Tỷ lệ job fail theo ngày.

Ngưỡng ví dụ:
- `gold.daily_revenue_by_store` phải xong trước `07:45`.
- Duplicate rate `< 0.1%`.
- MTTR `< 30 phút`.

Data Engineer làm gì:
- Tạo alert khi trễ SLA.
- Tạo dashboard vận hành pipeline.
- Viết runbook xử lý sự cố.

---

## Sơ đồ end-to-end cho case OmniShop
```text
MySQL/PostgreSQL/Kafka/CSV
           |
           v
      Ingestion (CDC + Auto Loader + Streaming)
           |
           v
      Bronze Delta Tables
           |
           v
   Silver Cleaning + Quality Checks
           |
           v
      Gold Business Metrics
           |
           v
   BI Dashboard / Reverse ETL / Data Science

Governance + Observability chạy xuyên suốt tất cả tầng.
```

---

## Theo dõi 1 đơn hàng đi qua 7 thành phần
Ví dụ đơn `OD-2026-000001`:
1. Tạo ở MySQL lúc `2026-03-30 09:12:05`.
2. CDC đẩy vào Bronze sau ~40 giây.
3. Silver loại trùng và chuẩn hóa timezone.
4. Gold cộng vào doanh thu ngày `2026-03-30`, cửa hàng `S01`.
5. Dashboard hiển thị sau 2 phút.
6. Lineage cho thấy bản ghi đến từ bảng nguồn `orders_oltp`.
7. Nếu job lỗi, alert gửi Slack/email cho on-call.

---

## Bảng mapping thành phần -> công nghệ (Databricks-centric)
| Thành phần | Công nghệ ví dụ |
| --- | --- |
| Sources | MySQL, PostgreSQL, Kafka, CSV on cloud storage |
| Ingestion | Auto Loader, Structured Streaming, CDC connector |
| Storage | Delta Lake (Bronze/Silver/Gold) |
| Processing | Spark SQL, PySpark, Databricks Workflows |
| Serving | Databricks SQL, BI Dashboard, Reverse ETL |
| Governance | Unity Catalog, row/column access policy |
| Observability | Job metrics, query history, alerting, runbook |

---

## Mini Lab trên lớp (45-60 phút)
1. Vẽ lại sơ đồ 7 thành phần cho OmniShop.
2. Chỉ ra rõ:
- Bảng nào là Bronze/Silver/Gold.
- Job nào là batch, job nào là stream.
3. Viết 3 quality checks cho `silver.orders_clean`.
4. Đề xuất 2 alert bắt buộc cho SLA 08:00.

## Output học sinh phải nộp
- `platform-diagram.pdf` (sơ đồ 7 thành phần).
- `component-mapping.md` (mapping thành phần -> tool -> owner).
- `quality-checks.sql` (ít nhất 3 rule).
- `sla-alert-plan.md` (ngưỡng + hành động khi fail).
