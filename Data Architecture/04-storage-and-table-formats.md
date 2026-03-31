# 04 - Storage và Table Formats

## Mục tiêu module
- Hiểu sự khác nhau giữa row format và column format.
- Biết khi nào dùng Parquet, Delta, Iceberg, Hudi.
- Biết partitioning, clustering và xử lý small files.

## Row vs Column
- Row format (CSV, JSON): dễ ingest, đọc toàn bản ghi tốt, kém tối ưu cho analytics lớn.
- Column format (Parquet, ORC): nén tốt, đọc theo cột nhanh, phù hợp OLAP.

## Table formats hiện đại
| Format | Điểm mạnh | Điểm cần lưu ý |
| --- | --- | --- |
| Parquet thuần | Đơn giản, phổ biến | Không có transaction log mặc định |
| Delta Lake | ACID, time travel, merge/upsert | Mạnh trong hệ sinh thái Databricks/Spark |
| Apache Iceberg | Mở rộng tốt, đa engine | Cần governance đồng bộ |
| Apache Hudi | Upsert/CDC mạnh | Vận hành có thể phức tạp hơn |

## Vì sao transaction log quan trọng
- Giữ nhất quán khi nhiều job ghi đồng thời.
- Cho phép rollback/time travel.
- Hỗ trợ schema evolution có kiểm soát.

## Partition strategy
Nguyên tắc:
- Partition theo cột hay được lọc và có cardinality vừa phải.
- Tránh partition quá nhỏ (quá nhiều file con).
- Tránh partition quá lớn (không cắt dữ liệu hiệu quả).

Ví dụ:
- Nên: `event_date`, `country`.
- Không nên: `user_id` (cardinality quá cao).

## Clustering/Z-order (nếu nền tảng hỗ trợ)
- Dùng khi query thường lọc theo nhiều cột.
- Giúp dữ liệu gần nhau hơn về mặt vật lý.
- Không thay thế partition, mà bổ trợ cho partition.

## Small files problem
Dấu hiệu:
- Hàng chục nghìn file nhỏ trong 1 table.
- Query chậm dù partition đúng.

Khắc phục:
- Coalesce/repartition trước khi ghi.
- Chạy optimize/compaction định kỳ.
- Điều chỉnh tần suất micro-batch hợp lý.

## Bài tập trên lớp
1. Cho 3 bảng:
- `transaction_event` (2 tỷ dòng/ngày),
- `customer_profile` (20 triệu dòng),
- `product_catalog` (100 nghìn dòng).
2. Đề xuất format + partition cho từng bảng.
3. Nếu xuất hiện small files, đề xuất runbook 5 bước.

## Output học sinh phải nộp
- 1 bảng `storage-decision-matrix` gồm:
- data volume,
- update pattern,
- format,
- partition,
- maintenance job.
