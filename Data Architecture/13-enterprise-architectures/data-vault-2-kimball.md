# 13.3 - Data Vault 2.0 + Kimball

## Mục tiêu bài học
- Hiểu vai trò khác nhau giữa Core Vault và Data Mart.
- Biết cách kết hợp Data Vault 2.0 với Kimball cho doanh nghiệp lớn.
- Đánh giá được trade-off giữa tốc độ ra báo cáo và khả năng audit.

## 1) Tại sao cần kết hợp hai mô hình
- Data Vault 2.0 mạnh về lưu lịch sử chi tiết, truy vết nguồn gốc, hấp thụ thay đổi nguồn.
- Kimball mạnh về lớp phục vụ BI: dễ hiểu, query nhanh, self-service tốt.

Kết hợp giúp có cả “độ tin cậy dữ liệu doanh nghiệp” và “khả năng tiêu thụ nghiệp vụ”.

## 2) Thành phần chính
### Data Vault 2.0
- Hub: business keys ổn định (ví dụ CustomerID, OrderID).
- Link: liên kết giữa các business keys.
- Satellite: thuộc tính thay đổi theo thời gian và metadata tải.

### Kimball
- Fact: metric giao dịch hoặc snapshot.
- Dimension: ngữ cảnh nghiệp vụ.
- Star schema: tối ưu truy vấn BI.

## 3) Sơ đồ tham chiếu
```text
Sources -> Staging -> Core Vault (Hub/Link/Sat) -> Business Vault (optional) -> Kimball Mart (Fact/Dim) -> BI
```

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Tập đoàn bán lẻ đa quốc gia:
- 18 hệ thống nguồn.
- 1.2 tỷ giao dịch/tháng.
- Audit lưu lịch sử 7 năm.
- BI cần 200 dashboard cho Sales/Finance/Supply.

### Cách triển khai
- Core Vault:
- Nạp tất cả business keys + lịch sử đầy đủ từ 18 nguồn.
- Lưu load timestamp, record source, hash diff để audit.

- Kimball Mart:
- Tạo `fact_sales_daily`, `dim_customer`, `dim_product`, `dim_store`.
- Dùng SCD2 cho `dim_customer` và `dim_product`.

Kết quả:
- Team audit truy vết nguồn gốc đầy đủ.
- Team BI có schema dễ dùng, query ổn định cho dashboard.

## 5) Ưu điểm
- Vừa đáp ứng governance/audit, vừa phục vụ báo cáo nhanh.
- Chịu được thay đổi cấu trúc từ nguồn tốt hơn mô hình mart trực tiếp.
- Giảm rủi ro “đập đi xây lại” khi hệ nguồn mở rộng.

## 6) Hạn chế
- Lớp kiến trúc nhiều tầng, thời gian triển khai ban đầu dài hơn.
- Cần đội ngũ hiểu cả Data Vault và dimensional modeling.
- Nếu governance kém, dễ sinh quá nhiều bảng trung gian khó vận hành.

## 7) Khi nên dùng
- Doanh nghiệp lớn, nhiều hệ thống nguồn.
- Yêu cầu audit/lineage/retention cao.
- Có nhu cầu BI self-service quy mô lớn.

## 8) Khi không nên dùng
- Startup nhỏ, một vài nguồn dữ liệu đơn giản.
- Nhu cầu chỉ vài dashboard, không có yêu cầu audit khắt khe.
- Team chưa có nguồn lực vận hành mô hình nhiều lớp.

## 9) Checklist quyết định
- Có yêu cầu truy vết dữ liệu tới từng nguồn không?
- Có yêu cầu lưu lịch sử nhiều năm không?
- Có nhu cầu phục vụ BI diện rộng không?
- Team có đủ năng lực mô hình hóa nhiều lớp không?
- Có tiêu chuẩn naming/versioning/lineage rõ chưa?

## 10) Gợi ý triển khai trên Databricks
- Bronze/Staging: ingest raw + CDC.
- Silver/Core Vault: xây Hub/Link/Satellite bằng Delta + Jobs.
- Gold/Kimball: fact/dimension cho SQL Warehouse.
- Governance: Unity Catalog + lineage + row/column level security.

## 11) Bài tập
1. Thiết kế mô hình cho công ty bảo hiểm:
- 9 nguồn dữ liệu.
- Lịch sử hợp đồng 10 năm.
- Dashboard KPI kinh doanh theo vùng.
2. Nêu rõ bảng nào vào Core Vault, bảng nào vào Kimball Mart.
