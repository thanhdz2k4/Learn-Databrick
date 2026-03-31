# 13.4 - Inmon EDW (Hub-and-Spoke)

## Mục tiêu bài học
- Hiểu kiến trúc Inmon EDW chuẩn hóa tập trung trước, data mart sau.
- Biết điểm mạnh của mô hình này trong môi trường doanh nghiệp truyền thống.
- Biết khi nào Inmon phù hợp hơn Kimball-first.

## 1) Inmon EDW là gì
Inmon EDW theo triết lý:
- Xây Enterprise Data Warehouse chuẩn hóa (thường 3NF) làm “hub”.
- Từ hub, tạo các data mart theo từng phòng ban hoặc use case (“spoke”).

## 2) Sơ đồ tổng quan
```text
Sources -> Staging -> Enterprise Data Warehouse (Normalized Core) -> Department Data Marts -> BI
```

## 3) Bản chất thiết kế
- Hub (EDW core):
- Mô hình dữ liệu chuẩn hóa để giảm trùng lặp, tăng nhất quán.

- Spoke (Data marts):
- Biến đổi từ EDW để phục vụ truy vấn nhanh cho Finance, Sales, Risk, HR.

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Ngân hàng:
- 25 hệ thống nguồn (core banking, thẻ, internet banking, CRM).
- 15 TB dữ liệu mới mỗi ngày.
- Yêu cầu báo cáo quản trị rủi ro theo chuẩn kiểm toán.

### Cách triển khai
- EDW chuẩn hóa ở tầng trung tâm:
- Customer, Account, Transaction, Product, Branch.

- Data mart theo khối:
- Mart Risk, Mart Compliance, Mart Retail Sales.

Kết quả:
- Tính nhất quán dữ liệu toàn ngân hàng cao.
- Báo cáo cơ quan quản lý có chung định nghĩa dữ liệu.

## 5) Ưu điểm
- Tập trung chuẩn hóa dữ liệu ở cấp doanh nghiệp.
- Giảm xung đột định nghĩa dữ liệu giữa các phòng ban.
- Mạnh về governance trong tổ chức có quy trình chặt.

## 6) Hạn chế
- Thời gian đạt “giá trị đầu tiên” thường chậm hơn kiến trúc mart-first.
- Thiết kế mô hình chuẩn hóa lớn tốn nhân lực chuyên sâu.
- Nếu quá cứng nhắc có thể làm giảm tốc độ đáp ứng thay đổi nghiệp vụ.

## 7) Khi nên dùng
- Doanh nghiệp lớn, yêu cầu thống nhất dữ liệu toàn tổ chức.
- Lĩnh vực tài chính, bảo hiểm, viễn thông, khu vực nhà nước.
- Cần quản trị dữ liệu theo chuẩn kiểm toán cao.

## 8) Khi không nên dùng
- Startup cần ra sản phẩm phân tích nhanh.
- Nhu cầu báo cáo thay đổi liên tục và time-to-market là ưu tiên số 1.
- Tổ chức chưa sẵn sàng đầu tư governance và modeling dài hạn.

## 9) Checklist quyết định
- Mức độ quan trọng của dữ liệu chuẩn hóa toàn doanh nghiệp là bao nhiêu?
- Có yêu cầu báo cáo tuân thủ và kiểm toán định kỳ không?
- Có đủ đội ngũ data modeler cho normalized EDW không?
- Có chấp nhận thời gian triển khai ban đầu dài hơn không?
- Có kế hoạch tách mart theo nhu cầu phòng ban rõ chưa?

## 10) Gợi ý triển khai trên Databricks
- Bronze/Silver cho ingest và chuẩn hóa ban đầu.
- EDW core có thể đặt ở Silver/Gold normalized zone.
- Từ core tạo marts theo domain phục vụ Databricks SQL.
- Dùng Unity Catalog để quản lý quyền truy cập theo tầng dữ liệu.

## 11) Bài tập
1. Thiết kế Inmon EDW cho công ty viễn thông:
- 12 hệ thống nguồn.
- Báo cáo doanh thu và chất lượng mạng cho 5 khối nghiệp vụ.
2. Chỉ ra bảng nào thuộc hub, bảng nào thuộc từng spoke mart.
