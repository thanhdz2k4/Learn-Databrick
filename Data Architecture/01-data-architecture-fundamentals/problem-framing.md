# Problem Framing - Báo cáo doanh thu ngày cho chuỗi bán lẻ

## 1) Business goal
- Cung cấp dashboard doanh thu theo cửa hàng cho Ban vận hành và Tài chính trước 08:00 mỗi ngày.
- Theo dõi 3 chỉ số chính:
- `gross_revenue`
- `order_count`
- `avg_order_value`

## 2) Scope dữ liệu
- Hệ thống nguồn:
- POS transactions (giao dịch bán hàng)
- CRM customers (thông tin khách hàng)
- Product master (danh mục sản phẩm)

- Phạm vi báo cáo module 01:
- Doanh thu theo ngày và theo cửa hàng từ bảng giao dịch POS.

## 3) SLA/SLO
- SLA với business:
- Dashboard có dữ liệu trước `08:00` hằng ngày.

- SLO nội bộ:
- 99% pipeline run hoàn tất trước `07:45`.
- Tỷ lệ bản ghi lỗi sau làm sạch < `0.5%`.

## 4) Định nghĩa metric
- `gross_revenue = SUM(quantity * unit_price * (1 - discount_pct))`
- `order_count = COUNT(DISTINCT transaction_id)`
- `avg_order_value = gross_revenue / order_count`

## 5) Assumptions
- `transaction_id` là duy nhất theo nghiệp vụ; nếu trùng thì lấy bản ghi mới nhất theo `txn_time`.
- `quantity` phải > 0, `unit_price` phải >= 0.
- Múi giờ tính báo cáo: `Asia/Ho_Chi_Minh`.
- Dữ liệu POS của ngày D được ingest đầy đủ trước 06:30 ngày D+1.
- Báo cáo ngày sử dụng `txn_time` đã chuẩn hóa timezone.

## 6) Rủi ro chính
- Trễ dữ liệu từ POS làm trễ SLA.
- Schema drift (ví dụ nguồn đổi kiểu `unit_price` từ numeric sang string).
- Tăng đột biến volume gây chậm job tổng hợp.

## 7) Tiêu chí nghiệm thu
- Pipeline chạy thành công và cập nhật bảng Gold trước 08:00.
- Các quality checks đều pass.
- Dashboard hiển thị đúng `gross_revenue` theo ngày/cửa hàng.
