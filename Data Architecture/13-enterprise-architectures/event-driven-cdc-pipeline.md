# 13.6 - Event-Driven / CDC Pipeline

## Mục tiêu bài học
- Hiểu khác nhau giữa event-driven và CDC.
- Thiết kế luồng đồng bộ dữ liệu gần realtime từ OLTP sang phân tích.
- Biết các rủi ro kỹ thuật thường gặp và cách kiểm soát.

## 1) Event-Driven là gì
Event-driven là cách thiết kế hệ thống dựa trên sự kiện phát sinh:
- User tạo đơn hàng.
- Đơn hàng đổi trạng thái.
- Thanh toán thành công.

Mỗi sự kiện được phát lên message bus và downstream xử lý gần realtime.

## 2) CDC là gì
CDC (Change Data Capture) là kỹ thuật bắt thay đổi dữ liệu từ database nguồn:
- Insert,
- Update,
- Delete.

CDC cho phép đồng bộ liên tục thay vì full extract theo lô.

## 3) Sơ đồ tổng quan
```text
OLTP DB -> CDC Connector -> Event Bus/Log -> Stream Processing -> Bronze/Silver/Gold -> BI/API/ML
```

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Hệ thống thương mại điện tử:
- 5.5 triệu thay đổi bản ghi/ngày từ bảng Orders và Payments.
- Dashboard vận hành cần freshness dưới 2 phút.
- Hệ thống khuyến nghị cần sự kiện mới trong 30 giây.

### Cách triển khai
- CDC đọc binlog/transaction log từ MySQL/PostgreSQL.
- Đẩy event vào Kafka theo topic `orders_cdc`, `payments_cdc`.
- Stream job:
- Chuẩn hóa schema và deduplicate theo primary key + event time.
- Upsert vào Silver.
- Gold tổng hợp theo cửa sổ 1 phút cho dashboard.

Kết quả:
- Freshness thực tế ~40-90 giây.
- Giảm tải full load hàng giờ.

## 5) Ưu điểm
- Giảm độ trễ dữ liệu rất mạnh so với batch extraction.
- Giảm chi phí quét full bảng lớn.
- Hỗ trợ xây hệ thống phản ứng nhanh theo sự kiện.

## 6) Hạn chế
- Kiểm soát thứ tự và duplicate event phức tạp.
- Cần quản lý schema evolution chặt.
- Yêu cầu giám sát stream lag liên tục.

## 7) Rủi ro kỹ thuật chính
- Out-of-order event:
- Event đến sai thứ tự thời gian.

- Duplicate event:
- Một thay đổi có thể xuất hiện nhiều lần do retry.

- Late event:
- Event đến muộn làm lệch KPI cửa sổ thời gian.

- Schema drift:
- Thêm/đổi cột từ DB nguồn làm job hỏng nếu không tương thích.

## 8) Cách kiểm soát
- Dùng idempotent key cho upsert.
- Thiết lập watermark và chính sách xử lý late data.
- Version schema và kiểm tra compatibility.
- Theo dõi lag, throughput, error rate theo từng topic.

## 9) Checklist quyết định
- Có yêu cầu freshness dưới 5 phút không?
- Nguồn OLTP có hỗ trợ CDC ổn định không?
- Có hạ tầng message bus phù hợp không?
- Có quy trình xử lý duplicate/out-of-order/late events chưa?
- Có khả năng vận hành stream monitoring 24/7 chưa?

## 10) Gợi ý triển khai trên Databricks
- Ingest CDC events vào Bronze Delta bằng Structured Streaming.
- Silver xử lý merge/upsert theo business key.
- Gold tổng hợp theo cửa sổ thời gian và publish dashboard.
- Dùng Workflows + alert để giám sát lag và job health.

## 11) Bài tập
1. Thiết kế pipeline CDC cho bảng `orders` và `order_items`:
- Freshness yêu cầu dưới 2 phút.
- Volume 3 triệu thay đổi/ngày.
2. Mô tả chiến lược deduplicate và xử lý late events.
