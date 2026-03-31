# 13.1 - Lambda Architecture

## Mục tiêu bài học
- Hiểu cấu trúc 3 lớp của Lambda Architecture.
- Biết khi nào nên dùng Lambda thay vì Batch-only hoặc Kappa.
- Thiết kế được luồng dữ liệu Lambda cho một bài toán thực tế.

## 1) Lambda Architecture là gì
Lambda là kiến trúc kết hợp hai đường xử lý:
- Batch layer: xử lý toàn bộ dữ liệu lịch sử, cho kết quả chính xác cao.
- Speed layer: xử lý dữ liệu mới đến theo thời gian thực hoặc gần thời gian thực.
- Serving layer: hợp nhất kết quả từ batch và speed để phục vụ BI/API.

## 2) Vì sao tồn tại Lambda
Trong nhiều hệ thống, doanh nghiệp cần đồng thời:
- Dashboard cập nhật nhanh theo phút.
- Số liệu chốt cuối ngày chính xác để kế toán/đối soát.

Lambda giải quyết mâu thuẫn này bằng cách tách hai mục tiêu tốc độ và độ chính xác ra hai pipeline.

## 3) Sơ đồ tổng quan
```text
Sources (DB, App, Logs)
        |
        +--> Batch Layer (Data Lake + Batch Compute) ------+
        |                                                   |
        +--> Speed Layer (Stream Compute) ------------------+--> Serving Layer --> BI/API
```

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Ứng dụng giao hàng:
- 12 triệu sự kiện/ngày.
- Dashboard theo dõi trạng thái đơn hàng mỗi 30 giây.
- Đối soát doanh thu chuẩn cho tài chính lúc 07:00 sáng hôm sau.

### Cách dùng Lambda
- Speed layer:
- Nhận event mới và cập nhật KPI realtime trong 30-60 giây.

- Batch layer:
- Chạy lúc 01:00 và 05:00 để recompute toàn bộ ngày D-1.
- Sửa sai do duplicate event, late event, out-of-order event.

- Serving layer:
- Từ 00:00-06:59: ưu tiên số liệu speed layer (gần realtime).
- Sau 07:00: chuyển sang số liệu batch layer (chính xác chốt sổ).

## 5) Ưu điểm
- Vừa có tốc độ gần realtime vừa giữ độ chính xác cao.
- Có khả năng sửa sai lịch sử bằng batch recompute.
- Giảm rủi ro báo cáo sai khi dữ liệu stream nhiễu.

## 6) Hạn chế
- Hai code path dễ phát sinh duplicate logic.
- Chi phí vận hành cao hơn do duy trì hai pipeline.
- Kiểm thử và governance phức tạp hơn.

## 7) Khi nào nên dùng
- Bắt buộc cả realtime và đối soát chính xác.
- Hạ tầng stream đã có nhưng chưa đủ tin cậy để stream-only.
- Tổ chức chấp nhận thêm chi phí để giảm rủi ro sai số.

## 8) Khi nào không nên dùng
- Chỉ cần báo cáo theo ngày hoặc theo giờ.
- Team nhỏ chưa đủ năng lực vận hành hai pipeline song song.
- Không có nhu cầu chốt số chính xác theo chuẩn tài chính.

## 9) Lỗi thiết kế thường gặp
- Viết business logic khác nhau giữa speed và batch.
- Không định nghĩa rõ “nguồn sự thật cuối cùng” theo mốc thời gian.
- Không có cơ chế reconcile giữa hai lớp.

## 10) Checklist quyết định
- Có yêu cầu realtime dưới 1 phút không?
- Có yêu cầu đối soát tài chính chính xác cuối ngày không?
- Team có đủ năng lực vận hành 2 pipeline không?
- Có kế hoạch reconcile speed vs batch không?
- Có ngân sách cho compute + monitoring tăng thêm không?

## 11) Gợi ý triển khai trên Databricks
- Speed layer: Structured Streaming + Delta tables.
- Batch layer: Jobs theo lịch + Delta recomputation.
- Serving layer: Gold tables + SQL Warehouse + dashboard switch logic theo cutoff time.

## 12) Bài tập
1. Thiết kế Lambda cho bài toán ngân hàng theo dõi giao dịch gian lận:
- Alert trong 10 giây.
- Chốt doanh thu phí giao dịch cuối ngày.
2. Vẽ sơ đồ và nêu rõ đâu là speed result, đâu là batch-corrected result.
