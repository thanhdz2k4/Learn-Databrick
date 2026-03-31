# 03 - Processing Patterns: Batch, Streaming, Lambda, Kappa

## Mục tiêu module
- Biết điểm mạnh/yếu của batch và streaming.
- Hiểu rõ Lambda Architecture và Kappa Architecture.
- Biết rằng Medallion là mô hình phân lớp dữ liệu, không đối lập với Lambda/Kappa.

## Batch vs Streaming
| Tiêu chí | Batch | Streaming |
| --- | --- | --- |
| Độ trễ | Phút đến ngày | Giây đến phút |
| Độ phức tạp vận hành | Thấp hơn | Cao hơn |
| Chi phí duy trì | Ổn định | Dễ tăng nhanh nếu thiết kế kém |
| Phù hợp | Báo cáo định kỳ, đối soát | Cảnh báo realtime, sản phẩm event-driven |

## 4 pattern phổ biến
1. Batch-first architecture:
- Đơn giản, dễ vận hành, hợp BI truyền thống.

2. Streaming-first architecture:
- Tập trung event, phù hợp sản phẩm cần phản hồi nhanh.

3. Lambda Architecture:
- Kết hợp batch layer + speed layer.
- Ưu điểm: vừa chính xác (recompute bằng batch) vừa gần realtime (speed layer).
- Nhược điểm: phải duy trì 2 luồng xử lý, dễ duplicate logic.

4. Kappa Architecture:
- Chỉ dùng stream làm trục chính, có thể replay event log để tái xử lý.
- Ưu điểm: đơn giản hơn Lambda vì 1 code path.
- Nhược điểm: yêu cầu hạ tầng streaming và event log đủ mạnh.

## Khi nào chọn Lambda hay Kappa
| Bối cảnh | Ưu tiên |
| --- | --- |
| Hệ thống đã có batch mạnh, cần thêm realtime nhanh | Lambda |
| Nền tảng event đã tốt, muốn đơn giản code path | Kappa |
| Cần đối soát tài chính chặt + realtime dashboard | Lambda (hoặc Kappa + batch reconciliation) |
| Team nhỏ, mới bắt đầu | Batch-first rồi nâng cấp dần |

## Medallion nằm ở đâu
- Medallion là cách chia lớp dữ liệu:
- Bronze: raw as-is.
- Silver: cleaned/validated.
- Gold: curated/business-ready.

- Medallion có thể chạy trên batch hoặc streaming.
- Vì vậy:
- Trục 1: mô hình phân lớp chất lượng dữ liệu (Medallion).
- Trục 2: kiểu xử lý theo thời gian (Batch/Lambda/Kappa).

## Event time và late data
- Streaming cần phân biệt `event_time` và `processing_time`.
- Phải có watermark để xử lý dữ liệu đến muộn.
- Không xử lý late data đúng cách sẽ gây sai KPI.

## Bài tập tình huống
Tình huống: Ứng dụng giao hàng cần:
- cập nhật vị trí tài xế mỗi 10 giây,
- báo cáo doanh thu mỗi 1 giờ,
- đối soát cuối ngày cho kế toán.

Yêu cầu:
1. Chọn kiến trúc (Lambda hoặc Kappa + Medallion).
2. Giải thích trade-off.
3. Vẽ data flow 1 trang.

## Output học sinh phải nộp
- Decision note 1 trang gồm:
- Kiến trúc chọn.
- Lý do.
- Rủi ro.
- Kế hoạch giảm rủi ro.
