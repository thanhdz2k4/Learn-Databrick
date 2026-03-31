# 13.2 - Kappa Architecture

## Mục tiêu bài học
- Hiểu triết lý “stream-first” của Kappa.
- Biết khác biệt cốt lõi giữa Kappa và Lambda.
- Thiết kế được pipeline replay để xử lý thay đổi logic.

## 1) Kappa Architecture là gì
Kappa là kiến trúc chỉ dùng một luồng xử lý stream làm trục chính.
Khi cần tính lại dữ liệu lịch sử, hệ thống replay lại event log thay vì dùng batch layer riêng.

## 2) Sơ đồ tổng quan
```text
Sources -> Event Log (Kafka/Event Hub/PubSub) -> Stream Processing -> Serving Tables -> BI/API
                           ^
                           |
                      Replay when needed
```

## 3) Ý tưởng cốt lõi
- Một code path cho cả realtime và backfill.
- Event log là “nguồn sự thật” có thể replay.
- Không duy trì riêng batch pipeline như Lambda.

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Nền tảng thương mại điện tử:
- 20 triệu events/ngày.
- Cần dashboard hành vi người dùng cập nhật mỗi 15 giây.
- Hàng tháng thay đổi cách tính “active user”.

### Cách dùng Kappa
- Stream job tính metric theo logic hiện tại.
- Khi định nghĩa “active user” đổi:
- Deploy phiên bản logic mới.
- Replay lại event log 30 ngày gần nhất.
- Ghi lại bảng serving mới.

Kết quả:
- Không phải maintain batch pipeline riêng.
- Backfill vẫn làm được qua replay.

## 5) Ưu điểm
- Giảm duplicate logic vì chỉ có một pipeline chính.
- Dễ đồng nhất giữa online metric và historical metric.
- Phù hợp hệ thống event-native.

## 6) Hạn chế
- Phụ thuộc mạnh vào hạ tầng event log giữ dữ liệu đủ lâu.
- Replay khối lượng lớn có thể tốn tài nguyên và thời gian.
- Yêu cầu quản trị version logic và state rất chặt.

## 7) Khi nào nên dùng
- Doanh nghiệp đã có nền tảng event streaming mạnh.
- Team có kỹ năng stream processing tốt.
- Nhu cầu thay đổi logic thường xuyên và cần replay.

## 8) Khi nào không nên dùng
- Nguồn dữ liệu chủ yếu là batch file/OLTP snapshot.
- Không có khả năng lưu/replay event dài ngày.
- Team chưa có kinh nghiệm xử lý stream stateful.

## 9) Lỗi thiết kế thường gặp
- Không lưu retention event đủ dài cho replay.
- Không version hóa schema và logic transform.
- Không thiết kế idempotency khi replay.

## 10) Checklist quyết định
- Event log có lưu được 30-90 ngày không?
- Có cơ chế replay có kiểm soát không?
- Có quan sát được lag, throughput, failure theo thời gian không?
- Có governance cho schema evolution của event không?
- Team có năng lực debug stateful stream job không?

## 11) Gợi ý triển khai trên Databricks
- Ingest: Auto Loader/Kafka connector.
- Processing: Structured Streaming với checkpoint rõ ràng.
- Replay: chạy lại stream job theo mốc offset/time range.
- Serving: Delta Gold tables và materialized views.

## 12) Bài tập
1. Thiết kế Kappa cho hệ thống game online:
- KPI concurrent users mỗi 10 giây.
- Replay lại 14 ngày khi đổi luật tính DAU.
2. Mô tả rõ dữ liệu nào cần retention để replay không mất dữ liệu.
