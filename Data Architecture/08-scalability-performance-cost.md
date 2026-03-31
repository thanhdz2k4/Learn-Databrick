# 08 - Scalability, Performance và Cost

## Mục tiêu module
- Hiểu mối liên hệ giữa hiệu năng và chi phí.
- Biết cách đặt baseline benchmark.
- Có checklist tối ưu trước khi tăng compute.

## Nguyên tắc cần nhớ
- Đo hiệu năng trước, tối ưu sau.
- Tối ưu data layout thường hiệu quả hơn tối ưu code quá sớm.
- Tăng scale theo bottleneck thật sự, không tăng theo cảm tính.

## Benchmark tối thiểu cần có
- Tổng dữ liệu xử lý (GB/TB).
- Tổng thời gian job.
- Cost mỗi lần chạy.
- Tỷ lệ task retry.
- Throughput (records/s) cho streaming.

## Thứ tự tối ưu đề xuất
1. Kiểm tra partition pruning có hoạt động không.
2. Giảm small files, chạy compaction.
3. Kiểm tra skew và shuffle lớn.
4. Tối ưu join strategy.
5. Sau cùng mới cân nhắc tăng cluster size.

## Kỹ thuật giảm chi phí
- Dùng auto-scaling và auto-termination.
- Tách compute cho ETL và BI.
- Chọn storage tier phù hợp lifecycle.
- Đặt ngân sách cảnh báo theo ngày/tuần.
- Chạy workload lớn vào khung giờ chi phí thấp (nếu cloud hỗ trợ).

## SLA, SLO, Error Budget
- SLA: cam kết với business.
- SLO: mục tiêu nội bộ để đạt SLA.
- Error budget: mức lỗi chấp nhận được trong kỳ.

Ví dụ:
- SLA: dashboard 8h sáng.
- SLO: 99% run xong trước 7h45.
- Error budget: tối đa 3 run/tháng bị trễ.

## Bài tập trên lớp
1. Cho 1 job ETL đang mất 90 phút và vượt ngân sách.
2. Lập kế hoạch tối ưu 2 vòng:
- Vòng 1 không tăng compute.
- Vòng 2 nếu vẫn không đạt mới tăng compute.
3. Dự tính chi phí trước/sau.

## Output học sinh phải nộp
- 1 file `performance-plan.md` gồm:
- Baseline.
- 5 action tối ưu.
- KPI kỳ vọng.
- Kế hoạch đo lại sau tối ưu.
