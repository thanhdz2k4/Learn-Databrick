# 11 - Quiz và Đáp Án

## Phần A - Trắc nghiệm (chọn 1 đáp án đúng)
1. Mục tiêu chính của data architecture là gì?
A. Vẽ sơ đồ đẹp
B. Tối đa hóa số lượng công nghệ
C. Đảm bảo dữ liệu đi đúng, an toàn, mở rộng được
D. Loại bỏ hoàn toàn vai trò con người

2. Yếu tố nào KHÔNG thuộc nhóm phi chức năng?
A. Reliability
B. Security
C. Màu sắc dashboard
D. Scalability

3. Kiến trúc nào phù hợp nhất cho báo cáo doanh thu theo ngày với team nhỏ?
A. Batch-first
B. Streaming-first
C. Lambda bắt buộc
D. Event sourcing đầy đủ

4. Medallion là:
A. Công cụ orchestration
B. Kiểu table format
C. Cách chia lớp chất lượng dữ liệu
D. Công cụ BI

5. Định dạng nào tối ưu phân tích cột?
A. CSV
B. JSON
C. Parquet
D. TXT

6. SCD2 dùng để:
A. Xóa dữ liệu cũ
B. Giữ lịch sử thay đổi dimension
C. Tăng tốc độ query bằng cache
D. Gộp tất cả dimension vào fact

7. Orchestrator có vai trò:
A. Lưu trữ object storage
B. Điều phối dependency và schedule
C. Thay thế processing engine
D. Thay thế catalog

8. Rule quality “uniqueness” kiểm tra:
A. Null value
B. Giá trị trong range
C. Khóa trùng lặp
D. Dữ liệu đến đúng hạn

9. Khi có small files nghiêm trọng, hành động ưu tiên:
A. Tăng gấp đôi worker ngay
B. Chạy compaction/optimize
C. Tắt data quality
D. Xóa partition

10. Error budget dùng để:
A. Bỏ qua monitoring
B. Định lượng mức lỗi chấp nhận được
C. Tăng SLA vô hạn
D. Giảm vai trò on-call

## Phần B - Câu hỏi ngắn
1. Phân biệt batch và streaming theo 3 tiêu chí.
2. Vì sao grain quan trọng trong data modeling?
3. Nếu stakeholder đổi schema đột ngột, bạn xử lý thế nào để tránh vỡ pipeline?
4. Hãy viết 5 mục trong 1 data contract tối thiểu.
5. Nếu dashboard trễ 2 giờ so với SLA, bạn sẽ kiểm tra gì trước?

## Đáp án Phần A
1. C
2. C
3. A
4. C
5. C
6. B
7. B
8. C
9. B
10. B

## Gợi ý chấm Phần B (thang 10 điểm/câu)
- Câu 1:
- Nêu được độ trễ, độ phức tạp vận hành, và chi phí: 10 điểm.
- Thiếu 1 ý: 7-8 điểm.

- Câu 2:
- Nêu rõ grain quyết định ý nghĩa 1 dòng fact và ảnh hưởng metric: 10 điểm.

- Câu 3:
- Có version schema + compatibility + test + rollback: 10 điểm.

- Câu 4:
- Có owner, schema version, SLA, quality threshold, change policy: 10 điểm.

- Câu 5:
- Ưu tiên kiểm tra pipeline status, input freshness, quality gate, dependency: 10 điểm.
