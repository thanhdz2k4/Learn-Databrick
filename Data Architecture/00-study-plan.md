# 00 - Study Plan và Cách Học

## Mục tiêu module
- Biết lộ trình học trong 8 tuần.
- Biết cách tự học và cách nộp bài để không học vẹt.
- Chốt được bộ công cụ cần cài đặt.

## Kế hoạch 8 tuần
| Tuần | Nội dung chính | Output bắt buộc |
| --- | --- | --- |
| 1 | Module 01 + 02 | Sơ đồ thành phần data platform của một công ty giả định |
| 2 | Module 03 | Bảng so sánh batch/streaming/lambda/kappa cho 3 tình huống |
| 3 | Module 04 | Đề xuất định dạng bảng và chiến lược partition |
| 4 | Module 05 | Star schema và SCD2 cho bài toán bán lẻ |
| 5 | Module 06 | DAG pipeline và kế hoạch retry/backfill |
| 6 | Module 07 | Data quality rulebook + phân quyền truy cập |
| 7 | Module 08 + 09 + 13 | Kiến trúc doanh nghiệp (Inmon, Mesh, CDC) và tối ưu chi phí |
| 8 | Module 10 + 11 | Bảo vệ capstone + quiz tổng kết |

## Cách học mỗi buổi
1. Đọc trước module (20-30 phút).
2. Tóm tắt lý thuyết trên lớp (10 phút).
3. Thảo luận tình huống theo nhóm (20 phút).
4. Làm bài thực hành trên máy (40-60 phút).
5. Nộp artifact cuối buổi (10 phút).

## Kỷ luật học để đạt hiệu quả
- Mỗi quyết định kiến trúc phải trả lời đủ 3 câu hỏi:
- Vấn đề gì?
- Có phương án nào khác?
- Trade-off là gì?

- Không chấp nhận trả lời kiểu “vì công ty khác làm vậy”.
- Luôn định nghĩa grain và freshness trước khi modeling.
- Luôn có rollback/backfill plan trước khi deploy pipeline.

## Điều kiện đầu vào
- SQL: SELECT, JOIN, GROUP BY, window function.
- Python: function, list/dict, exception handling.
- Git: clone, branch, commit, push.
- Hiểu cơ bản về cloud storage và API.

## Công cụ đề xuất
- Notebook: Databricks / Jupyter.
- SQL editor: Databricks SQL / DBeaver.
- Diagram: Draw.io / Excalidraw.
- Version control: Git + GitHub.

## Tiêu chí đạt module
- Dùng đúng thuật ngữ.
- Giải thích được lý do chọn kiến trúc.
- Có artifact rõ ràng, đọc là hiểu.
- Có risk list và cách giảm rủi ro.
