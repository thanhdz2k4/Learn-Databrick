# Giáo trình Data Architecture cho Data Engineer

Tài liệu được thiết kế theo hướng học từ nền tảng đến triển khai dự án thực tế. Mỗi bài học là một file riêng để học sinh dễ đọc, dễ ôn, và dễ dạy theo từng buổi.

## Đối tượng học
- Sinh viên mới học Data Engineering.
- Data Analyst muốn chuyển sang vai trò Data Engineer.
- Kỹ sư đã biết SQL/Python cơ bản và muốn nắm kiến trúc dữ liệu bài bản.

## Kết quả sau khóa học
- Hiểu rõ các thành phần của một data platform hiện đại.
- Chọn được kiến trúc xử lý phù hợp: batch, streaming, lambda, kappa, medallion.
- Thiết kế được luồng dữ liệu từ ingestion đến BI/ML.
- Xây được pipeline có data quality, governance, security và cost control.
- Hoàn thành một capstone có tài liệu kiến trúc và tiêu chí vận hành.

## Thứ tự học đề xuất
1. [00-study-plan.md](00-study-plan.md)
2. [01-data-architecture-fundamentals.md](01-data-architecture-fundamentals.md)
3. [02-data-platform-components.md](02-data-platform-components.md)
4. [03-processing-patterns-batch-streaming.md](03-processing-patterns-batch-streaming.md)
5. [04-storage-and-table-formats.md](04-storage-and-table-formats.md)
6. [05-data-modeling-kimball-datavault.md](05-data-modeling-kimball-datavault.md)
7. [06-pipeline-design-and-orchestration.md](06-pipeline-design-and-orchestration.md)
8. [07-governance-security-data-quality.md](07-governance-security-data-quality.md)
9. [08-scalability-performance-cost.md](08-scalability-performance-cost.md)
10. [09-reference-architectures-by-scenario.md](09-reference-architectures-by-scenario.md)
11. [10-capstone-project.md](10-capstone-project.md)
12. [11-quiz-and-answer-key.md](11-quiz-and-answer-key.md)
13. [12-glossary.md](12-glossary.md)
14. [13-enterprise-architectures-lambda-kappa-inmon-mesh-cdc.md](13-enterprise-architectures-lambda-kappa-inmon-mesh-cdc.md)
15. [13-enterprise-architectures/README.md](13-enterprise-architectures/README.md)

## Cách dùng bộ tài liệu trên lớp
- Mỗi buổi học: 60 phút lý thuyết + 30 phút bài tập tình huống + 30 phút thực hành.
- Kết thúc mỗi module: học sinh nộp 1 artifact ngắn (sơ đồ, SQL, checklist, quyết định kiến trúc).
- Sau module 10: chốt đề tài capstone.
- Module 11 dùng để ôn tập và tự đánh giá trước khi bảo vệ capstone.

## Artifact học sinh cần nộp
- Architecture Decision Record (ADR) ngắn cho mỗi quyết định quan trọng.
- Sơ đồ data flow cho hệ thống.
- Data contract cho một bảng quan trọng.
- Bộ dashboard SLA/SLO cho pipeline.
- Tài liệu capstone đầy đủ theo mẫu ở module 10.

## Mẫu tài liệu để dùng ngay
- [templates/ADR-template.md](templates/ADR-template.md)
- [templates/data-contract-template.md](templates/data-contract-template.md)
- [templates/incident-runbook-template.md](templates/incident-runbook-template.md)
