# 12 - Glossary (Từ Điển Thuật Ngữ)

## A
- ACID: Tập tính chất giao dịch (Atomicity, Consistency, Isolation, Durability).
- ADR: Architecture Decision Record, tài liệu ghi lại quyết định kiến trúc.

## B
- Batch processing: Xử lý dữ liệu theo lô, theo lịch.
- Backfill: Chạy bù dữ liệu quá khứ khi bị thiếu hoặc đổi logic.

## C
- CDC: Change Data Capture, bắt thay đổi từ hệ thống nguồn.
- Catalog: Nơi quản lý metadata của dataset.
- Compaction: Gộp file nhỏ thành file lớn hơn để query nhanh hơn.

## D
- Data Contract: Cam kết giữa bên cung cấp và bên sử dụng dữ liệu.
- Data Lake: Kho lưu dữ liệu đa dạng trên object storage.
- Data Mart: Lớp dữ liệu phục vụ 1 nhóm nghiệp vụ cụ thể.
- Data Mesh: Mô hình tổ chức dữ liệu theo domain ownership.
- Data Vault 2.0: Kiểu modeling ưu tiên lịch sử và audit với Hub/Link/Satellite.
- Dimension: Bảng mô tả bối cảnh (khách hàng, sản phẩm, thời gian...).

## E
- ELT: Extract, Load, Transform.
- ETL: Extract, Transform, Load.
- Error Budget: Mức lỗi chấp nhận được trong kỳ để vẫn đạt SLO.
- Event-Driven Architecture: Kiến trúc xử lý dựa trên sự kiện phát sinh.

## F
- Fact table: Bảng chứa metric và khóa liên kết đến dimension.
- Freshness: Mức độ cập nhật gần với thời gian thực.

## G
- Governance: Quản trị dữ liệu gồm policy, ownership, quality, security.
- Grain: Định nghĩa chi tiết cho 1 dòng trong bảng fact.

## I
- Idempotency: Chạy lại nhiều lần vẫn cho kết quả đúng và ổn định.
- Inmon EDW: Kiến trúc enterprise data warehouse chuẩn hóa tập trung trước, sau đó tách data mart.
- Incremental load: Chỉ nạp phần dữ liệu mới/thay đổi.

## K
- Kappa Architecture: Kiến trúc xử lý stream làm trục chính.
- Kimball: Phương pháp modeling theo star schema phục vụ BI.

## L
- Lambda Architecture: Kết hợp batch layer và speed layer.
- Lineage: Dấu vết dữ liệu đi từ đâu đến đâu.

## M
- Medallion: Chia lớp dữ liệu bronze -> silver -> gold.
- Metadata: Dữ liệu mô tả dữ liệu (schema, owner, lineage...).

## O
- OLAP: Xử lý phân tích.
- OLTP: Xử lý giao dịch vận hành hằng ngày.
- Orchestration: Điều phối thứ tự task và lịch chạy.

## P
- Partitioning: Chia dữ liệu thành nhóm để query nhanh hơn.
- PII: Personally Identifiable Information, dữ liệu nhận dạng cá nhân.

## R
- RPO: Mức mất dữ liệu tối đa chấp nhận khi sự cố.
- RTO: Thời gian phục hồi tối đa chấp nhận khi sự cố.

## S
- SCD: Slowly Changing Dimension.
- SLA: Cam kết dịch vụ với bên sử dụng.
- SLO: Mục tiêu dịch vụ nội bộ.
- Star Schema: 1 fact trung tâm + các dimension.

## T
- Time Travel: Đọc dữ liệu theo phiên bản/thời điểm quá khứ.

## U
- Upsert: Vừa insert bản ghi mới vừa update bản ghi cũ.
