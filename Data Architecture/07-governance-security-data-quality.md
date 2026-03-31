# 07 - Governance, Security và Data Quality

## Mục tiêu module
- Hiểu governance không chỉ là cấp quyền.
- Biết đặt data quality rules theo 6 nhóm.
- Xây được data contract tối thiểu cho bảng quan trọng.

## Governance framework cơ bản
1. Ownership:
- Mỗi data product phải có owner rõ.

2. Metadata:
- Có data catalog, mô tả cột, lineage.

3. Access control:
- Role-based hoặc attribute-based access, nguyên tắc least privilege.

4. Lifecycle:
- Retention, archive, delete theo chính sách.

## Security checklist
- Mã hóa dữ liệu khi lưu và khi truyền.
- Tách role dev/test/prod.
- Không hardcode secret trong code.
- Masking/tokenization cho PII.
- Audit log bắt buộc cho truy cập dữ liệu nhạy cảm.

## 6 nhóm data quality rule
1. Completeness: tỷ lệ null.
2. Uniqueness: khóa chính trùng lặp.
3. Validity: đúng domain/range.
4. Consistency: logic giữa các cột.
5. Timeliness: đến đúng hạn SLA.
6. Accuracy: đối chiếu với hệ thống gốc.

## Data contract mẫu tối thiểu
- Dataset name và owner.
- Schema version.
- Freshness SLA.
- Quality thresholds.
- Breaking change policy.
- Contact khi sự cố.

## Maturity model ngắn
| Mức | Mô tả |
| --- | --- |
| 1 | Không có catalog, quality check thủ công |
| 2 | Có catalog cơ bản, có một vài check |
| 3 | Có contract, check tự động, có alert |
| 4 | Quality vận hành theo SLO và trend dashboard |

## Bài tập trên lớp
1. Tạo data contract cho bảng `sales_order`.
2. Viết 10 quality rule (SQL hoặc pseudo SQL).
3. Định nghĩa 3 mức severity: critical, major, minor.
4. Chốt quy trình xử lý sự cố dữ liệu trong 30 phút đầu.

## Output học sinh phải nộp
- 1 file `data-contract-sales-order.md`.
- 1 file `quality-rules.sql` (hoặc pseudo SQL).
- 1 runbook xử lý sự cố data quality.
