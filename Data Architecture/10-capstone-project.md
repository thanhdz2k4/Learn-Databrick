# 10 - Capstone Project

## Mục tiêu module
- Tổng hợp toàn bộ kiến thức để thiết kế hệ thống thực tế.
- Trình bày được quyết định kiến trúc dưới góc nhìn kỹ thuật và kinh doanh.

## Đề bài capstone
Thiết kế data platform cho công ty bán lẻ đa kênh:
- Nguồn: POS, ecommerce, CRM, inventory.
- Yêu cầu:
- Dashboard doanh thu theo giờ.
- Báo cáo lợi nhuận theo ngày.
- Hỗ trợ dữ liệu cho gợi ý sản phẩm.
- Lưu lịch sử 5 năm, đáp ứng audit.

## Phạm vi bắt buộc
1. Architecture diagram end-to-end.
2. Processing pattern và lý do chọn.
3. Data model lớp serving (Kimball hoặc mô hình khác có lý do rõ).
4. Data quality và governance framework.
5. SLA/SLO + observability dashboard đề xuất.
6. Cost estimate cấp cao và chiến lược tối ưu.
7. Runbook sự cố cho 2 tình huống lỗi.

## Milestone đề xuất (2 tuần)
| Ngày | Milestone | Output |
| --- | --- | --- |
| 1-2 | Scope + assumptions | problem statement |
| 3-5 | Kiến trúc tổng quan | architecture diagram |
| 6-7 | Data model + contracts | model + contracts |
| 8-9 | Vận hành và quality | runbook + SLO |
| 10 | Tổng hợp | final deck + repo |

## Rubric chấm điểm (100 điểm)
- Problem framing: 15
- Architecture fit: 20
- Data modeling: 15
- Governance + security: 15
- Reliability + observability: 15
- Cost/performance strategy: 10
- Presentation quality: 10

## Lỗi thường gặp khi bảo vệ
- Thiếu assumptions rõ ràng.
- Có sơ đồ nhưng không có decision log.
- Nói “realtime” nhưng không định nghĩa độ trễ.
- Không có rollback/backfill plan.
- Không nêu ownership và operating model.

## Danh sách file cần nộp
- `capstone/01-problem-framing.md`
- `capstone/02-architecture-diagram.png`
- `capstone/03-decision-log.md`
- `capstone/04-data-model.md`
- `capstone/05-governance-quality.md`
- `capstone/06-slo-observability.md`
- `capstone/07-cost-plan.md`
- `capstone/08-runbook.md`
- `capstone/09-presentation.pdf`
