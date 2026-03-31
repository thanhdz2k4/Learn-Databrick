# 09 - Reference Architectures by Scenario

## Mục tiêu module
- Biết map bài toán kinh doanh sang kiến trúc.
- Biết rằng không có “kiến trúc tốt nhất cho mọi nơi”.
- Biết cách viết Architecture Decision Record (ADR) ngắn.

## Scenario A - Startup BI (batch-first)
Điều kiện:
- Team 3-5 người.
- SLA theo ngày.
- Ưu tiên đơn giản và chi phí.

Kiến trúc đề xuất:
- Ingestion batch từ DB + file.
- Raw/Clean/Mart trong lakehouse.
- Orchestrator chạy theo lịch ngày.
- BI dashboard cho finance/sales.

## Scenario B - Product analytics gần realtime
Điều kiện:
- Cần theo dõi event user theo phút.
- Số lượng event lớn.

Kiến trúc đề xuất:
- Event bus -> stream processing.
- Curated tables cập nhật liên tục.
- Materialized view cho dashboard.
- Cảnh báo realtime cho anomaly.

## Scenario C - Enterprise có yêu cầu audit cao
Điều kiện:
- Nhiều hệ thống nguồn.
- Yêu cầu audit, lineage, retention chặt.

Kiến trúc đề xuất:
- CDC + batch hybrid.
- Core model theo Data Vault 2.0.
- Data mart phục vụ BI theo Kimball.
- Governance đầy đủ: catalog, policy, masking, audit.

## Scenario D - AI/ML feature platform
Điều kiện:
- Cần feature nhất quán giữa train và serving.
- Cần track data version và model version.

Kiến trúc đề xuất:
- Feature pipeline có offline + online store.
- Time travel/versioned tables.
- Experiment tracking + model registry.
- Monitoring drift và feedback loop.

## Scenario E - Tổ chức lớn đa domain (Data Mesh)
Điều kiện:
- Nhiều domain nghiệp vụ độc lập.
- Tốc độ thay đổi cao, team trung tâm bị quá tải.

Kiến trúc đề xuất:
- Mỗi domain sở hữu data product.
- Nền tảng chung cung cấp guardrails (security, catalog, quality).
- Federation governance để giữ chuẩn liên domain.

## Mẫu ADR (1 trang)
1. Context.
2. Decision.
3. Alternatives.
4. Trade-offs.
5. Risks.
6. Rollback plan.

## Bài tập trên lớp
1. Mỗi nhóm chọn 1 scenario.
2. Vẽ sơ đồ kiến trúc 1 trang.
3. Viết ADR cho 2 quyết định:
- Kiểu processing pattern.
- Kiểu data model serving.

## Output học sinh phải nộp
- 1 sơ đồ kiến trúc.
- 2 file ADR ngắn.
