# 13 - Kiến Trúc Doanh Nghiệp (Tổng Quan)

File này là trang tổng quan của module 13.
Nội dung chi tiết đã được tách thành từng file để học sinh dễ học sâu.

## Học theo thứ tự
1. [13-enterprise-architectures/README.md](13-enterprise-architectures/README.md)
2. [13-enterprise-architectures/lambda-architecture.md](13-enterprise-architectures/lambda-architecture.md)
3. [13-enterprise-architectures/kappa-architecture.md](13-enterprise-architectures/kappa-architecture.md)
4. [13-enterprise-architectures/data-vault-2-kimball.md](13-enterprise-architectures/data-vault-2-kimball.md)
5. [13-enterprise-architectures/inmon-edw-hub-and-spoke.md](13-enterprise-architectures/inmon-edw-hub-and-spoke.md)
6. [13-enterprise-architectures/data-mesh.md](13-enterprise-architectures/data-mesh.md)
7. [13-enterprise-architectures/event-driven-cdc-pipeline.md](13-enterprise-architectures/event-driven-cdc-pipeline.md)

## Cách dùng module 13 trên lớp
- Buổi 1: Lambda vs Kappa.
- Buổi 2: Data Vault 2.0 + Kimball vs Inmon EDW.
- Buổi 3: Data Mesh + Event-Driven/CDC.
- Buổi 4: Bài tập tổng hợp và bảo vệ kiến trúc.

## Output học sinh phải nộp
- 1 bảng so sánh 6 kiến trúc theo:
- tốc độ triển khai,
- độ phức tạp vận hành,
- chi phí,
- độ phù hợp theo quy mô tổ chức.

- 2 ADR:
- ADR-1: chọn Lambda hoặc Kappa cho bài toán realtime + đối soát.
- ADR-2: chọn Data Vault 2.0 + Kimball hoặc Inmon EDW cho doanh nghiệp có audit cao.

- 1 sơ đồ kiến trúc tổng thể có giải thích trade-off.
