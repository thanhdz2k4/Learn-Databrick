# 13.5 - Data Mesh

## Mục tiêu bài học
- Hiểu Data Mesh là kiến trúc tổ chức, không chỉ là công nghệ.
- Biết 4 nguyên tắc cốt lõi của Data Mesh.
- Biết điều kiện thành công và rủi ro khi triển khai.

## 1) Data Mesh là gì
Data Mesh là cách tổ chức dữ liệu theo domain ownership:
- Mỗi domain chịu trách nhiệm data product của mình.
- Platform team cung cấp hạ tầng self-serve.
- Governance theo mô hình liên hiệp (federated).

## 2) 4 nguyên tắc cốt lõi
1. Domain-oriented ownership:
- Dữ liệu thuộc quyền sở hữu của team hiểu nghiệp vụ nhất.

2. Data as a product:
- Dataset phải có owner, SLA, quality, tài liệu, hỗ trợ consumer.

3. Self-serve data platform:
- Cung cấp công cụ tiêu chuẩn để domain tự phát triển data product.

4. Federated computational governance:
- Governance vừa có chuẩn chung vừa cho phép domain tự chủ trong biên an toàn.

## 3) Sơ đồ tổ chức
```text
Domain A Team --> Data Product A
Domain B Team --> Data Product B
Domain C Team --> Data Product C
        \             |             /
          ---- Self-Serve Platform ----
                 + Federated Governance
```

## 4) Ví dụ thực tế có số liệu
### Bài toán
- Tập đoàn thương mại điện tử:
- 14 domain (Orders, Payments, Logistics, Marketing, Customer Care...).
- Team data trung tâm chỉ 20 người nhưng phục vụ 200+ nhu cầu báo cáo.

### Cách áp dụng Data Mesh
- Mỗi domain publish 3-8 data products có:
- Contract,
- SLA,
- Quality metrics,
- Owner rõ ràng.

- Platform team:
- Cung cấp chuẩn ingest, transform, catalog, monitoring, security policy.

Kết quả sau 2 quý:
- Lead time tạo dataset mới giảm từ 6 tuần xuống 10 ngày.
- Số ticket chờ team trung tâm giảm ~40%.

## 5) Ưu điểm
- Tăng tốc độ ra dữ liệu ở quy mô lớn.
- Ownership rõ, giảm bottleneck tại central team.
- Domain hiểu dữ liệu hơn nên chất lượng business meaning thường tốt hơn.

## 6) Hạn chế
- Nếu governance yếu sẽ tạo “đảo dữ liệu” mới.
- Cần thay đổi mô hình tổ chức và trách nhiệm, không chỉ đổi công nghệ.
- Domain team cần kỹ năng dữ liệu tối thiểu.

## 7) Khi nên dùng
- Tổ chức lớn, nhiều domain độc lập.
- Team data trung tâm quá tải kéo dài.
- Lãnh đạo cam kết thay đổi mô hình vận hành.

## 8) Khi không nên dùng
- Tổ chức nhỏ với vài luồng dữ liệu đơn giản.
- Chưa có platform nền tảng và governance cơ bản.
- Domain team chưa sẵn sàng nhận trách nhiệm dữ liệu.

## 9) Checklist quyết định
- Có danh sách domain ownership rõ chưa?
- Có nền tảng self-serve đủ dùng chưa?
- Có tiêu chuẩn chung về contract, SLA, quality chưa?
- Có cơ chế funding/nhân sự cho domain data product chưa?
- Có đo lường adoption và chất lượng theo từng data product chưa?

## 10) Gợi ý triển khai trên Databricks
- Tổ chức theo catalog/schema theo domain.
- Chuẩn hóa template data product:
- README,
- contract,
- quality tests,
- monitoring dashboard.

- Dùng Unity Catalog cho governance liên domain.

## 11) Bài tập
1. Chọn 5 domain cho doanh nghiệp logistics.
2. Mỗi domain định nghĩa 2 data products và owner.
3. Viết khung federated governance 1 trang cho toàn tổ chức.
