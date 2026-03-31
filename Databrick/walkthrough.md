# Walkthrough: Databricks Data Engineer Curriculum

## Tổng Quan

Chương trình hiện có **16 phases (0 → 15)** theo hướng **end-to-end thực chiến**:
- Core track (0 → 7): nền tảng Data Engineering trên Databricks.
- Advanced pipeline track (8 → 10): DLT, MLflow, realtime streaming.
- Graduation checkpoint (11): CI/CD, Repos, capstone và chuẩn đầu ra đi làm.
- Enterprise Databricks track (12 → 15): Kimball modeling, Databricks SQL dashboards, platform security, observability và cost control.

## Files Đã Tạo

| File | Phase | Nội dung chính |
|------|-------|----------------|
| [phase-0-big-picture.md](./phase-0-big-picture.md) | Phase 0 | Lakehouse Architecture, Medallion Pattern, setup môi trường |
| [phase-1-workspace-lakehouse.md](./phase-1-workspace-lakehouse.md) | Phase 1 | Cluster, Notebook, DBFS, Delta Table basics, Widgets |
| [labs/01-data-architecture-fundamentals/README.md](./labs/01-data-architecture-fundamentals/README.md) | Lab 01 | Áp dụng Data Architecture Fundamentals vào Databricks (Bronze/Silver/Gold + Quality) |
| [phase-2-data-ingestion.md](./phase-2-data-ingestion.md) | Phase 2 | Upload UI, COPY INTO, Auto Loader, schema evolution |
| [phase-3-delta-lake.md](./phase-3-delta-lake.md) | Phase 3 | ACID, Time Travel, MERGE, OPTIMIZE, VACUUM |
| [phase-4-elt-spark.md](./phase-4-elt-spark.md) | Phase 4 | Bronze → Silver → Gold, Spark SQL vs PySpark |
| [phase-5-workflows.md](./phase-5-workflows.md) | Phase 5 | Jobs, task dependencies, scheduling, retry, alerts |
| [phase-6-unity-catalog.md](./phase-6-unity-catalog.md) | Phase 6 | Catalog/Schema/Table, quyền truy cập, lineage, volumes |
| [phase-7-production.md](./phase-7-production.md) | Phase 7 | Performance tuning, monitoring, production checklist |
| [phase-8-delta-live-tables.md](./phase-8-delta-live-tables.md) | Phase 8 | DLT architecture, expectations, quality-driven pipelines |
| [phase-9-mlflow.md](./phase-9-mlflow.md) | Phase 9 | Tracking, Model Registry, Serving, Feature Store |
| [phase-10-structured-streaming.md](./phase-10-structured-streaming.md) | Phase 10 | Kafka/file streams, watermark, window, stream joins |
| [phase-11-cicd-repos-capstone.md](./phase-11-cicd-repos-capstone.md) | Phase 11 | Git flow, tests, CI/CD, capstone graduation rubric |
| [phase-12-kimball-dimensional-modeling.md](./phase-12-kimball-dimensional-modeling.md) | Phase 12 | Fact/dim design, grain, surrogate keys, SCD Type 2 |
| [phase-13-databricks-sql-dashboards.md](./phase-13-databricks-sql-dashboards.md) | Phase 13 | SQL Warehouse, serving views, AI/BI dashboards, analyst access |
| [phase-14-platform-security-storage.md](./phase-14-platform-security-storage.md) | Phase 14 | Service principals, secret scopes, external locations, compute policies |
| [phase-15-observability-cost-ops.md](./phase-15-observability-cost-ops.md) | Phase 15 | System tables, query history, cost dashboards, runbooks |

## Chuẩn Đầu Ra Tốt Nghiệp

Học viên tốt nghiệp cần chứng minh được:
- Xây pipeline Bronze → Silver → Gold chạy tự động, có retry, logging, alert.
- Model Gold theo hướng fact/dimension đủ tốt để phục vụ BI và dashboard ổn định.
- Áp dụng governance (Unity Catalog), data quality và performance tuning.
- Vận hành batch + streaming, biết debug sự cố, theo dõi cost, và re-run an toàn.
- Phục vụ dữ liệu cho analyst/business bằng Databricks SQL, dashboards hoặc semantic views.
- Làm việc theo Git workflow, có test và CI/CD cơ bản.
- Hoàn thành capstone theo rubric và bảo vệ giải pháp như một dự án thật.

## Tổng Thời Gian Học Ước Tính

~68-92 giờ cho toàn bộ 16 phases, trong đó:
- Phase 11 (capstone + defense) chiếm 10-16 giờ.
- Phase 12-15 thêm khoảng 18-24 giờ để lấp phần Databricks platform/serving/ops còn thiếu.
