# 06 - Pipeline Design và Orchestration

## Mục tiêu module
- Thiết kế pipeline có idempotency, retry, backfill.
- Hiểu orchestration khác processing engine như thế nào.
- Biết cách chia DAG để dễ vận hành.

## Nguyên tắc thiết kế pipeline
1. Idempotent:
- Chạy lại không tạo dữ liệu trùng và không sai kết quả.

2. Incremental-first:
- Chỉ xử lý phần dữ liệu mới hoặc thay đổi.

3. Fail-fast:
- Lỗi schema hoặc lỗi quality phải dừng sớm.

4. Observable:
- Mỗi task có metric, log, alert.

5. Re-runnable:
- Có tham số `run_date` để backfill.

## Orchestration vs Processing
- Processing engine: Spark/Flink/SQL engine thực thi transform.
- Orchestrator: Airflow/Workflows điều phối task, dependency, schedule.

## Mẫu DAG đơn giản
```text
ingest_raw -> validate_schema -> clean_dedup -> build_mart -> publish_dashboard
      |               |               |               |
      +---- metrics---+---- metrics---+---- metrics---+
```

## Dependency pattern thường gặp
- Linear chain: dễ hiểu, phù hợp workflow ngắn.
- Fan-out/fan-in: tách nhiều nhánh song song rồi hợp lại.
- Event-triggered: chạy khi có file mới hoặc event mới.

## Runbook khi pipeline lỗi
1. Xác định task lỗi và loại lỗi.
2. Kiểm tra input data của run bị lỗi.
3. Kiểm tra thay đổi schema/code/permission.
4. Chọn cách xử lý: retry, skip có kiểm soát, hay rollback.
5. Ghi postmortem ngắn (root cause + action item).

## CDC và late-arriving data
- CDC: dùng upsert/merge để đồng bộ thay đổi từ OLTP.
- Late data: đặt watermark/retention hợp lý, cho phép reprocess theo cửa sổ.

## Bài tập trên lớp
1. Vẽ DAG cho pipeline doanh thu hàng ngày.
2. Thêm nhánh `data_quality_gate` vào DAG.
3. Viết chính sách retry/backoff cho từng task.
4. Mô tả cách backfill 30 ngày khi đổi business rule.

## Output học sinh phải nộp
- 1 file `pipeline-dag.md` gồm:
- DAG.
- Retry policy.
- Backfill plan.
- Failure handling plan.
