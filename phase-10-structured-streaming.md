# 🎓 Phase 10 — Structured Streaming (Real-time Data Processing)

> **Mục tiêu Phase này**: Xử lý dữ liệu **thời gian thực** bằng Spark Structured Streaming. Kết nối Kafka/Event Hub, xử lý windows, watermarks, và output modes trong production.

---

## 1. Tại Sao Cần Streaming?

### 🤔 Batch vs Streaming

| Tiêu chí | Batch (Phase 2-4) | Streaming (Phase 10) |
|:--|:--|:--|
| **Tần suất** | Mỗi giờ/ngày | Liên tục (giây/phút) |
| **Latency** | Phút → Giờ | Giây → Phút |
| **Use case** | Báo cáo hàng ngày | Phát hiện fraud, real-time dashboard |
| **Ví dụ** | Doanh thu hôm qua | Doanh thu NGAY LÚC NÀY |

### 🏭 Ví Dụ Real-world

| Công ty | Use Case | Latency yêu cầu |
|:--|:--|:--|
| **Grab** | Tính giá xe real-time | < 1 giây |
| **Shopee** | Flash sale inventory tracking | < 5 giây |
| **Ngân hàng** | Phát hiện giao dịch lừa đảo | < 10 giây |
| **TikTok** | Trending hashtags | < 1 phút |

---

## 2. Structured Streaming — Concepts

### 📖 Mô Hình "Bảng Vô Hạn"

Spark coi stream data như một **bảng không ngừng tăng thêm rows**:

```
Thời gian →

t=0:   [row1, row2, row3]
t=1:   [row1, row2, row3, row4, row5]           ← 2 rows mới
t=2:   [row1, row2, row3, row4, row5, row6]     ← 1 row mới
t=3:   [row1, ..., row6, row7, row8, row9]      ← 3 rows mới

Spark tự xử lý incremental — chỉ xử lý rows MỚI mỗi trigger.
```

### 📌 Output Modes

| Mode | Hành vi | Khi nào dùng |
|:--|:--|:--|
| **Append** | Chỉ ghi rows MỚI | Ingestion, log data |
| **Complete** | Ghi LẠI TOÀN BỘ kết quả | Aggregations nhỏ (count, sum) |
| **Update** | Chỉ ghi rows ĐÃ THAY ĐỔI | Aggregations, dashboards real-time |

### 📌 Trigger Types

| Trigger | Hành vi | Use case |
|:--|:--|:--|
| `processingTime="10 seconds"` | Chạy mỗi 10 giây | Near real-time |
| `processingTime="5 minutes"` | Chạy mỗi 5 phút | Micro-batch |
| `availableNow=True` | Xử lý tất cả rồi dừng | Batch-style streaming |
| `once=True` | Chạy 1 lần rồi dừng | Migration, backfill |
| Không set | Micro-batch liên tục (~100ms) | Low latency |

---

## 3. Streaming Từ File Source (Auto Loader Review)

### 🔧 Lab 10.1: File Streaming Pipeline

```python
# Cell 1: Bronze — Stream ingest từ landing zone
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Define schema (tốt hơn inferSchema cho production)
sales_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("transaction_date", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_pct", DoubleType(), True)
])

# readStream — Auto Loader
bronze_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", "/mnt/learning/checkpoints/stream_schema")
    .option("header", "true")
    .schema(sales_schema)  # ← PRODUCTION: define schema, không inferSchema
    .load("/mnt/learning/landing/sales")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", input_file_name())
)

# writeStream
(bronze_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "/mnt/learning/checkpoints/stream_bronze")
    .outputMode("append")
    .trigger(processingTime="30 seconds")  # ← Mỗi 30 giây check file mới
    .toTable("default.sales_stream_bronze")
)
```

---

## 4. Streaming Từ Kafka

### 📖 Kafka + Databricks Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  Producers   │────→│    KAFKA     │────→│  Databricks  │
│ (Apps, IoT)  │     │   Broker     │     │  Structured  │
│              │     │              │     │  Streaming   │
│ - POS system │     │ Topics:      │     │              │
│ - Mobile app │     │ - orders     │     │ ┌──────────┐ │
│ - Sensors    │     │ - clicks     │     │ │  Bronze  │ │
│              │     │ - payments   │     │ │  Silver  │ │
└──────────────┘     └──────────────┘     │ │  Gold    │ │
                                          │ └──────────┘ │
                                          └──────────────┘
```

### 🔧 Lab 10.2: Đọc Từ Kafka

```python
# Cell 2: Đọc stream từ Kafka
kafka_stream = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker:9092")
    .option("subscribe", "sales_events")         # ← Topic name
    .option("startingOffsets", "latest")          # ← Bắt đầu từ message mới nhất
    .option("maxOffsetsPerTrigger", 10000)        # ← Limit mỗi batch
    .load()
)

# Kafka message có 2 cột chính: key và value (binary)
# Cần parse value từ binary → JSON → columns
from pyspark.sql.types import *

event_schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("transaction_date", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("product_id", IntegerType()),
    StructField("store_id", IntegerType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("discount_pct", DoubleType()),
    StructField("event_time", TimestampType())
])

# Parse Kafka message
parsed_stream = (kafka_stream
    .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "timestamp AS kafka_timestamp")
    .withColumn("data", from_json(col("value"), event_schema))
    .select(
        col("kafka_timestamp"),
        col("data.*")
    )
    .withColumn("_ingested_at", current_timestamp())
)

# Ghi vào Bronze Delta Table
(parsed_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "/mnt/learning/checkpoints/kafka_bronze")
    .outputMode("append")
    .trigger(processingTime="10 seconds")
    .toTable("default.kafka_sales_bronze")
)
```

### 📌 Kafka Options Quan Trọng

| Option | Giá trị | Mô tả |
|:--|:--|:--|
| `subscribe` | `"topic_name"` | Đọc từ 1 topic |
| `subscribePattern` | `"sales_.*"` | Đọc nhiều topics bằng regex |
| `startingOffsets` | `"latest"` / `"earliest"` | Bắt đầu từ đâu |
| `maxOffsetsPerTrigger` | `10000` | Limit rows mỗi micro-batch |
| `kafka.group.id` | `"my-consumer-group"` | Consumer group ID |

---

## 5. Windowed Aggregations — Tổng Hợp Theo Cửa Sổ Thời Gian

### 📖 Window Types

```
Timeline:  |--0--|--1--|--2--|--3--|--4--|--5--|--6--|--7--|--8--|

Tumbling Window (5 min):
           |===========|===========|===========|
           0          5           10          15
           (không overlap)

Sliding Window (5 min, slide 2 min):
           |===========|
                 |===========|
                       |===========|
           (có overlap)
```

### 🔧 Lab 10.3: Tumbling Window — Doanh Thu Mỗi 5 Phút

```python
# Cell 3: Realtime revenue — tumbling window 5 minutes
from pyspark.sql.functions import window

realtime_revenue = (parsed_stream
    .withColumn("net_amount", 
        col("quantity") * col("unit_price") * (1 - col("discount_pct")))
    .withWatermark("event_time", "10 minutes")    # ← Cho phép trễ tối đa 10 phút
    .groupBy(
        window("event_time", "5 minutes")          # ← Tumbling window 5 phút
    )
    .agg(
        count("transaction_id").alias("txn_count"),
        round(sum("net_amount"), 2).alias("revenue"),
        countDistinct("customer_id").alias("unique_customers")
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "txn_count", "revenue", "unique_customers"
    )
)

# Output mode = "update" vì đây là aggregation
(realtime_revenue.writeStream
    .format("delta")
    .option("checkpointLocation", "/mnt/learning/checkpoints/realtime_revenue")
    .outputMode("update")
    .trigger(processingTime="30 seconds")
    .toTable("default.realtime_revenue_5min")
)
```

### 🔧 Lab 10.4: Sliding Window — Moving Average

```python
# Cell 4: Sliding window — 10 phút, slide mỗi 2 phút
sliding_avg = (parsed_stream
    .withColumn("net_amount", 
        col("quantity") * col("unit_price") * (1 - col("discount_pct")))
    .withWatermark("event_time", "15 minutes")
    .groupBy(
        window("event_time", "10 minutes", "2 minutes")  # ← Sliding: 10 min window, 2 min slide
    )
    .agg(
        round(avg("net_amount"), 2).alias("avg_order_value"),
        count("*").alias("order_count")
    )
)
```

### 📖 Watermark — Xử Lý Late Data

**Watermark** = Ngưỡng cho phép data đến trễ.

```
Event time:     10:00  10:01  10:02  10:03  10:04  10:05
                  ↑                                  ↑
              Data gửi                          Data đến muộn
              đúng giờ                          (trễ 5 phút)

Watermark = "10 minutes" → Data trễ ≤ 10 phút vẫn được tính.
Data trễ > 10 phút → BỊ BỎ (để giữ performance).
```

---

## 6. Stream-Stream Joins

### 🔧 Lab 10.5: Join 2 Streams

```python
# Cell 5: Join sales stream với inventory stream
# Stream 1: Sales events
sales_stream = (spark.readStream.table("default.kafka_sales_bronze")
    .withWatermark("event_time", "10 minutes")
)

# Stream 2: Inventory updates (giả lập)
inventory_stream = (spark.readStream
    .format("delta")
    .table("default.inventory_updates")
    .withWatermark("update_time", "10 minutes")
)

# Join 2 streams — cần watermark trên CẢ HAI
joined = sales_stream.join(
    inventory_stream,
    expr("""
        sales_stream.product_id = inventory_stream.product_id AND
        event_time >= update_time AND
        event_time <= update_time + interval 1 hour
    """),
    "leftOuter"
)
```

### 📌 Stream Join Rules

| Join Type | Yêu cầu |
|:--|:--|
| **Stream + Static** | Không cần watermark |
| **Stream + Stream** | CẦN watermark trên CẢ HAI streams + time range condition |
| **Stream + Stream (outer)** | Cần watermark + time range BẮT BUỘC |

---

## 7. Monitoring Streaming Queries

### 🔧 Lab 10.6: Monitor Stream

```python
# Cell 6: Xem status streaming query
for stream in spark.streams.active:
    print(f"Stream: {stream.name}")
    print(f"  ID: {stream.id}")
    print(f"  Status: {stream.status}")
    print(f"  Recent Progress:")
    if stream.recentProgress:
        latest = stream.recentProgress[-1]
        print(f"    Input rows/sec: {latest.get('inputRowsPerSecond', 0):.0f}")
        print(f"    Processed rows/sec: {latest.get('processedRowsPerSecond', 0):.0f}")
        print(f"    Batch duration: {latest.get('batchDuration', 0)}ms")
    print("---")
```

```python
# Cell 7: Stop all streams (khi cần)
for stream in spark.streams.active:
    print(f"Stopping: {stream.name}...")
    stream.stop()
print("✅ All streams stopped")
```

### 📌 Streaming Metrics Quan Trọng

| Metric | Ý nghĩa | Healthy? |
|:--|:--|:--|
| `inputRowsPerSecond` | Tốc độ data đến | Stable |
| `processedRowsPerSecond` | Tốc độ xử lý | ≥ inputRows |
| `batchDuration` | Thời gian mỗi micro-batch | < trigger interval |
| `numInputRows` | Số rows trong batch hiện tại | Stable |
| `stateOperators` | Memory cho stateful ops | Không tăng mãi |

---

## 8. Production Streaming Patterns

### 📌 Pattern 1: Multi-hop Streaming (Bronze → Silver → Gold)

```python
# Bronze: Ingest từ Kafka
bronze = (spark.readStream.format("kafka")
    .option("subscribe", "events").load()
    .writeStream.toTable("bronze_events")
)

# Silver: Clean stream từ Bronze
silver = (spark.readStream.table("bronze_events")
    .filter("event_type IS NOT NULL")
    .writeStream.toTable("silver_events")
)

# Gold: Aggregate stream từ Silver
gold = (spark.readStream.table("silver_events")
    .groupBy(window("event_time", "1 hour"))
    .count()
    .writeStream.toTable("gold_hourly_stats")
)
```

### 📌 Pattern 2: foreachBatch — Custom Processing

```python
# Cell 8: Dùng foreachBatch cho logic phức tạp (MERGE vào Silver)
def process_micro_batch(batch_df, batch_id):
    """Xử lý từng micro-batch — MERGE vào Silver"""
    if batch_df.isEmpty():
        return
    
    batch_df.createOrReplaceTempView("batch_data")
    
    batch_df._jdf.sparkSession().sql("""
        MERGE INTO default.sales_silver AS target
        USING batch_data AS source
        ON target.transaction_id = source.transaction_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    
    print(f"  Batch {batch_id}: Merged {batch_df.count()} rows")

# Apply
(parsed_stream.writeStream
    .foreachBatch(process_micro_batch)
    .option("checkpointLocation", "/mnt/learning/checkpoints/merge_silver")
    .trigger(processingTime="1 minute")
    .start()
)
```

---

## 9. Tổng Kết Phase 10

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu Batch vs Streaming và khi nào dùng | ⬜ |
| 2 | readStream / writeStream cơ bản | ⬜ |
| 3 | Đọc từ Kafka: parse key/value, schema | ⬜ |
| 4 | Output modes: append, complete, update | ⬜ |
| 5 | Trigger types: processingTime, availableNow | ⬜ |
| 6 | Windowed aggregations: tumbling, sliding | ⬜ |
| 7 | Watermark cho late data | ⬜ |
| 8 | foreachBatch cho custom MERGE logic | ⬜ |
| 9 | Monitor streaming queries | ⬜ |

---

## 🧪 Quiz Phase 10

1. `outputMode("append")` vs `outputMode("update")` — khác gì? Khi nào dùng?
2. Bạn dùng window **5 phút** và watermark **10 phút**. Data đến trễ 8 phút có được tính không?
3. **Tumbling window** vs **Sliding window** — khác gì?
4. Bạn muốn MERGE data streaming vào Silver table. Dùng gì?
5. Stream xử lý **chậm hơn** data đến. Dấu hiệu nào cho thấy điều này?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. **Append**: Chỉ ghi rows MỚI vào output → dùng cho ingestion, logs. **Update**: Ghi rows ĐÃ THAY ĐỔI → dùng cho aggregations, dashboards. Complete ghi LẠI TẤT CẢ → dùng cho aggregations nhỏ.

2. **CÓ** — watermark = 10 phút > trễ 8 phút → data vẫn được tính vào window.

3. **Tumbling**: Windows KHÔNG overlap, liên tiếp nhau (0-5, 5-10, 10-15). **Sliding**: Windows CÓ overlap (0-10, 2-12, 4-14 với slide=2).

4. Dùng **`foreachBatch`** — trong mỗi micro-batch chạy MERGE SQL.

5. `processedRowsPerSecond < inputRowsPerSecond` → processing lag tăng dần. Hoặc `batchDuration > trigger interval`.

</details>

> ✅ Hoàn thành Phase 10! Tiếp theo: **Phase 11 — CI/CD, Repos & Capstone Graduation** 🚀
