-- Module 01 - Silver Cleaning
-- Mục tiêu:
-- 1) Loại bản ghi trùng transaction_id (giữ bản ghi mới nhất theo txn_time)
-- 2) Loại bản ghi lỗi nghiệp vụ: quantity <= 0 hoặc unit_price < 0
-- 3) Chuẩn hóa kiểu dữ liệu

CREATE OR REPLACE TABLE silver.clean_transactions AS
WITH source_casted AS (
  SELECT
    CAST(transaction_id AS STRING) AS transaction_id,
    CAST(store_id AS STRING) AS store_id,
    CAST(customer_id AS STRING) AS customer_id,
    CAST(product_id AS STRING) AS product_id,
    CAST(quantity AS INT) AS quantity,
    CAST(unit_price AS DECIMAL(18,2)) AS unit_price,
    CAST(discount_pct AS DECIMAL(5,4)) AS discount_pct,
    CAST(txn_time AS TIMESTAMP) AS txn_time
  FROM bronze.pos_transactions
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY transaction_id
      ORDER BY txn_time DESC
    ) AS rn
  FROM source_casted
)
SELECT
  transaction_id,
  store_id,
  customer_id,
  product_id,
  quantity,
  unit_price,
  discount_pct,
  txn_time
FROM ranked
WHERE rn = 1
  AND quantity > 0
  AND unit_price >= 0
  AND discount_pct BETWEEN 0 AND 1;
