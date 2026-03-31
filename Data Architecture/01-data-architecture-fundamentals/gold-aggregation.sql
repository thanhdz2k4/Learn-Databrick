-- Module 01 - Gold Aggregation
-- Mục tiêu:
-- Tạo mart doanh thu theo ngày/cửa hàng cho dashboard vận hành.

CREATE OR REPLACE TABLE gold.daily_revenue_by_store AS
SELECT
  DATE(txn_time) AS business_date,
  store_id,
  COUNT(DISTINCT transaction_id) AS order_count,
  SUM(quantity * unit_price * (1 - discount_pct)) AS gross_revenue,
  SUM(quantity) AS total_items,
  CASE
    WHEN COUNT(DISTINCT transaction_id) = 0 THEN 0
    ELSE SUM(quantity * unit_price * (1 - discount_pct)) / COUNT(DISTINCT transaction_id)
  END AS avg_order_value
FROM silver.clean_transactions
GROUP BY DATE(txn_time), store_id;
