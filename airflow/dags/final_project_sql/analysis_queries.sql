-- 1. Executive sales summary (completed orders only)
SELECT
    COUNT(DISTINCT order_id) AS completed_orders,
    SUM(gross_amount) AS revenue,
    SUM(gross_profit) AS gross_profit,
    ROUND(SUM(gross_amount) / NULLIF(COUNT(DISTINCT order_id), 0), 2) AS average_order_value
FROM gold.fact_sales
WHERE order_status = 'completed';

-- 2. Best-performing products
SELECT * FROM gold.vw_product_performance
ORDER BY revenue DESC
LIMIT 10;

-- 3. Store performance
SELECT * FROM gold.vw_store_performance
ORDER BY revenue DESC;

-- 4. Revenue contribution by customer segment
SELECT * FROM gold.vw_customer_segment
ORDER BY revenue DESC;

-- 5. Order completion/cancellation funnel
SELECT * FROM gold.vw_order_funnel
ORDER BY total_orders DESC;

-- 6. Payment success rate
SELECT * FROM gold.vw_payment_performance
ORDER BY success_rate DESC;

-- 7. Courier delivery performance
SELECT * FROM gold.vw_courier_performance
ORDER BY avg_delivery_days, delivered_orders DESC;

-- 8. Traceable data-quality findings
SELECT source_table, issue_type, COUNT(*) AS issue_count
FROM silver.data_quality_issues
GROUP BY source_table, issue_type
ORDER BY issue_count DESC;

-- 9. Incremental processing audit
SELECT source_table, COUNT(*) AS files_processed, SUM(row_count) AS rows_loaded,
       MIN(batch_timestamp) AS first_batch, MAX(batch_timestamp) AS latest_batch
FROM control.file_registry
WHERE status = 'success'
GROUP BY source_table
ORDER BY source_table;
