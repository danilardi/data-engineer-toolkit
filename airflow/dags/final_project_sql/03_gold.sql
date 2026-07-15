CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key INTEGER PRIMARY KEY, full_date DATE UNIQUE NOT NULL, day_of_month INTEGER NOT NULL,
    month_number INTEGER NOT NULL, month_name TEXT NOT NULL, quarter_number INTEGER NOT NULL,
    year_number INTEGER NOT NULL, day_name TEXT NOT NULL, is_weekend BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id TEXT UNIQUE NOT NULL, customer_name TEXT, city TEXT, segment TEXT, join_date DATE
);
CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id TEXT UNIQUE NOT NULL, product_name TEXT, category_id TEXT, category_name TEXT,
    list_price NUMERIC(18,2), standard_cost NUMERIC(18,2)
);
CREATE TABLE IF NOT EXISTS gold.dim_store (
    store_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    store_id TEXT UNIQUE NOT NULL, store_name TEXT, city TEXT, opened_date DATE
);

CREATE TABLE IF NOT EXISTS gold.fact_sales (
    order_item_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, date_key INTEGER NOT NULL,
    customer_key BIGINT NOT NULL, product_key BIGINT NOT NULL, store_key BIGINT NOT NULL,
    quantity INTEGER NOT NULL, unit_price NUMERIC(18,2) NOT NULL,
    gross_amount NUMERIC(18,2) NOT NULL, cost_amount NUMERIC(18,2),
    gross_profit NUMERIC(18,2), order_status TEXT, payment_method TEXT,
    FOREIGN KEY (date_key) REFERENCES gold.dim_date(date_key),
    FOREIGN KEY (customer_key) REFERENCES gold.dim_customer(customer_key),
    FOREIGN KEY (product_key) REFERENCES gold.dim_product(product_key),
    FOREIGN KEY (store_key) REFERENCES gold.dim_store(store_key)
);
CREATE TABLE IF NOT EXISTS gold.fact_order (
    order_id TEXT PRIMARY KEY, date_key INTEGER NOT NULL, customer_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL, order_status TEXT, payment_method TEXT,
    order_amount NUMERIC(18,2), item_quantity INTEGER,
    payment_status TEXT, paid_amount NUMERIC(18,2), courier TEXT,
    shipment_status TEXT, delivery_days INTEGER, points_earned INTEGER, points_redeemed INTEGER
);

INSERT INTO gold.dim_date
SELECT TO_CHAR(d, 'YYYYMMDD')::INTEGER, d::DATE, EXTRACT(DAY FROM d)::INTEGER,
       EXTRACT(MONTH FROM d)::INTEGER, TO_CHAR(d, 'FMMonth'), EXTRACT(QUARTER FROM d)::INTEGER,
       EXTRACT(YEAR FROM d)::INTEGER, TO_CHAR(d, 'FMDay'), EXTRACT(ISODOW FROM d) IN (6,7)
FROM GENERATE_SERIES(
    COALESCE((SELECT MIN(order_date)::DATE FROM silver.orders WHERE order_date IS NOT NULL), CURRENT_DATE),
    COALESCE((SELECT MAX(order_date)::DATE FROM silver.orders WHERE order_date IS NOT NULL), CURRENT_DATE),
    INTERVAL '1 day') d
ON CONFLICT (date_key) DO NOTHING;

INSERT INTO gold.dim_customer (customer_id, customer_name, city, segment, join_date)
SELECT customer_id, customer_name, city, segment, join_date
FROM silver.customers WHERE is_valid
ON CONFLICT (customer_id) DO UPDATE SET
    customer_name=EXCLUDED.customer_name, city=EXCLUDED.city,
    segment=EXCLUDED.segment, join_date=EXCLUDED.join_date;

INSERT INTO gold.dim_store (store_id, store_name, city, opened_date)
SELECT store_id, store_name, city, opened_date FROM silver.stores WHERE is_valid
ON CONFLICT (store_id) DO UPDATE SET
    store_name=EXCLUDED.store_name, city=EXCLUDED.city, opened_date=EXCLUDED.opened_date;

INSERT INTO gold.dim_product
    (product_id, product_name, category_id, category_name, list_price, standard_cost)
SELECT p.product_id, p.product_name, p.category_id, c.category_name, p.unit_price,
       MIN(ps.cost_price) FILTER (WHERE ps.is_valid)
FROM silver.products p
LEFT JOIN silver.categories c ON c.category_id=p.category_id
LEFT JOIN silver.product_suppliers ps ON ps.product_id=p.product_id
WHERE p.is_valid
GROUP BY p.product_id, p.product_name, p.category_id, c.category_name, p.unit_price
ON CONFLICT (product_id) DO UPDATE SET
    product_name=EXCLUDED.product_name, category_id=EXCLUDED.category_id,
    category_name=EXCLUDED.category_name, list_price=EXCLUDED.list_price,
    standard_cost=EXCLUDED.standard_cost;

INSERT INTO gold.fact_sales
SELECT i.order_item_id, o.order_id, TO_CHAR(o.order_date, 'YYYYMMDD')::INTEGER,
       c.customer_key, p.product_key, s.store_key, i.quantity, i.unit_price,
       i.line_amount, p.standard_cost * i.quantity,
       i.line_amount - (p.standard_cost * i.quantity), o.status, o.payment_method
FROM silver.order_items i
JOIN silver.orders o ON o.order_id=i.order_id AND o.is_valid
JOIN gold.dim_customer c ON c.customer_id=o.customer_id
JOIN gold.dim_product p ON p.product_id=i.product_id
JOIN gold.dim_store s ON s.store_id=o.store_id
WHERE i.is_valid
ON CONFLICT (order_item_id) DO UPDATE SET
    order_id=EXCLUDED.order_id, date_key=EXCLUDED.date_key,
    customer_key=EXCLUDED.customer_key, product_key=EXCLUDED.product_key,
    store_key=EXCLUDED.store_key, quantity=EXCLUDED.quantity,
    unit_price=EXCLUDED.unit_price, gross_amount=EXCLUDED.gross_amount,
    cost_amount=EXCLUDED.cost_amount, gross_profit=EXCLUDED.gross_profit,
    order_status=EXCLUDED.order_status, payment_method=EXCLUDED.payment_method;

INSERT INTO gold.fact_order
SELECT o.order_id, TO_CHAR(o.order_date, 'YYYYMMDD')::INTEGER, c.customer_key, s.store_key,
       o.status, o.payment_method, COALESCE(items.order_amount,0), COALESCE(items.item_quantity,0),
       pay.status, pay.amount, ship.courier, ship.status, ship.delivery_days,
       loyalty.points_earned, loyalty.points_redeemed
FROM silver.orders o
JOIN gold.dim_customer c ON c.customer_id=o.customer_id
JOIN gold.dim_store s ON s.store_id=o.store_id
LEFT JOIN (
    SELECT order_id, SUM(line_amount) order_amount, SUM(quantity) item_quantity
    FROM silver.order_items WHERE is_valid GROUP BY order_id
) items ON items.order_id=o.order_id
LEFT JOIN LATERAL (
    SELECT status, amount FROM silver.payments p
    WHERE p.order_id=o.order_id ORDER BY source_timestamp DESC LIMIT 1
) pay ON TRUE
LEFT JOIN LATERAL (
    SELECT courier, status, delivery_days FROM silver.shipments sh
    WHERE sh.order_id=o.order_id ORDER BY source_timestamp DESC LIMIT 1
) ship ON TRUE
LEFT JOIN (
    SELECT order_id, SUM(points_earned) points_earned, SUM(points_redeemed) points_redeemed
    FROM silver.loyalty_points WHERE is_valid GROUP BY order_id
) loyalty ON loyalty.order_id=o.order_id
WHERE o.is_valid
ON CONFLICT (order_id) DO UPDATE SET
    date_key=EXCLUDED.date_key, customer_key=EXCLUDED.customer_key, store_key=EXCLUDED.store_key,
    order_status=EXCLUDED.order_status, payment_method=EXCLUDED.payment_method,
    order_amount=EXCLUDED.order_amount, item_quantity=EXCLUDED.item_quantity,
    payment_status=EXCLUDED.payment_status, paid_amount=EXCLUDED.paid_amount,
    courier=EXCLUDED.courier, shipment_status=EXCLUDED.shipment_status,
    delivery_days=EXCLUDED.delivery_days, points_earned=EXCLUDED.points_earned,
    points_redeemed=EXCLUDED.points_redeemed;

CREATE OR REPLACE VIEW gold.vw_sales_daily AS
SELECT d.full_date, COUNT(DISTINCT f.order_id) total_orders,
       SUM(f.quantity) units_sold, SUM(f.gross_amount) revenue,
       SUM(f.gross_profit) gross_profit,
       ROUND(SUM(f.gross_amount) / NULLIF(COUNT(DISTINCT f.order_id),0), 2) average_order_value
FROM gold.fact_sales f JOIN gold.dim_date d USING (date_key)
WHERE f.order_status='completed'
GROUP BY d.full_date;

CREATE OR REPLACE VIEW gold.vw_product_performance AS
SELECT p.product_id, p.product_name, p.category_name,
       SUM(f.quantity) units_sold, SUM(f.gross_amount) revenue,
       SUM(f.gross_profit) gross_profit
FROM gold.fact_sales f JOIN gold.dim_product p USING (product_key)
WHERE f.order_status='completed'
GROUP BY p.product_id, p.product_name, p.category_name;

CREATE OR REPLACE VIEW gold.vw_store_performance AS
SELECT s.store_id, s.store_name, s.city, COUNT(DISTINCT f.order_id) total_orders,
       SUM(f.gross_amount) revenue, SUM(f.gross_profit) gross_profit
FROM gold.fact_sales f JOIN gold.dim_store s USING (store_key)
WHERE f.order_status='completed'
GROUP BY s.store_id, s.store_name, s.city;

CREATE OR REPLACE VIEW gold.vw_customer_segment AS
SELECT c.segment, COUNT(DISTINCT c.customer_id) active_customers,
       COUNT(DISTINCT f.order_id) total_orders, SUM(f.gross_amount) revenue,
       ROUND(SUM(f.gross_amount) / NULLIF(COUNT(DISTINCT f.order_id),0),2) average_order_value
FROM gold.fact_sales f JOIN gold.dim_customer c USING (customer_key)
WHERE f.order_status='completed'
GROUP BY c.segment;

CREATE OR REPLACE VIEW gold.vw_order_funnel AS
SELECT order_status, COUNT(*) total_orders, SUM(order_amount) order_value,
       ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (),0),2) percentage
FROM gold.fact_order GROUP BY order_status;

CREATE OR REPLACE VIEW gold.vw_payment_performance AS
SELECT payment_method, COUNT(*) total_orders,
       COUNT(*) FILTER (WHERE payment_status='success') successful_payments,
       ROUND(100.0 * COUNT(*) FILTER (WHERE payment_status='success') / NULLIF(COUNT(*),0),2) success_rate
FROM gold.fact_order GROUP BY payment_method;

CREATE OR REPLACE VIEW gold.vw_courier_performance AS
SELECT courier, COUNT(*) shipped_orders,
       COUNT(*) FILTER (WHERE shipment_status='delivered') delivered_orders,
       ROUND(AVG(delivery_days) FILTER (WHERE shipment_status='delivered'),2) avg_delivery_days
FROM gold.fact_order WHERE courier IS NOT NULL GROUP BY courier;
