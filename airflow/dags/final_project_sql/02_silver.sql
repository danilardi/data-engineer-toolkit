-- Each source can contain duplicate rows and later files can update the same key.
-- ROW_NUMBER selects the latest version; ON CONFLICT makes the load idempotent.
INSERT INTO silver.categories (category_id, category_name, source_timestamp)
SELECT BTRIM(category_id), BTRIM(category_name), _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(category_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.categories WHERE NULLIF(BTRIM(category_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (category_id) DO UPDATE SET
    category_name = EXCLUDED.category_name, source_timestamp = EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.categories.source_timestamp;

INSERT INTO silver.customers
SELECT BTRIM(customer_id), BTRIM(name), NULLIF(LOWER(BTRIM(email)), ''), NULLIF(BTRIM(phone), ''),
       NULLIF(INITCAP(BTRIM(city)), ''), control.safe_date(join_date), INITCAP(BTRIM(segment)),
       BTRIM(name) <> '' AND control.safe_date(join_date) IS NOT NULL,
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(customer_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.customers WHERE NULLIF(BTRIM(customer_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (customer_id) DO UPDATE SET
    customer_name=EXCLUDED.customer_name, email=EXCLUDED.email, phone=EXCLUDED.phone,
    city=EXCLUDED.city, join_date=EXCLUDED.join_date, segment=EXCLUDED.segment,
    is_valid=EXCLUDED.is_valid, source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.customers.source_timestamp;

INSERT INTO silver.products
SELECT BTRIM(product_id), BTRIM(product_name), NULLIF(BTRIM(category_id), ''),
       control.safe_numeric(unit_price),
       BTRIM(product_name) <> '' AND control.safe_numeric(unit_price) > 0,
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(product_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.products WHERE NULLIF(BTRIM(product_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (product_id) DO UPDATE SET
    product_name=EXCLUDED.product_name, category_id=EXCLUDED.category_id,
    unit_price=EXCLUDED.unit_price, is_valid=EXCLUDED.is_valid,
    source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.products.source_timestamp;

INSERT INTO silver.stores
SELECT BTRIM(store_id), BTRIM(store_name), NULLIF(INITCAP(BTRIM(city)), ''),
       control.safe_date(opened_date),
       BTRIM(store_name) <> '' AND control.safe_date(opened_date) IS NOT NULL,
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(store_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.stores WHERE NULLIF(BTRIM(store_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (store_id) DO UPDATE SET
    store_name=EXCLUDED.store_name, city=EXCLUDED.city, opened_date=EXCLUDED.opened_date,
    is_valid=EXCLUDED.is_valid, source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.stores.source_timestamp;

INSERT INTO silver.suppliers
SELECT BTRIM(supplier_id), BTRIM(supplier_name), NULLIF(INITCAP(BTRIM(city)), ''),
       BTRIM(supplier_name) <> '', _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(supplier_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.suppliers WHERE NULLIF(BTRIM(supplier_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (supplier_id) DO UPDATE SET
    supplier_name=EXCLUDED.supplier_name, city=EXCLUDED.city, is_valid=EXCLUDED.is_valid,
    source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.suppliers.source_timestamp;

INSERT INTO silver.product_suppliers
SELECT BTRIM(product_id), BTRIM(supplier_id), control.safe_numeric(cost_price),
       control.safe_numeric(cost_price) > 0, _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY BTRIM(product_id), BTRIM(supplier_id)
        ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.product_suppliers
    WHERE NULLIF(BTRIM(product_id), '') IS NOT NULL AND NULLIF(BTRIM(supplier_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (product_id, supplier_id) DO UPDATE SET
    cost_price=EXCLUDED.cost_price, is_valid=EXCLUDED.is_valid,
    source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.product_suppliers.source_timestamp;

INSERT INTO silver.orders
SELECT BTRIM(order_id), BTRIM(customer_id), BTRIM(store_id), control.safe_timestamp(order_date),
       LOWER(NULLIF(BTRIM(payment_method), '')), LOWER(BTRIM(status)),
       control.safe_timestamp(order_date) IS NOT NULL
           AND LOWER(BTRIM(status)) IN ('pending','completed','cancelled'),
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(order_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.orders WHERE NULLIF(BTRIM(order_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (order_id) DO UPDATE SET
    customer_id=EXCLUDED.customer_id, store_id=EXCLUDED.store_id, order_date=EXCLUDED.order_date,
    payment_method=EXCLUDED.payment_method, status=EXCLUDED.status,
    is_valid=EXCLUDED.is_valid, source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.orders.source_timestamp;

INSERT INTO silver.order_items
SELECT BTRIM(order_item_id), BTRIM(order_id), BTRIM(product_id),
       control.safe_numeric(quantity)::INTEGER, control.safe_numeric(unit_price),
       control.safe_numeric(quantity) * control.safe_numeric(unit_price),
       control.safe_numeric(quantity) > 0 AND control.safe_numeric(unit_price) > 0,
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(order_item_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.order_items WHERE NULLIF(BTRIM(order_item_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (order_item_id) DO UPDATE SET
    order_id=EXCLUDED.order_id, product_id=EXCLUDED.product_id, quantity=EXCLUDED.quantity,
    unit_price=EXCLUDED.unit_price, line_amount=EXCLUDED.line_amount,
    is_valid=EXCLUDED.is_valid, source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.order_items.source_timestamp;

INSERT INTO silver.payments
SELECT BTRIM(payment_id), BTRIM(order_id), LOWER(BTRIM(method)), control.safe_numeric(amount),
       LOWER(BTRIM(status)), control.safe_timestamp(paid_at),
       control.safe_numeric(amount) >= 0
           AND LOWER(BTRIM(status)) IN ('pending','success','failed')
           AND NOT (LOWER(BTRIM(status)) = 'success' AND control.safe_timestamp(paid_at) IS NULL),
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(payment_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.payments WHERE NULLIF(BTRIM(payment_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (payment_id) DO UPDATE SET
    order_id=EXCLUDED.order_id, method=EXCLUDED.method, amount=EXCLUDED.amount,
    status=EXCLUDED.status, paid_at=EXCLUDED.paid_at, is_valid=EXCLUDED.is_valid,
    source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.payments.source_timestamp;

INSERT INTO silver.shipments
SELECT BTRIM(shipment_id), BTRIM(order_id), NULLIF(BTRIM(courier), ''),
       control.safe_date(shipped_date), control.safe_date(delivered_date), LOWER(BTRIM(status)),
       CASE WHEN control.safe_date(delivered_date) IS NOT NULL AND control.safe_date(shipped_date) IS NOT NULL
            THEN control.safe_date(delivered_date) - control.safe_date(shipped_date) END,
       control.safe_date(shipped_date) IS NOT NULL
           AND (control.safe_date(delivered_date) IS NULL
                OR control.safe_date(delivered_date) >= control.safe_date(shipped_date)),
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(shipment_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.shipments WHERE NULLIF(BTRIM(shipment_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (shipment_id) DO UPDATE SET
    order_id=EXCLUDED.order_id, courier=EXCLUDED.courier, shipped_date=EXCLUDED.shipped_date,
    delivered_date=EXCLUDED.delivered_date, status=EXCLUDED.status,
    delivery_days=EXCLUDED.delivery_days, is_valid=EXCLUDED.is_valid,
    source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.shipments.source_timestamp;

INSERT INTO silver.loyalty_points
SELECT BTRIM(loyalty_id), BTRIM(customer_id), BTRIM(order_id),
       control.safe_numeric(points_earned)::INTEGER, control.safe_numeric(points_redeemed)::INTEGER,
       control.safe_numeric(points_earned) >= 0 AND control.safe_numeric(points_redeemed) >= 0,
       _batch_timestamp
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY BTRIM(loyalty_id) ORDER BY _batch_timestamp DESC, _row_number DESC) rn
    FROM bronze.loyalty_points WHERE NULLIF(BTRIM(loyalty_id), '') IS NOT NULL
) x WHERE rn = 1
ON CONFLICT (loyalty_id) DO UPDATE SET
    customer_id=EXCLUDED.customer_id, order_id=EXCLUDED.order_id,
    points_earned=EXCLUDED.points_earned, points_redeemed=EXCLUDED.points_redeemed,
    is_valid=EXCLUDED.is_valid, source_timestamp=EXCLUDED.source_timestamp
WHERE EXCLUDED.source_timestamp >= silver.loyalty_points.source_timestamp;

-- Persist explainable data-quality findings. The hash makes reruns harmless.
INSERT INTO silver.data_quality_issues
SELECT MD5('order_items|' || COALESCE(order_item_id,'') || '|' || _source_file || '|' || _row_number),
       'order_items', order_item_id, _source_file, 'NON_POSITIVE_VALUE',
       'quantity=' || COALESCE(quantity,'NULL') || ', unit_price=' || COALESCE(unit_price,'NULL'), NOW()
FROM bronze.order_items
WHERE control.safe_numeric(quantity) <= 0 OR control.safe_numeric(unit_price) <= 0
ON CONFLICT DO NOTHING;

INSERT INTO silver.data_quality_issues
SELECT MD5('products|' || COALESCE(product_id,'') || '|' || _source_file || '|' || _row_number),
       'products', product_id, _source_file, 'INVALID_PRICE',
       'unit_price=' || COALESCE(unit_price,'NULL'), NOW()
FROM bronze.products WHERE control.safe_numeric(unit_price) <= 0 OR control.safe_numeric(unit_price) IS NULL
ON CONFLICT DO NOTHING;

INSERT INTO silver.data_quality_issues
SELECT MD5('duplicate|' || source_table || '|' || business_key || '|' || source_file),
       source_table, business_key, source_file, 'DUPLICATE_BUSINESS_KEY',
       duplicate_count || ' rows with the same key in one file', NOW()
FROM (
    SELECT 'orders' source_table, BTRIM(order_id) business_key, _source_file source_file, COUNT(*) duplicate_count
    FROM bronze.orders GROUP BY BTRIM(order_id), _source_file HAVING COUNT(*) > 1
    UNION ALL
    SELECT 'payments', BTRIM(payment_id), _source_file, COUNT(*)
    FROM bronze.payments GROUP BY BTRIM(payment_id), _source_file HAVING COUNT(*) > 1
    UNION ALL
    SELECT 'shipments', BTRIM(shipment_id), _source_file, COUNT(*)
    FROM bronze.shipments GROUP BY BTRIM(shipment_id), _source_file HAVING COUNT(*) > 1
) d ON CONFLICT DO NOTHING;

INSERT INTO silver.data_quality_issues
SELECT MD5('orphan|' || source_table || '|' || business_key), source_table, business_key,
       source_file, 'ORPHAN_FOREIGN_KEY', issue_detail, NOW()
FROM (
    SELECT 'orders' source_table, o.order_id business_key, 'latest silver state' source_file,
           'customer_id=' || o.customer_id issue_detail
    FROM silver.orders o LEFT JOIN silver.customers c ON c.customer_id=o.customer_id
    WHERE c.customer_id IS NULL
    UNION ALL
    SELECT 'order_items', i.order_item_id, 'latest silver state', 'order_id=' || i.order_id
    FROM silver.order_items i LEFT JOIN silver.orders o ON o.order_id=i.order_id
    WHERE o.order_id IS NULL
) q ON CONFLICT DO NOTHING;
