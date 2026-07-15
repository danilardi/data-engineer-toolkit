CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS control.file_registry (
    file_id         BIGSERIAL PRIMARY KEY,
    source_table    TEXT NOT NULL,
    source_file     TEXT NOT NULL,
    file_checksum   TEXT NOT NULL,
    batch_timestamp TIMESTAMP NOT NULL,
    row_count       INTEGER NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status          TEXT NOT NULL CHECK (status IN ('success', 'failed')),
    error_message   TEXT,
    UNIQUE (source_file, file_checksum)
);

CREATE TABLE IF NOT EXISTS control.pipeline_runs (
    run_id              TEXT PRIMARY KEY,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ,
    files_processed     INTEGER NOT NULL DEFAULT 0,
    bronze_rows_loaded  INTEGER NOT NULL DEFAULT 0,
    quality_issue_count INTEGER,
    status              TEXT NOT NULL DEFAULT 'running',
    error_message       TEXT
);

CREATE OR REPLACE FUNCTION control.safe_numeric(value TEXT)
RETURNS NUMERIC LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF value IS NULL OR BTRIM(value) = '' THEN RETURN NULL; END IF;
    RETURN REPLACE(BTRIM(value), ',', '.')::NUMERIC;
EXCEPTION WHEN OTHERS THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION control.safe_timestamp(value TEXT)
RETURNS TIMESTAMP LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF value IS NULL OR BTRIM(value) = '' THEN RETURN NULL; END IF;
    IF BTRIM(value) ~ '^\d{2}/\d{2}/\d{4}' THEN
        RETURN TO_TIMESTAMP(BTRIM(value), 'DD/MM/YYYY HH24:MI:SS');
    END IF;
    RETURN BTRIM(value)::TIMESTAMP;
EXCEPTION WHEN OTHERS THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION control.safe_date(value TEXT)
RETURNS DATE LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN control.safe_timestamp(value)::DATE;
EXCEPTION WHEN OTHERS THEN RETURN NULL;
END $$;

CREATE TABLE IF NOT EXISTS bronze.categories (
    category_id TEXT, category_name TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.customers (
    customer_id TEXT, name TEXT, email TEXT, phone TEXT, city TEXT, join_date TEXT, segment TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.products (
    product_id TEXT, product_name TEXT, category_id TEXT, unit_price TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.stores (
    store_id TEXT, store_name TEXT, city TEXT, opened_date TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.suppliers (
    supplier_id TEXT, supplier_name TEXT, city TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.product_suppliers (
    product_id TEXT, supplier_id TEXT, cost_price TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.orders (
    order_id TEXT, customer_id TEXT, store_id TEXT, order_date TEXT, payment_method TEXT, status TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.order_items (
    order_item_id TEXT, order_id TEXT, product_id TEXT, quantity TEXT, unit_price TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.payments (
    payment_id TEXT, order_id TEXT, method TEXT, amount TEXT, status TEXT, paid_at TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.shipments (
    shipment_id TEXT, order_id TEXT, courier TEXT, shipped_date TEXT, delivered_date TEXT, status TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze.loyalty_points (
    loyalty_id TEXT, customer_id TEXT, order_id TEXT, points_earned TEXT, points_redeemed TEXT,
    _source_file TEXT NOT NULL, _batch_timestamp TIMESTAMP NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL, _row_number INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.categories (
    category_id TEXT PRIMARY KEY, category_name TEXT NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.customers (
    customer_id TEXT PRIMARY KEY, customer_name TEXT NOT NULL, email TEXT, phone TEXT, city TEXT,
    join_date DATE, segment TEXT, is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.products (
    product_id TEXT PRIMARY KEY, product_name TEXT NOT NULL, category_id TEXT, unit_price NUMERIC(18,2),
    is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.stores (
    store_id TEXT PRIMARY KEY, store_name TEXT NOT NULL, city TEXT, opened_date DATE,
    is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.suppliers (
    supplier_id TEXT PRIMARY KEY, supplier_name TEXT NOT NULL, city TEXT,
    is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.product_suppliers (
    product_id TEXT, supplier_id TEXT, cost_price NUMERIC(18,2), is_valid BOOLEAN NOT NULL,
    source_timestamp TIMESTAMP NOT NULL, PRIMARY KEY (product_id, supplier_id)
);
CREATE TABLE IF NOT EXISTS silver.orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT, store_id TEXT, order_date TIMESTAMP,
    payment_method TEXT, status TEXT, is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.order_items (
    order_item_id TEXT PRIMARY KEY, order_id TEXT, product_id TEXT, quantity INTEGER,
    unit_price NUMERIC(18,2), line_amount NUMERIC(18,2), is_valid BOOLEAN NOT NULL,
    source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.payments (
    payment_id TEXT PRIMARY KEY, order_id TEXT, method TEXT, amount NUMERIC(18,2), status TEXT,
    paid_at TIMESTAMP, is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.shipments (
    shipment_id TEXT PRIMARY KEY, order_id TEXT, courier TEXT, shipped_date DATE, delivered_date DATE,
    status TEXT, delivery_days INTEGER, is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.loyalty_points (
    loyalty_id TEXT PRIMARY KEY, customer_id TEXT, order_id TEXT, points_earned INTEGER,
    points_redeemed INTEGER, is_valid BOOLEAN NOT NULL, source_timestamp TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.data_quality_issues (
    issue_key TEXT PRIMARY KEY, source_table TEXT NOT NULL, business_key TEXT,
    source_file TEXT NOT NULL, issue_type TEXT NOT NULL, issue_detail TEXT,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
