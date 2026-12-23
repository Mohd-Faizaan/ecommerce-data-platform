-- Run once before loading the first batch on a new warehouse.
BEGIN;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS live;

CREATE TABLE IF NOT EXISTS staging.orders (
    order_id varchar, customer_id integer, product_id integer, quantity integer,
    unit_price double precision, total_amount double precision, order_date date,
    order_status varchar, loaded_at timestamp DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.inventory (
    product_id integer, snapshot_date date, stock_quantity integer,
    warehouse_location varchar, loaded_at timestamp DEFAULT now()
);
CREATE TABLE IF NOT EXISTS live.event_counts_log (
    window_start timestamp, window_end timestamp, event_type text,
    event_count bigint, unique_customers bigint, updated_at timestamp
);
CREATE OR REPLACE VIEW live.event_counts_per_minute AS
SELECT DISTINCT ON (window_start, event_type)
       window_start, window_end, event_type, event_count, unique_customers, updated_at
FROM live.event_counts_log
ORDER BY window_start, event_type, updated_at DESC;
COMMIT;
