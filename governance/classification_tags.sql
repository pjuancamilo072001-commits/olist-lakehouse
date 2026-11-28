-- ============================================================
-- CLASSIFICATION TAGS
-- ------------------------------------------------------------
-- Se aplican DESPUÉS del pipeline (las tablas ya existen).
-- Esquema de etiquetas, igual en todo el proyecto:
--   pii          = true | false
--   sensitivity  = high | medium | low
--   classification = surrogate_key | natural_key
-- Verifica tras un refresco completo que los tags persisten
-- (information_schema.column_tags, ver sql/validaciones.sql).
-- ============================================================

-- ---------- dim_customers_secure (consumo) ----------
ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers_secure
ALTER COLUMN customer_id SET TAGS ('pii' = 'true', 'sensitivity' = 'high', 'classification' = 'natural_key');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers_secure
ALTER COLUMN customer_unique_id SET TAGS ('pii' = 'true', 'sensitivity' = 'high');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers_secure
ALTER COLUMN customer_zip_code_prefix SET TAGS ('pii' = 'true', 'sensitivity' = 'high');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers_secure
ALTER COLUMN customer_city SET TAGS ('pii' = 'true', 'sensitivity' = 'medium');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers_secure
ALTER COLUMN customer_sk SET TAGS ('pii' = 'false', 'classification' = 'surrogate_key');

-- ---------- dim_customers (interna, sin máscara) ----------
ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers
ALTER COLUMN customer_id SET TAGS ('pii' = 'true', 'sensitivity' = 'high', 'classification' = 'natural_key');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers
ALTER COLUMN customer_unique_id SET TAGS ('pii' = 'true', 'sensitivity' = 'high');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers
ALTER COLUMN customer_zip_code_prefix SET TAGS ('pii' = 'true', 'sensitivity' = 'high');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_customers
ALTER COLUMN customer_city SET TAGS ('pii' = 'true', 'sensitivity' = 'medium');

-- ---------- dim_sellers_secure / dim_sellers ----------
ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_sellers_secure
ALTER COLUMN seller_zip_code_prefix SET TAGS ('pii' = 'false', 'sensitivity' = 'medium');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_sellers_secure
ALTER COLUMN seller_city SET TAGS ('pii' = 'false', 'sensitivity' = 'medium');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_sellers
ALTER COLUMN seller_zip_code_prefix SET TAGS ('pii' = 'false', 'sensitivity' = 'medium');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.dim_sellers
ALTER COLUMN seller_city SET TAGS ('pii' = 'false', 'sensitivity' = 'medium');

-- ---------- facts: claves surrogate ----------
ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.fact_orders
ALTER COLUMN customer_sk SET TAGS ('classification' = 'surrogate_key');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.fact_order_items
ALTER COLUMN customer_sk SET TAGS ('classification' = 'surrogate_key');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.fact_order_items
ALTER COLUMN seller_sk SET TAGS ('classification' = 'surrogate_key');

ALTER MATERIALIZED VIEW {catalog}.{gold_schema}.fact_order_items
ALTER COLUMN product_sk SET TAGS ('classification' = 'surrogate_key');
