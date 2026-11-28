-- ============================================================
-- 04 · GOLD ANALÍTICA — Materialized Views de negocio
-- ------------------------------------------------------------
-- ${catalog} y ${gold_schema} los sustituye el pipeline con su
-- configuración (databricks.yml).
-- Reglas de grano:
--   · métricas de pedido (entrega, retraso, reseña, pago) → fact_orders
--   · atributos de línea (categoría, vendedor)            → fact_order_items
--   · cuando se cruzan ambos, primero se reduce a pedidos distintos
-- ============================================================


-- 1. ¿Cuál es el tiempo medio de entrega por estado de Brasil?
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.mv_entrega_por_estado
COMMENT 'Tiempo medio de entrega y % de pedidos tarde por estado del cliente'
AS
SELECT
    c.customer_state,
    COUNT(*)                                            AS delivered_orders,
    ROUND(AVG(f.delivery_days), 2)                      AS avg_delivery_days,
    ROUND(AVG(f.delay_days), 2)                         AS avg_delay_vs_estimate_days,
    ROUND(100.0 * AVG(CASE WHEN f.is_late THEN 1 ELSE 0 END), 2) AS late_rate_pct
FROM ${catalog}.${gold_schema}.fact_orders f
JOIN ${catalog}.${gold_schema}.dim_customers c
    ON f.customer_sk = c.customer_sk
WHERE f.order_status = 'delivered'
  AND f.delivery_days IS NOT NULL
GROUP BY c.customer_state;


-- 2. ¿Qué categorías tienen mayor tasa de reseñas negativas (score <= 2)?
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.mv_resenas_negativas_por_categoria
COMMENT '% de pedidos con reseña <= 2 por categoría (mínimo 50 pedidos reseñados)'
AS
WITH order_category AS (
    -- Un pedido cuenta una vez por categoría aunque tenga varias líneas de ella
    SELECT DISTINCT
        i.order_id,
        p.product_category_name_english AS category
    FROM ${catalog}.${gold_schema}.fact_order_items i
    JOIN ${catalog}.${gold_schema}.dim_products p
        ON i.product_sk = p.product_sk
)
SELECT
    oc.category,
    COUNT(*)                                                AS reviewed_orders,
    SUM(CASE WHEN o.review_score <= 2 THEN 1 ELSE 0 END)    AS negative_reviews,
    ROUND(100.0 * SUM(CASE WHEN o.review_score <= 2 THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                            AS negative_review_rate_pct
FROM order_category oc
JOIN ${catalog}.${gold_schema}.fact_orders o
    ON oc.order_id = o.order_id
WHERE o.review_score IS NOT NULL
GROUP BY oc.category
HAVING COUNT(*) >= 50;


-- 3. ¿Cómo evolucionan mes a mes el volumen de pedidos y el ticket medio?
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.mv_evolucion_mensual
COMMENT 'Pedidos, ticket medio e ingresos por mes (month_start como eje temporal)'
AS
SELECT
    d.month_start,
    d.year,
    d.month,
    COUNT(*)                                  AS total_orders,
    ROUND(AVG(f.order_payment_value), 2)      AS average_ticket,
    ROUND(SUM(f.order_payment_value), 2)      AS total_revenue
FROM ${catalog}.${gold_schema}.fact_orders f
JOIN ${catalog}.${gold_schema}.dim_date d
    ON f.date_key = d.date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.month_start, d.year, d.month;


-- 4. ¿Qué vendedores tienen mayor % de pedidos entregados con retraso?
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.mv_retraso_por_vendedor
COMMENT '% de pedidos entregados después de la fecha prometida, por vendedor (>= 20 pedidos)'
AS
WITH seller_orders AS (
    SELECT DISTINCT
        i.order_id,
        s.seller_id,
        s.seller_state
    FROM ${catalog}.${gold_schema}.fact_order_items i
    JOIN ${catalog}.${gold_schema}.dim_sellers s
        ON i.seller_sk = s.seller_sk
)
SELECT
    so.seller_id,
    so.seller_state,
    COUNT(*)                                        AS delivered_orders,
    SUM(CASE WHEN o.is_late THEN 1 ELSE 0 END)      AS late_orders,
    ROUND(100.0 * SUM(CASE WHEN o.is_late THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                    AS late_rate_pct
FROM seller_orders so
JOIN ${catalog}.${gold_schema}.fact_orders o
    ON so.order_id = o.order_id
WHERE o.order_status = 'delivered'
  AND o.is_late IS NOT NULL
GROUP BY so.seller_id, so.seller_state
HAVING COUNT(*) >= 20;


-- 5. Métrica libre: ¿qué estados generan más ingreso y con qué ticket medio?
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.mv_ingresos_por_estado
COMMENT 'Ingresos y ticket medio por estado del cliente (>= 20 pedidos)'
AS
SELECT
    c.customer_state,
    COUNT(*)                                  AS total_orders,
    ROUND(SUM(f.order_payment_value), 2)      AS total_revenue,
    ROUND(AVG(f.order_payment_value), 2)      AS average_ticket
FROM ${catalog}.${gold_schema}.fact_orders f
JOIN ${catalog}.${gold_schema}.dim_customers c
    ON f.customer_sk = c.customer_sk
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY c.customer_state
HAVING COUNT(*) >= 20;
