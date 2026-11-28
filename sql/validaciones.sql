-- ============================================================
-- VALIDACIONES — evidencia de que el modelo es correcto
-- ------------------------------------------------------------
-- Ejecutar en un SQL warehouse con el parámetro :catalog.
-- Cada consulta devuelve 'OK' o el detalle de la diferencia.
-- ============================================================


-- 1. Grano de fact_order_items: una fila por línea de pedido -------
SELECT
    (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.gold.fact_order_items')) AS fact_rows,
    (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.order_items') i
       WHERE EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.silver.orders') o
                     WHERE o.order_id = i.order_id))                         AS silver_item_rows,
    (SELECT COUNT(*) FROM (SELECT order_id, order_item_id
                           FROM IDENTIFIER(:catalog || '.gold.fact_order_items')
                           GROUP BY ALL HAVING COUNT(*) > 1))                AS duplicated_keys;


-- 2. Grano de fact_orders: una fila por pedido ----------------------
SELECT
    COUNT(*)                     AS fact_rows,
    COUNT(DISTINCT order_id)     AS distinct_orders
FROM IDENTIFIER(:catalog || '.gold.fact_orders');


-- 3. El pago repartido por línea suma exactamente el pago del pedido
SELECT
    ROUND(SUM(allocated_payment_value), 2)                                    AS allocated_total,
    (SELECT ROUND(SUM(order_payment_value), 2)
       FROM IDENTIFIER(:catalog || '.gold.fact_orders') WHERE item_count > 0) AS order_payment_total
FROM IDENTIFIER(:catalog || '.gold.fact_order_items');


-- 4. Reconciliación Bronze = Silver + cuarentena ---------------------
SELECT 'orders' AS entity,
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.bronze.orders'))            AS bronze_rows,
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.orders'))            AS silver_rows,
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.orders_quarantine')) AS quarantine_rows
UNION ALL
SELECT 'order_items',
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.bronze.order_items')),
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.order_items')),
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.order_items_quarantine'))
UNION ALL
SELECT 'order_reviews',
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.bronze.order_reviews')),
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.order_reviews')),
       (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.silver.order_reviews_quarantine'));


-- 5. Motivos de cuarentena ------------------------------------------
SELECT 'orders' AS entity, _quarantine_reason, COUNT(*) AS rows
FROM IDENTIFIER(:catalog || '.silver.orders_quarantine') GROUP BY ALL
UNION ALL
SELECT 'customers', _quarantine_reason, COUNT(*)
FROM IDENTIFIER(:catalog || '.silver.customers_quarantine') GROUP BY ALL
UNION ALL
SELECT 'order_items', _quarantine_reason, COUNT(*)
FROM IDENTIFIER(:catalog || '.silver.order_items_quarantine') GROUP BY ALL
UNION ALL
SELECT 'order_reviews', _quarantine_reason, COUNT(*)
FROM IDENTIFIER(:catalog || '.silver.order_reviews_quarantine') GROUP BY ALL
ORDER BY entity, rows DESC;


-- 6. SCD2: clientes con más de una versión y sus vigencias ----------
SELECT customer_id, customer_city, customer_state, valid_from, valid_to, is_current
FROM IDENTIFIER(:catalog || '.gold.dim_customers')
WHERE customer_id IN (
    SELECT customer_id FROM IDENTIFIER(:catalog || '.gold.dim_customers')
    GROUP BY customer_id HAVING COUNT(*) > 1
)
ORDER BY customer_id, valid_from;


-- 7. Gobernanza: máscaras y filtros aplicados -----------------------
SELECT table_name, column_name, mask_name
FROM IDENTIFIER(:catalog || '.information_schema.column_masks')
WHERE table_schema = 'gold';

SELECT table_name, filter_name, target_columns
FROM IDENTIFIER(:catalog || '.information_schema.row_filters')
WHERE table_schema = 'gold';

-- Ejecutar con un usuario fuera del grupo privilegiado: debe ver
-- **RESTRINGIDO** y solo filas del estado configurado.
SELECT customer_state, customer_id, customer_city, customer_zip_code_prefix
FROM IDENTIFIER(:catalog || '.gold.dim_customers_secure')
LIMIT 10;
