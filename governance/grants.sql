-- ============================================================
-- PERMISOS
-- ------------------------------------------------------------
-- Las máscaras protegen columnas; los GRANT deciden qué tablas
-- ve cada perfil. Los analistas consumen solo la capa *_secure,
-- los facts y las MVs agregadas. Las dim_* internas y Silver
-- quedan para ingeniería y para el propio pipeline.
-- ============================================================

GRANT USE CATALOG ON CATALOG {catalog} TO `{analyst_group}`;
GRANT USE SCHEMA ON SCHEMA {catalog}.{gold_schema} TO `{analyst_group}`;

GRANT SELECT ON TABLE {catalog}.{gold_schema}.dim_customers_secure TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.dim_sellers_secure   TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.dim_products         TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.dim_date             TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.fact_orders          TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.fact_order_items     TO `{analyst_group}`;

GRANT SELECT ON TABLE {catalog}.{gold_schema}.mv_entrega_por_estado              TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.mv_resenas_negativas_por_categoria TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.mv_evolucion_mensual               TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.mv_retraso_por_vendedor            TO `{analyst_group}`;
GRANT SELECT ON TABLE {catalog}.{gold_schema}.mv_ingresos_por_estado             TO `{analyst_group}`;
