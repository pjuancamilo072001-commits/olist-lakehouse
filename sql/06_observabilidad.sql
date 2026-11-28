-- ============================================================
-- 06 · OBSERVABILIDAD — system tables y event log
-- ------------------------------------------------------------
-- Ejecutar en un SQL warehouse. Parámetros (widgets del editor):
--   :pipeline_id   id del pipeline (Jobs & Pipelines → detalles)
--   :job_id        id del job lakehouse_workflow
--   :catalog       catálogo del entorno (p. ej. olist_dev)
-- Todas las consultas se filtran por MIS recursos: el consumo
-- total del workspace no dice nada del coste de este proyecto.
-- ============================================================


-- 1. Coste diario del pipeline: DBUs × precio de lista ------------
SELECT
    u.usage_date,
    u.sku_name,
    ROUND(SUM(u.usage_quantity), 3)                         AS dbus,
    ROUND(SUM(u.usage_quantity * lp.pricing.default), 2)    AS est_list_cost,
    FIRST(lp.currency_code)                                 AS currency
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices lp
    ON  u.sku_name = lp.sku_name
    AND u.cloud    = lp.cloud
    AND u.usage_start_time >= lp.price_start_time
    AND (lp.price_end_time IS NULL OR u.usage_start_time < lp.price_end_time)
WHERE u.usage_metadata.dlt_pipeline_id = :pipeline_id
  AND u.usage_unit = 'DBU'
  AND u.usage_date >= current_date() - INTERVAL 30 DAYS
GROUP BY u.usage_date, u.sku_name
ORDER BY u.usage_date DESC, est_list_cost DESC;


-- 2. Coste del job completo (tareas de gobernanza incluidas) --------
SELECT
    u.usage_metadata.job_run_id                             AS job_run_id,
    MIN(u.usage_start_time)                                 AS started,
    ROUND(SUM(u.usage_quantity), 3)                         AS dbus,
    ROUND(SUM(u.usage_quantity * lp.pricing.default), 2)    AS est_list_cost
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices lp
    ON  u.sku_name = lp.sku_name
    AND u.cloud    = lp.cloud
    AND u.usage_start_time >= lp.price_start_time
    AND (lp.price_end_time IS NULL OR u.usage_start_time < lp.price_end_time)
WHERE u.usage_metadata.job_id = :job_id
  AND u.usage_unit = 'DBU'
GROUP BY u.usage_metadata.job_run_id
ORDER BY started DESC;


-- 3. Linaje Bronze → Silver → Gold de mis tablas -------------------
SELECT DISTINCT
    source_table_full_name,
    target_table_full_name,
    entity_type
FROM system.access.table_lineage
WHERE target_table_catalog = :catalog
  AND source_table_full_name IS NOT NULL
  AND target_table_full_name IS NOT NULL
ORDER BY target_table_full_name, source_table_full_name;


-- 4. Calidad: resultado de cada expectation por actualización -------
WITH expectations AS (
    SELECT
        timestamp,
        origin.update_id,
        explode(
            from_json(
                details:flow_progress:data_quality:expectations,
                'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
            )
        ) AS e
    FROM event_log(:pipeline_id)
    WHERE event_type = 'flow_progress'
      AND details:flow_progress:data_quality:expectations IS NOT NULL
)
SELECT
    update_id,
    e.dataset,
    e.name                       AS expectation,
    SUM(e.passed_records)        AS passed_records,
    SUM(e.failed_records)        AS failed_records,
    ROUND(100.0 * SUM(e.failed_records)
          / NULLIF(SUM(e.passed_records) + SUM(e.failed_records), 0), 3) AS failed_pct
FROM expectations
GROUP BY update_id, e.dataset, e.name
ORDER BY update_id DESC, failed_records DESC;


-- 5. Auditoría: quién consulta las tablas con PII ------------------
SELECT
    event_time,
    user_identity.email                 AS user_email,
    action_name,
    request_params.full_name_arg        AS table_name
FROM system.access.audit
WHERE service_name = 'unityCatalog'
  AND action_name IN ('getTable', 'generateTemporaryTableCredential')
  AND request_params.full_name_arg LIKE concat(:catalog, '.%.dim_customers%')
  AND event_date >= current_date() - INTERVAL 30 DAYS
ORDER BY event_time DESC
LIMIT 200;
