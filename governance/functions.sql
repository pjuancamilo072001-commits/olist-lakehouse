-- ============================================================
-- FUNCIONES DE GOBERNANZA (Unity Catalog)
-- ------------------------------------------------------------
-- Se crean ANTES de ejecutar el pipeline, porque las tablas
-- *_secure las referencian en su definición.
-- Marcadores sustituidos por src/jobs/05_governance_apply.py:
--   {catalog} {gold_schema} {privileged_group} {restricted_state}
--
-- is_account_group_member evalúa grupos de CUENTA. Un grupo
-- local del workspace (como el 'admins' por defecto) no cuenta.
-- ============================================================

-- Texto PII (identificadores, ciudad): oculto por completo
CREATE OR REPLACE FUNCTION {catalog}.{gold_schema}.mask_pii_text(value STRING)
RETURNS STRING
COMMENT 'Devuelve el valor solo a {privileged_group}. Al resto, **RESTRINGIDO**'
RETURN CASE
    WHEN is_account_group_member('{privileged_group}') THEN value
    ELSE '**RESTRINGIDO**'
END;

-- Código postal: se conservan los 2 primeros dígitos (región postal)
CREATE OR REPLACE FUNCTION {catalog}.{gold_schema}.mask_zip_code(value STRING)
RETURNS STRING
COMMENT 'Código postal completo para {privileged_group}. Al resto, solo la región (12***)'
RETURN CASE
    WHEN is_account_group_member('{privileged_group}') THEN value
    WHEN value IS NULL THEN NULL
    ELSE concat(left(value, 2), '***')
END;

-- Row filter: el equipo regional solo ve clientes de su estado
CREATE OR REPLACE FUNCTION {catalog}.{gold_schema}.filter_by_state(state STRING)
RETURNS BOOLEAN
COMMENT '{privileged_group} ve todo. El resto solo filas de {restricted_state}'
RETURN is_account_group_member('{privileged_group}') OR state = '{restricted_state}';
