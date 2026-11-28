# Gobernanza en Unity Catalog

## Diseño

| Capa | Quién la usa | Protección |
|---|---|---|
| `silver.*`, `gold.*_history`, `gold.dim_customers`, `gold.dim_sellers` | Pipeline e ingeniería | Sin `GRANT` a analistas |
| `gold.dim_customers_secure`, `gold.dim_sellers_secure` | Analistas | Column masks + row filter |
| `gold.fact_*`, `gold.dim_products`, `gold.dim_date`, `gold.mv_*` | Analistas y dashboard | Sin PII; acceso con `GRANT SELECT` |

**Por qué una capa `*_secure` separada:**

1. En tablas gestionadas por un pipeline, las máscaras y los row filters se declaran en la
   definición. Un `ALTER TABLE ... SET MASK` externo se deshace en el siguiente refresco.
2. Si los facts o las MVs leyeran la tabla enmascarada, el resultado dependería de quién
   refresca el pipeline. Con una identidad sin privilegios, `customer_id` valdría
   `**RESTRINGIDO**` y los joins devolverían vacío sin dar error.
   Ninguna tabla del pipeline lee la capa `*_secure`.

## Funciones (`governance/functions.sql`)

| Función | Lógica | Se aplica a |
|---|---|---|
| `mask_pii_text(value)` | Grupo privilegiado: valor real. Resto: `**RESTRINGIDO**` | `customer_id`, `customer_unique_id`, `customer_city`, `seller_city` |
| `mask_zip_code(value)` | Grupo privilegiado: CEP completo. Resto: región postal (`01***`) | `customer_zip_code_prefix`, `seller_zip_code_prefix` |
| `filter_by_state(state)` | Grupo privilegiado: todas las filas. Resto: solo el estado configurado | row filter de `dim_customers_secure` sobre `customer_state` |

- Las funciones son genéricas: una máscara por *tipo* de dato, reutilizada en varias columnas.
- El grupo privilegiado y el estado del row filter vienen de `configs/config.yml`.
- `is_account_group_member` evalúa **grupos de cuenta**. El grupo `admins` local del
  workspace no cuenta, por eso se usa un grupo de cuenta propio (`olist_data_admins`).
- `customer_sk` y `customer_state` quedan visibles: el analista puede unir con los facts y
  agregar por estado sin ver quién es el cliente.

**Política del row filter:** el equipo comercial regional de São Paulo solo trabaja con
clientes de SP. Se aplica sobre la dimensión de consumo; las métricas agregadas por estado
(`mv_*`) no contienen PII y siguen mostrando el país completo.

## Clasificación (`governance/classification_tags.sql`)

| Tag | Valores | Uso |
|---|---|---|
| `pii` | `true` / `false` | Columnas que identifican o localizan a una persona |
| `sensitivity` | `high` / `medium` / `low` | Nivel de daño si se filtra |
| `classification` | `surrogate_key` / `natural_key` | Claves del modelo estrella |

Los tags se aplican tanto a la dimensión interna como a la de consumo, para que cualquier
búsqueda por `pii = true` en el catálogo encuentre todas las copias.

## Orden de ejecución (job `lakehouse_workflow`)

1. `governance_functions`: crea o actualiza las funciones (las tablas `*_secure` las referencian).
2. `refresh_pipeline`.
3. `governance_post`: tags y `GRANT`. Muestra en su salida `information_schema.column_masks`
   y `column_tags` como evidencia.

## Cómo comprobarlo

Consulta 7 de `sql/validaciones.sql`, ejecutada dos veces:
- como miembro de `olist_data_admins`: valores reales y todos los estados;
- como miembro de `olist_analysts`: `**RESTRINGIDO**`, CEP `01***` y solo SP.

<!-- Añade aquí las dos capturas -->
