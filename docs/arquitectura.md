# Arquitectura

## Capas

| Capa | Tipo de objeto | Lectura | Contenido |
|---|---|---|---|
| Bronze | Streaming tables | Auto Loader (incremental por archivo) | CSV tal cual, todo STRING, más `_source_file`, `_ingestion_timestamp` y `_rescued_data` |
| Silver | Streaming tables (+ 2 MVs de referencia) | `readStream` desde Bronze | Tipado, normalizado y validado; tablas `_quarantine` con el motivo |
| Gold dimensional | `*_history` (streaming, SCD2) y dimensiones y facts (MVs) | `apply_changes` desde Silver en streaming; batch para dims y facts | Modelo estrella con SK por versión |
| Gold analítica | Materialized Views en SQL | Sobre facts y dims | Las 5 respuestas de negocio |

**Por qué Silver es streaming:** `apply_changes` consume su origen como stream. Si Silver
fuera una vista materializada que se recalcula entera, el stream detectaría filas
reescritas y fallaría en la siguiente carga de datos nuevos. Con Silver en streaming,
cada archivo nuevo recorre Bronze → Silver → SCD2 una sola vez.

`geolocation` y `category_translation` son tablas de referencia pequeñas. Se publican
como MVs y se unen como el lado estático de un *stream-static join*.

## Orquestación

```mermaid
flowchart LR
    A[governance_functions] --> B[refresh_pipeline] --> C[governance_post]
```

Todo se despliega con un Asset Bundle (`databricks.yml`): esquemas, pipeline y job.
Detalle en [`despliegue.md`](despliegue.md).

## Materialized Views y refresco incremental

Una Materialized View guarda el resultado de una consulta y Databricks la mantiene al
día. En cada refresco elige entre:

- **Incremental:** procesa solo los cambios de las tablas de origen (requiere
  compute serverless, orígenes Delta con *row tracking* y operaciones soportadas: joins,
  agregaciones, filtros).
- **Completo:** recalcula toda la consulta cuando no puede derivar el cambio de forma segura.
  Pasa, por ejemplo, con funciones no deterministas, con cambios en la definición o cuando
  el coste estimado del incremental supera al del completo.

**Frente a `CREATE OR REPLACE TABLE` / `INSERT OVERWRITE` programado:**

- No hay que escribir la lógica de qué recalcular: el motor la deriva de la consulta.
- Cuando el refresco puede ser incremental, lee solo lo que cambió en vez de toda la historia.
- La MV se actualiza como parte del grafo del pipeline, en orden y con linaje.

Cada actualización registra en el event log qué técnica se usó (`planning_information`).
Esa es la evidencia de si el refresco fue incremental.

Decisiones que favorecen el incremental en este proyecto:

- Los joins se hacen por columnas (`customer_sk`), no por expresiones calculadas en el
  predicado (`sha2(...)`).
- Las MVs no leen tablas con máscaras ni row filters.
- No se usa `ORDER BY` dentro de las MVs (el orden se decide al consultar).

## Liquid Clustering

`cluster_by=["date_key"]` en `fact_orders` y `fact_order_items`. La justificación está en
[`modelo_dimensional.md`](modelo_dimensional.md#liquid-clustering).
