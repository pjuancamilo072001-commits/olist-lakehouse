# Observabilidad

Todas las consultas están en [`sql/06_observabilidad.sql`](../sql/06_observabilidad.sql)
y se filtran por **los recursos de este proyecto** (`:pipeline_id`, `:job_id`, `:catalog`).
En un workspace compartido, el consumo total no dice nada del coste propio.

| # | Fuente | Pregunta |
|---|---|---|
| 1 | `system.billing.usage` + `list_prices` | ¿Cuántas DBUs y cuánto coste de lista consume el pipeline al día, por SKU? |
| 2 | `system.billing.usage` | ¿Cuánto cuesta cada ejecución del job completo? |
| 3 | `system.access.table_lineage` | ¿Qué tabla alimenta a cuál, de Bronze a las MVs? |
| 4 | `event_log(pipeline_id)` | ¿Cuántas filas pasa y cuántas incumple cada expectation en cada actualización? |
| 5 | `system.access.audit` | ¿Quién consulta las dimensiones con PII? |

## Cómo leer el coste

- `usage_quantity` se mide en unidades distintas según el SKU (DBU, GB, horas). Solo se
  suma con `usage_unit = 'DBU'`.
- El coste se calcula con el **precio de lista** vigente en la fecha de uso. No incluye
  descuentos contractuales.
- Comparar el coste de una actualización incremental con el de un `full_refresh` es la
  forma más directa de cuantificar el ahorro del diseño incremental.

## Resultados

<!-- Ejecuta las consultas sobre tu pipeline y pega aquí los resultados y tu lectura:
     coste medio por actualización, SKU dominante, reglas con más incumplimientos,
     y una captura del grafo de linaje. No uses cifras del workspace completo. -->
