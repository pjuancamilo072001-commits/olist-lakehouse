# Dashboard "Análisis comercial Olist"

Construido sobre las Materialized Views de Gold. Una página, cinco widgets:

| Widget | Dataset | Tipo | Eje X | Eje Y | Notas |
|---|---|---|---|---|---|
| Tiempo de entrega por estado | `mv_entrega_por_estado` | Barras horizontales | `avg_delivery_days` | `customer_state` | Tooltip con `late_rate_pct` y `delivered_orders` |
| Categorías con más reseñas negativas | `mv_resenas_negativas_por_categoria` | Barras horizontales | `negative_review_rate_pct` | `category` | Top 15, ordenado descendente |
| Evolución mensual | `mv_evolucion_mensual` | Combo: barras + línea | `month_start` (temporal) | `total_orders` (barras) · `average_ticket` (línea, eje secundario) | Usar `month_start`, no `month`: con `month` se mezclan los años |
| Vendedores con más retrasos | `mv_retraso_por_vendedor` | Barras horizontales | `late_rate_pct` | `seller_id` | Top 15; `seller_state` como color |
| Ingresos por estado | `mv_ingresos_por_estado` | Barras | `customer_state` | `total_revenue` | Ticket medio en el tooltip |

**Buenas prácticas aplicadas:**
- Las tasas se muestran como tasa (`*_pct`), no como conteo.
- No se suman promedios: cada MV ya devuelve una fila por categoría, así que el widget usa el
  valor tal cual, sin agregar.
- El catálogo se elige con un parámetro del dashboard (`olist_dev` / `olist_prd`), en vez
  de escribirlo a mano en cada dataset.

Tras crearlo, expórtalo como `dashboards/olist_comercial.lvdash.json` (sin espacios ni
tildes en el nombre) y añádelo al bundle en `resources.dashboards`.
