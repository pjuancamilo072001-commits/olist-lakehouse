# Modelo dimensional

## Grano de los hechos

La pregunta central del modelado es **qué representa una fila**. Olist tiene tres
relaciones 1:N con el pedido: líneas (`order_items`), pagos (`order_payments`) y
reseñas (`order_reviews`). Unir las cuatro tablas sin agregar produce
`líneas × pagos × reseñas` filas por pedido y multiplica cualquier suma.

Por eso hay dos facts, cada uno con su grano:

| Fact | Grano | Medidas | Claves |
|---|---|---|---|
| `fact_orders` | 1 fila por `order_id` | `order_payment_value`, `order_items_value`, `item_count`, `payment_count`, `delivery_days`, `delay_days`, `is_late`, `review_score` | `customer_sk`, `date_key` |
| `fact_order_items` | 1 fila por `(order_id, order_item_id)` | `price`, `freight_value`, `item_gross_value`, `allocated_payment_value` | `customer_sk`, `seller_sk`, `product_sk`, `date_key` |

Cómo se construye `fact_orders`:

- **Pagos:** `SUM(payment_value)` por pedido antes de unir.
- **Reseñas:** si un pedido tiene varias, se toma la última por `review_answer_timestamp`.
- **Líneas:** número de líneas e importe por pedido.

En `fact_order_items`, el pago del pedido se reparte entre sus líneas en proporción a
`price + freight_value`. La suma del reparto coincide con el pago real, y eso se
comprueba en `sql/validaciones.sql`.

Las preguntas que cruzan atributos de línea con métricas de pedido (por ejemplo, la tasa de
reseñas negativas por categoría) primero reducen a pares `(pedido, categoría)` distintos y
luego se unen a `fact_orders`. Así un pedido no se cuenta dos veces.

### Definiciones de entrega

| Medida | Fórmula | Significado |
|---|---|---|
| `delivery_days` | entrega al cliente − compra | tiempo total de entrega |
| `delay_days` | entrega al cliente − fecha estimada | retraso frente a lo prometido (negativo = antes) |
| `is_late` | `delay_days > 0` | pedido entregado tarde |

## Dimensiones

| Dimensión | Historia | Clave natural | Atributos que abren versión | Por qué |
|---|---|---|---|---|
| `dim_customers` | SCD2 | `customer_id` | CEP, ciudad, estado, `customer_unique_id` | Un cambio de ubicación no debe reescribir la geografía de pedidos pasados |
| `dim_sellers` | SCD2 | `seller_id` | CEP, ciudad, estado | El estado del vendedor explica plazos de entrega; hay que conservar el histórico |
| `dim_products` | SCD2 | `product_id` | categoría, peso, medidas | Una recategorización no debe mover ventas antiguas de categoría |
| `dim_date` | estática | `date_key` | — | Se genera a partir de un rango; no cambia |

### Cómo se implementa la SCD2

1. `apply_changes(stored_as_scd_type=2)` sobre la tabla Silver en streaming escribe
   `*_history` con `__START_AT` / `__END_AT`.
2. `sequence_by = _ingestion_timestamp`.
3. `track_history_column_list` contiene **solo atributos de negocio**: si se reingesta el
   mismo archivo, cambia `_ingestion_timestamp` pero no se abre versión.
4. `dim_*` se construye sobre la historia y añade:
   - `*_sk = sha2(clave_natural || __START_AT)`: una clave distinta por versión.
   - `valid_from` / `valid_to`: intervalo `[desde, hasta)`. La primera versión empieza en
     `1900-01-01` y la versión abierta termina en `9999-12-31`.
   - `is_current`.

### Join por vigencia (point-in-time)

```text
fact.natural_key = dim.natural_key
AND order_purchase_timestamp >= dim.valid_from
AND order_purchase_timestamp <  dim.valid_to
```

**Limitación de los datos:** Olist no trae fechas de vigencia de negocio, así que la
vigencia viene de la fecha de ingesta (2026), mientras que los pedidos son de 2016–2018.
Si la primera versión empezara en su `__START_AT`, ningún pedido histórico encontraría
cliente. Por eso la primera versión se considera vigente desde el origen. Los cambios
posteriores sí se aplican a los pedidos que llegan después.

**Nota sobre `customer_id`:** en Olist, `customer_id` se genera por pedido y la persona
real es `customer_unique_id`. Se mantiene `customer_id` como clave porque es la que trae
`orders`. `customer_unique_id` queda como atributo, para contar clientes únicos.

## Liquid Clustering

Los dos facts se declaran con `cluster_by=["date_key"]`. La mayoría de las consultas
(evolución mensual, comparación de periodos, filtros del dashboard) filtran o agrupan por
fecha, y `date_key` es un entero de cardinalidad media, buen candidato para el *data
skipping*. Liquid Clustering permite cambiar la clave más adelante sin reescribir la tabla.
