# Calidad de datos

## Estrategia

Cada regla se escribe **una sola vez** como expresión SQL en `02_silver_calidad.py`
y se usa de dos formas:

1. **Expectation** de Lakeflow (`expect_all_or_drop` / `expect_all`): las métricas de
   filas válidas e inválidas por regla quedan en el event log del pipeline
   (consulta 4 de `sql/06_observabilidad.sql`).
2. **Motivo de cuarentena:** la tabla `silver.<entidad>_quarantine` guarda la fila
   completa con `_quarantine_reason`, que es la primera regla DROP que incumple.

Como la tabla limpia y la de cuarentena salen de la misma transformación y las mismas
reglas, **se reconcilian por construcción**: `bronze = silver + cuarentena`
(consulta 4 de `sql/validaciones.sql`). Las condiciones son *null-safe*: una regla que
evalúa a NULL cuenta como incumplida, para que un valor que no se pudo convertir
(`try_cast` → NULL) no pase como válido.

### Cuándo usar cada comportamiento

| Modo | Cuándo | Efecto |
|---|---|---|
| **DROP** | La fila no sirve para análisis: falta la clave, el valor es imposible o la fecha es incoherente | Sale de Silver y va a cuarentena con su motivo |
| **WARN** | Anomalía conocida que no invalida la fila; descartarla haría más daño que conservarla | Se conserva y se mide en el event log |
| **FAIL** | Invariante que Silver ya garantiza; si se rompe, es un bug del pipeline | La actualización se detiene antes de publicar métricas |

## Reglas

### Bronze
| Regla | Modo | Justificación |
|---|---|---|
| `sin_datos_rescatados` | WARN | Bronze no descarta nada; avisa si llegan columnas que no encajan en el schema |

### orders
| Regla | Modo | Justificación |
|---|---|---|
| `order_id_no_nulo`, `customer_id_no_nulo` | DROP | Sin clave no se puede unir con nada |
| `estado_valido` | DROP | Un estado fuera del catálogo rompe los filtros de negocio |
| `fecha_compra_valida` | DROP | Sin fecha no hay `date_key` ni análisis temporal |
| `aprobacion_despues_de_compra` | DROP | Fecha imposible |
| `entrega_despues_de_compra` | DROP | Fecha imposible; produciría tiempos de entrega negativos |
| `despacho_despues_de_aprobacion` | WARN | Pasa en el dataset original: es un desfase de registro del transportista. No afecta a ninguna métrica |
| `entrega_despues_de_despacho` | WARN | Mismo caso que la anterior |
| `entregado_tiene_fecha_entrega` | WARN | Pedido `delivered` sin fecha: se conserva para volumen e ingresos y queda fuera de las métricas de entrega |

### customers / sellers
| Regla | Modo | Justificación |
|---|---|---|
| `*_id_no_nulo` | DROP | Clave de negocio de la dimensión |
| `zip_formato_valido` | DROP | El CEP debe tener 5 dígitos (se guarda como texto para no perder ceros) |
| `estado_valido` | DROP | La UF tiene 2 letras; se usa en el row filter y en las métricas por estado |
| `zip_en_geolocalizacion` | WARN | Clave huérfana contra la tabla de referencia. Descartar al cliente borraría sus pedidos; solo se pierde el enriquecimiento geográfico |

### products
| Regla | Modo | Justificación |
|---|---|---|
| `product_id_no_nulo` | DROP | Clave de la dimensión |
| `categoria_informada`, `categoria_traducida` | WARN | Hay productos sin categoría o sin traducción. Se conservan con la categoría original o `sin_categoria` |
| `peso_no_negativo` | WARN | Atributo descriptivo; no invalida las ventas |

### order_items
| Regla | Modo | Justificación |
|---|---|---|
| `order_id_no_nulo`, `product_id_no_nulo`, `seller_id_no_nulo` | DROP | Una línea sin sus claves no se puede atribuir |
| `order_item_id_valido` | DROP | Forma parte de la clave del grano de `fact_order_items` |
| `precio_valido`, `flete_valido` | DROP | Importes negativos o nulos falsearían los ingresos |

### order_payments
| Regla | Modo | Justificación |
|---|---|---|
| `order_id_no_nulo`, `valor_pago_valido` | DROP | Un pago sin pedido o sin importe válido falsea los ingresos |
| `tipo_pago_conocido` | WARN | El origen trae `not_defined` en unos pocos pagos; el importe sigue siendo válido |

### order_reviews
| Regla | Modo | Justificación |
|---|---|---|
| `review_id_no_nulo`, `order_id_no_nulo` | DROP | Clave e integridad con el pedido |
| `nota_en_rango` | DROP | La nota debe estar entre 1 y 5; una nota no numérica llega como NULL y también se rechaza |

### Gold
| Regla | Tabla | Modo | Justificación |
|---|---|---|---|
| `date_key_informada` | ambos facts | FAIL | Silver ya garantiza la fecha de compra: si falta, el pipeline tiene un bug |
| `date_key_en_dim_date` | `fact_orders` | WARN | Avisa de que hay que ampliar el rango de `dim_date` en `config.yml` |
| `cliente_resuelto`, `vendedor_resuelto`, `producto_resuelto` | facts | WARN | Mide los pedidos cuya dimensión se quedó en cuarentena |

## Problemas del origen que se tratan antes de las reglas

- **Reseñas multilínea:** `review_comment_message` contiene saltos de línea y comillas.
  Con `multiLine` y `escape` en Auto Loader, cada reseña queda en una sola fila.
- **CEP con ceros a la izquierda:** se normaliza con `lpad(trim(zip), 5, '0')` y se guarda
  como STRING.
- **Tipos:** `try_cast` y `try_to_timestamp`. Un valor mal formado se convierte en NULL y
  lo captura su regla, en vez de romper el pipeline en modo ANSI.

## Evidencia

Resultados por regla: consulta 4 de `sql/06_observabilidad.sql`.
Motivos de cuarentena: consulta 5 de `sql/validaciones.sql`.

<!-- Añade aquí la tabla de resultados de tu ejecución real -->
