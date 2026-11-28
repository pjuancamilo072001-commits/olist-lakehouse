# Olist Lakehouse · Databricks Lakeflow + Unity Catalog

Lakehouse de punta a punta sobre el dataset público de e-commerce brasileño **Olist**
(~100k pedidos, 9 tablas): ingesta incremental, calidad de datos con cuarentena,
modelo dimensional con historia SCD Tipo 2, gobernanza en Unity Catalog y despliegue
dev → prd con Databricks Asset Bundles.

> **Stack:** Databricks Lakeflow Declarative Pipelines (Python + SQL) · Auto Loader ·
> Delta Lake · Unity Catalog (column masks, row filters, tags) · Materialized Views ·
> Liquid Clustering · System tables · Asset Bundles · GitHub Actions · PySpark

---

## Qué resuelve

Un equipo comercial necesita responder cinco preguntas con datos fiables y
sin exponer datos personales de clientes:

| Pregunta de negocio | Vista |
|---|---|
| ¿Cuánto tarda la entrega por estado y cuántos pedidos llegan tarde? | `mv_entrega_por_estado` |
| ¿Qué categorías concentran reseñas negativas (nota ≤ 2)? | `mv_resenas_negativas_por_categoria` |
| ¿Cómo evolucionan mes a mes los pedidos y el ticket medio? | `mv_evolucion_mensual` |
| ¿Qué vendedores entregan después de la fecha prometida? | `mv_retraso_por_vendedor` |
| ¿Qué estados generan más ingreso? | `mv_ingresos_por_estado` |

## Arquitectura

```mermaid
flowchart LR
    S3[("CSV en un Volume de UC<br/>1 carpeta por tabla")] -->|Auto Loader| B

    subgraph P["Lakeflow pipeline (incremental)"]
        B["BRONZE<br/>9 streaming tables<br/>todo STRING + _source_file"]
        B -->|expectations DROP / WARN| SV["SILVER<br/>tipado y validado"]
        B -.->|misma regla| Q["SILVER _quarantine<br/>fila + motivo"]
        SV -->|apply_changes SCD2| H["*_history"]
        H --> D["dim_* con SK por versión"]
        SV --> F["fact_orders<br/>fact_order_items"]
        D -->|point-in-time join| F
        F --> MV["5 Materialized Views (SQL)"]
        D --> SEC["dim_*_secure<br/>masks + row filter"]
    end

    MV --> DASH["Dashboard"]
    SEC --> AN["Analistas"]
```

Un job orquesta tres tareas: **crear funciones de gobernanza → pipeline → tags y permisos**.
El mismo código se despliega en dev y prd cambiando solo el target del bundle.

## Modelo dimensional

```mermaid
erDiagram
    dim_customers ||--o{ fact_orders : customer_sk
    dim_date ||--o{ fact_orders : date_key
    dim_customers ||--o{ fact_order_items : customer_sk
    dim_sellers ||--o{ fact_order_items : seller_sk
    dim_products ||--o{ fact_order_items : product_sk
    dim_date ||--o{ fact_order_items : date_key
    fact_orders ||--|{ fact_order_items : order_id

    fact_orders {
        string order_id PK "grano: 1 fila por pedido"
        double order_payment_value
        int delivery_days
        int delay_days
        boolean is_late
        int review_score
    }
    fact_order_items {
        string order_id PK "grano: 1 fila por línea"
        int order_item_id PK
        double price
        double freight_value
        double allocated_payment_value
    }
```

Detalle y justificación por dimensión en [`docs/modelo_dimensional.md`](docs/modelo_dimensional.md).

## Decisiones de diseño

- **Dos facts con grano explícito.** Pagos y reseñas son 1:N con el pedido; se agregan
  *antes* de unir. El pago del pedido se reparte entre sus líneas en proporción al importe,
  así `SUM(allocated_payment_value)` cuadra exactamente con lo cobrado.
- **Surrogate keys por versión** (`sha2(clave || __START_AT)`) y **join por vigencia**:
  cada pedido apunta a la versión de cliente, vendedor y producto vigente en su fecha de compra.
- **Una regla de calidad, dos usos.** Cada regla se escribe una vez como SQL y alimenta la
  expectation (métricas en el event log) y el motivo en la tabla de cuarentena.
  Por construcción, `bronze = silver + cuarentena`.
- **DROP, WARN o FAIL según el impacto**, no por defecto. Por ejemplo, un CEP que no aparece en
  geolocalización es WARN: descartar a ese cliente borraría sus pedidos del análisis.
- **Gobernanza declarada en el pipeline.** En tablas gestionadas por Lakeflow, un
  `ALTER ... SET MASK` externo se deshace en el siguiente refresco; por eso las máscaras y el
  row filter viven en la definición de `dim_*_secure`. Ninguna tabla del pipeline lee la capa
  enmascarada, así que las métricas no dependen de quién refresca.
- **Configuración inyectada.** Los notebooks no conocen rutas ni entornos: `catalog`,
  esquemas y `config_path` llegan del bundle; `configs/config.yml` solo guarda lo que cambia
  por entorno (origen de datos, rango de fechas, grupos).

## Problemas que encontré y cómo los resolví

Durante el desarrollo aparecieron errores que no se veían en el código, pero sí en los números.
Así los detecté y corregí:

| Problema | Síntoma | Solución |
|---|---|---|
| **Fan-out en el fact.** `orders ⨝ items ⨝ payments ⨝ reviews` sin agregar | En los datos de prueba, 12 filas para 5 pedidos e ingresos de 925 cuando lo cobrado era 430 | Grano explícito, agregación previa y reparto proporcional del pago |
| **"Retraso" mal definido** como compra → entrega | El % de pedidos con retraso salía ~100% | `delay_days` = entrega real − fecha prometida |
| **Versiones SCD2 falsas** | Reingestar el mismo archivo abría una versión nueva | `track_history_column_list` solo con atributos de negocio |
| **Máscaras aplicadas con `ALTER`** sobre tablas del pipeline | Se perdían tras un refresco y rompían el join del fact | Máscaras en la definición de una capa `*_secure` |
| **Reseñas partidas** por saltos de línea en el comentario | Filas basura en cuarentena | `multiLine` + `escape` en Auto Loader |
| **CEP como entero** | `01151` → `1151` | CEP como texto de 5 dígitos |

Cada caso tiene una comprobación en [`tests/local_run.py`](tests/local_run.py).

## Estructura

```
├── databricks.yml                 # bundle: pipeline, job, esquemas, targets dev/prd
├── configs/config.yml             # parámetros por entorno
├── src/pipeline/
│   ├── 01_bronze_ingesta.py       # Auto Loader → 9 streaming tables
│   ├── 02_silver_calidad.py       # tipado, expectations y cuarentena
│   ├── 03_gold_dimensional.py     # SCD2, dimensiones, facts, capa *_secure
│   └── 04_gold_materialized_views.sql
├── src/jobs/05_governance_apply.py  # funciones UC, tags y permisos
├── governance/                    # functions.sql · classification_tags.sql · grants.sql
├── sql/
│   ├── 06_observabilidad.sql      # coste, linaje, calidad, auditoría
│   └── validaciones.sql           # grano, reconciliación, SCD2, máscaras
├── tests/local_run.py             # pipeline sobre datos de muestra
└── docs/                          # arquitectura, modelo, calidad, gobernanza, despliegue
```

## Cómo ejecutarlo

**Requisitos:** workspace con Unity Catalog y serverless, catálogos `olist_dev` / `olist_prd`,
grupos de cuenta `olist_data_admins` y `olist_analysts`, y la
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/).

1. Pon tu workspace en los `host` de `databricks.yml` y despliega (crea esquemas, el Volume
   de aterrizaje, el pipeline y el job):
   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
2. Descarga el dataset de [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
   y sube cada CSV a su carpeta del Volume:
   ```bash
   databricks fs cp olist_orders_dataset.csv dbfs:/Volumes/olist_dev/bronze/landing/orders/
   databricks fs cp olist_customers_dataset.csv dbfs:/Volumes/olist_dev/bronze/landing/customers/
   # ... una carpeta por tabla, con los nombres de `tables` en configs/config.yml
   ```
3. Ejecuta el job:
   ```bash
   databricks bundle run lakehouse_workflow -t dev
   ```
4. Comprueba el resultado con `sql/validaciones.sql`.

Para probar la ingesta incremental, sube un segundo CSV a la misma carpeta y vuelve a lanzar el job:
solo se procesa el archivo nuevo.

Promoción a producción: [`docs/despliegue.md`](docs/despliegue.md).

## Pruebas

```bash
pip install pyspark==3.5.3 pyyaml
python tests/local_run.py
```

Ejecuta los notebooks reales con PySpark local y un módulo `dlt` simulado, sobre datos de
muestra con los casos difíciles: un pedido con 2 líneas, 2 pagos y 2 reseñas; una reseña
multilínea; reglas que deben ir a cuarentena y otras que solo avisan; y una segunda tanda donde
un cliente cambia de ciudad. Valida la lógica, no el motor de Lakeflow. El CI
(`.github/workflows/validate.yml`) la ejecuta en cada PR junto con lint, validación de
`config.yml` y `bundle validate`.

## Resultados

<!-- Añade aquí capturas reales: dashboard, grafo del pipeline, event log de calidad,
     una consulta a dim_customers_secure como usuario no privilegiado. -->

## Limitaciones conocidas

- Olist no trae fechas de vigencia de negocio: la vigencia SCD2 se basa en la fecha de
  ingesta, y la primera versión se considera vigente desde siempre.
- Una línea de pedido cuyo pedido está en cuarentena no entra en `fact_order_items`
  (no tiene fecha ni cliente fiables). Queda visible en la cuarentena de `orders`.
- El refresco incremental de las Materialized Views lo decide Databricks. Revisa en el event
  log (`planning_information`) qué técnica usó en cada actualización.

## Datos

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
licencia CC BY-NC-SA 4.0.

---

**Autor:** Juan Camilo Peña Ayala · [LinkedIn](https://www.linkedin.com/in/juancamiloayala) · [GitHub](https://github.com/pjuancamilo072001-commits)
