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
Los dos primeros los medí sobre el dataset completo, comparando el diseño anterior con el actual:

| Problema | Síntoma (datos reales) | Solución |
|---|---|---|
| **Fan-out en el fact.** `orders ⨝ items ⨝ payments ⨝ reviews` sin agregar | 119.143 filas en vez de 112.650 líneas de pedido. **Ingresos inflados un 28,6%**: 20,58 M frente a 16,01 M realmente cobrados | Grano explícito, agregación previa y reparto proporcional del pago (cuadra con lo cobrado al céntimo de redondeo) |
| **"Retraso" mal definido** como compra → entrega | **100%** de pedidos "con retraso". El dato real es **6,8%** | `delay_days` = entrega real − fecha prometida |
| **Versiones SCD2 falsas** | Reingestar el mismo archivo abría una versión nueva | `track_history_column_list` solo con atributos de negocio |
| **Máscaras aplicadas con `ALTER`** sobre tablas del pipeline | Se perdían tras un refresco y rompían el join del fact | Máscaras en la definición de una capa `*_secure` |
| **Reseñas partidas** por saltos de línea en el comentario | Filas basura en cuarentena | `multiLine` + `escape` en Auto Loader |
| **CEP como entero** | `01151` → `1151` | CEP como texto de 5 dígitos |

Y dos que solo aparecieron al desplegar en Databricks:

| Problema | Síntoma | Solución |
|---|---|---|
| **`;` dentro de un literal SQL** | El notebook de gobernanza parte las sentencias por `;` y cortó un `COMMENT` a la mitad: `PARSE_SYNTAX_ERROR` | Sin `;` en los literales de `governance/*.sql` |
| **Prefijo de los esquemas en modo `development`** | El bundle crea `dev_<usuario>_bronze`, pero la ruta del Volume estaba escrita a mano con `bronze` | La ruta del Volume la calcula el bundle y llega al pipeline como parámetro |

Los casos de modelado tienen una comprobación en [`tests/local_run.py`](tests/local_run.py).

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

Probado en **Databricks Free Edition** (serverless, un solo workspace: dev y prd se separan
por catálogo).

**Preparación (una vez):**
- Catálogos `olist_dev` y `olist_prd`.
- Grupos de cuenta `olist_data_admins` (con tu usuario dentro) y `olist_analysts`.
- Tu workspace en los `host` de `databricks.yml`.

**Despliegue:**

1. Clona el repositorio como **Git folder** en Databricks, abre `databricks.yml` y, en el panel
   **Deployments**, despliega el target `dev`. Con la CLI es equivalente:
   `databricks bundle deploy -t dev`.
2. Descarga el dataset de [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
   y sube cada CSV a su carpeta del Volume `landing`, con los nombres de `tables` en
   `configs/config.yml` (`orders/`, `customers/`...). En dev el esquema lleva el prefijo del
   modo desarrollo: `/Volumes/olist_dev/dev_<usuario>_bronze/landing/`.
3. Ejecuta el job `olist_lakehouse_workflow_dev` (**Run now** o
   `databricks bundle run lakehouse_workflow -t dev`).
4. Para promover: despliega el target `prd`, copia los CSV a `/Volumes/olist_prd/bronze/landing/`
   y ejecuta `olist_lakehouse_workflow_prd`.
5. Comprueba el resultado con `sql/validaciones.sql`.

Para probar la ingesta incremental, sube un segundo CSV a la misma carpeta y vuelve a lanzar el job:
solo se procesa el archivo nuevo.

Detalle de la promoción: [`docs/despliegue.md`](docs/despliegue.md).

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

Ejecución sobre el dataset completo de Olist en Databricks Free Edition.

**Pipeline:** 41 tablas de Bronze a Gold en unos 2,5 minutos (serverless).

![Grafo del pipeline](docs/img/pipeline_grafo.png)

**Promoción a prd:** el mismo código, desplegado cambiando solo el target del bundle.

![Job de prd en verde](docs/img/job_prd.png)

**Validaciones** (`sql/validaciones.sql`, catálogo `olist_prd`):

| Comprobación | Resultado |
|---|---|
| `fact_order_items` = líneas de pedido en Silver | 112.650 = 112.650  |
| `fact_orders` = pedidos distintos | 99.441 = 99.441  |
| Pago repartido por línea = pago real | 15.846.281,07 frente a 15.846.280,17  (0,90 de redondeo en 112K líneas) |
| Reseñas multilínea | 99K reseñas en una fila cada una, 0 en cuarentena  |
| Reglas WARN | ~1,4K avisos en pedidos (desfases del transportista) y 623 en productos (sin categoría o sin traducción): las filas se conservan y se miden en el event log |

**Gobernanza:** la misma consulta sobre `dim_customers_secure`, ejecutada por dos perfiles.

| Administrador (`olist_data_admins`) | Analista (sin privilegios) |
|---|---|
| ![Vista de administrador](docs/img/gobernanza_admin.png) | ![Vista de analista](docs/img/gobernanza_analista.png) |

El analista ve `**RESTRINGIDO**` en identificadores y ciudad, solo la región del código
postal (`04***`) y únicamente clientes de SP. Las políticas aplicadas:

![Máscaras y row filter](docs/img/gobernanza_politicas.png)

![Antes y después de corregir el modelo](docs/img/antes_despues.png)

## Hallazgos de negocio

Lo que responden las vistas de Gold sobre los ~99K pedidos de 2016–2018:

1. **Llegar tarde hunde la reseña.** Los pedidos entregados tarde tienen una nota media de
   **2,27** frente a **4,29** de los que llegan a tiempo, y **el 62,4% recibe una reseña
   negativa** (≤ 2), frente al 9,3%: casi 7 veces más. Solo el 6,8% de los pedidos llega tarde,
   pero acumula **cerca de un tercio (32%) de todas las reseñas negativas**. Cumplir la fecha prometida es la palanca
   más directa sobre la reputación.

2. **La distancia a São Paulo define el plazo.** SP recibe en **8,7 días** de media; los estados
   del norte superan los 20 días, y Roraima llega a **29,3** (3,4 veces más). Pero el plazo largo
   no implica retraso: en AP y AM la entrega es lenta y aun así solo un 3% llega tarde, porque
   la fecha prometida ya lo contempla.

3. **El problema está en la promesa, no en la distancia.** Los mayores **% de retraso** se dan
   en el nordeste (Alagoas **21,4%**, Maranhão 17,4%, Sergipe 15,2%) y, sobre todo, en
   **Río de Janeiro: 12,1%** de retraso con 12.350 pedidos, frente al 4,6% de Minas Gerais con
   un volumen parecido. RJ suma unos 1.500 pedidos tardíos, casi tantos como SP
   (unos 1.800) con un tercio de sus pedidos. Es el primer sitio donde revisar el cálculo de la fecha estimada.

4. **Tres estados concentran el 62,5% de los ingresos:** SP (37,4%), RJ (13,4%) y MG (11,7%).

5. **Muebles de oficina: la categoría problemática con volumen.** `office_furniture` tiene un
   **22,6%** de reseñas negativas sobre 1.263 pedidos reseñados. `fashion_male_clothing` tiene
   la tasa más alta (26,1%), pero con solo 111 pedidos. Los productos **sin categoría** también
   reciben más críticas (20,1% sobre 1.439): la calidad del catálogo se nota en la experiencia.
   *Hipótesis a validar:* en muebles, el tamaño del envío podría elevar los retrasos.

6. **Pico en noviembre de 2017** (Black Friday): **7.423 pedidos**, el máximo de la serie.

7. **La fecha prometida es muy conservadora.** En todos los estados, los pedidos llegan de
   media **entre 10 y 21 días antes** de la fecha estimada. Hay margen para prometer plazos
   más cortos, una ventaja comercial, sin aumentar los retrasos.


## Dashboard

Dashboard de Databricks (AI/BI) construido sobre las vistas de Gold del catálogo `olist_prd`.

![Dashboard: indicadores, evolución, reseñas, estados y categorías](docs/img/dashboard_1.png)

![Dashboard: ingresos por estado y vendedores con más retrasos](docs/img/dashboard_2.png)


## Limitaciones conocidas

- Olist no trae fechas de vigencia de negocio: la vigencia SCD2 se basa en la fecha de
  ingesta, y la primera versión se considera vigente desde siempre.
- Una línea de pedido cuyo pedido está en cuarentena no entra en `fact_order_items`
  (no tiene fecha ni cliente fiables). Queda visible en la cuarentena de `orders`.
- El refresco incremental de las Materialized Views lo decide Databricks. Revisa en el event
  log (`planning_information`) qué técnica usó en cada actualización.
  
---
## Datos

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
licencia CC BY-NC-SA 4.0.

**Autor:** Juan Camilo Peña Ayala · [LinkedIn](https://www.linkedin.com/in/juancamiloayala) · [GitHub](https://github.com/pjuancamilo072001-commits)

