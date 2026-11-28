# ============================================================
# 03 · GOLD — Modelo dimensional (estrella)
# ------------------------------------------------------------
#   *_history            SCD Tipo 2 con apply_changes (interno)
#   dim_*                dimensiones con surrogate key por VERSIÓN
#                        y vigencia [valid_from, valid_to)
#   dim_*_secure         misma dimensión con column masks y row
#                        filter declarados aquí (capa de consumo)
#   fact_orders          grano: 1 fila por pedido
#   fact_order_items     grano: 1 fila por línea de pedido
#
# Los facts se unen a la versión de la dimensión vigente en la
# fecha de compra (point-in-time join).
# ============================================================

import dlt
import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F

ENVIRONMENT = spark.conf.get("environment")
CATALOG = spark.conf.get("catalog")
SILVER = spark.conf.get("silver_schema")
GOLD = spark.conf.get("gold_schema")
GOVERNANCE_ENABLED = spark.conf.get("governance_enabled", "true").lower() == "true"

with open(spark.conf.get("config_path"), encoding="utf-8") as f:
    CFG = yaml.safe_load(f)[ENVIRONMENT]

DATE_START = CFG["dim_date"]["start"]
DATE_END = CFG["dim_date"]["end"]


def silver(entity: str) -> str:
    return f"{CATALOG}.{SILVER}.{entity}"


def gold(entity: str) -> str:
    return f"{CATALOG}.{GOLD}.{entity}"


def governance_fn(name: str) -> str:
    return f"{CATALOG}.{GOLD}.{name}"


# ============================================================
# 1. HISTORIA SCD TIPO 2
# ------------------------------------------------------------
# track_history_column_list: solo un cambio en atributos de
# negocio abre versión nueva. Reingestar la misma fila (nuevo
# _ingestion_timestamp, mismos datos) NO crea una versión falsa.
# ============================================================
SCD2_DIMENSIONS = {
    "customers": {
        "key": "customer_id",
        "attributes": [
            "customer_unique_id", "customer_zip_code_prefix",
            "customer_city", "customer_state",
        ],
        "exclude": ["_source_file", "zip_in_geolocation"],
    },
    "sellers": {
        "key": "seller_id",
        "attributes": ["seller_zip_code_prefix", "seller_city", "seller_state"],
        "exclude": ["_source_file", "zip_in_geolocation"],
    },
    "products": {
        "key": "product_id",
        "attributes": [
            "product_category_name", "product_category_name_english",
            "product_weight_g", "product_length_cm",
            "product_height_cm", "product_width_cm",
        ],
        "exclude": ["_source_file", "category_translated"],
    },
}

for _entity, _spec in SCD2_DIMENSIONS.items():
    dlt.create_streaming_table(
        name=gold(f"{_entity}_history"),
        comment=f"Historia SCD2 de {_entity} (uso interno del modelo)",
        table_properties={"quality": "gold"},
    )
    dlt.apply_changes(
        target=gold(f"{_entity}_history"),
        source=silver(_entity),
        keys=[_spec["key"]],
        sequence_by=F.col("_ingestion_timestamp"),
        stored_as_scd_type=2,
        track_history_column_list=_spec["attributes"],
        except_column_list=_spec["exclude"],
    )


# ============================================================
# 2. DIMENSIONES CON SURROGATE KEY POR VERSIÓN
# ------------------------------------------------------------
# sk = sha2(clave_natural || __START_AT): cada versión tiene su
# propia clave.
# Vigencia: __START_AT es la fecha de INGESTA, no de negocio.
# La primera versión se considera vigente desde siempre para
# que los pedidos históricos (2016-2018) encuentren cliente.
# ============================================================
OPEN_START = F.lit("1900-01-01 00:00:00").cast("timestamp")
OPEN_END = F.lit("9999-12-31 00:00:00").cast("timestamp")


def scd2_dimension(entity: str, sk_name: str):
    spec = SCD2_DIMENSIONS[entity]
    key = spec["key"]
    version = Window.partitionBy(key).orderBy("__START_AT")
    return (
        spark.read.table(gold(f"{entity}_history"))
        .withColumn("_version", F.row_number().over(version))
        .select(
            F.sha2(F.concat_ws("||", F.col(key), F.col("__START_AT").cast("string")), 256)
            .alias(sk_name),
            key,
            *spec["attributes"],
            F.when(F.col("_version") == 1, OPEN_START)
            .otherwise(F.col("__START_AT")).alias("valid_from"),
            F.coalesce(F.col("__END_AT"), OPEN_END).alias("valid_to"),
            F.col("__END_AT").isNull().alias("is_current"),
        )
    )


@dlt.table(name=gold("dim_customers"), comment="Dimensión cliente (SCD2, una fila por versión)",
           table_properties={"quality": "gold"})
def dim_customers():
    return scd2_dimension("customers", "customer_sk")


@dlt.table(name=gold("dim_sellers"), comment="Dimensión vendedor (SCD2, una fila por versión)",
           table_properties={"quality": "gold"})
def dim_sellers():
    return scd2_dimension("sellers", "seller_sk")


@dlt.table(name=gold("dim_products"), comment="Dimensión producto (SCD2, una fila por versión)",
           table_properties={"quality": "gold"})
def dim_products():
    return scd2_dimension("products", "product_sk")


# ============================================================
# 3. CAPA DE CONSUMO GOBERNADA
# ------------------------------------------------------------
# Las máscaras y el row filter se declaran en la definición:
# en tablas gestionadas por el pipeline, un ALTER externo se
# deshace en el siguiente refresco. Las funciones las crea el
# job antes de ejecutar el pipeline (governance/functions.sql).
# Nada dentro del pipeline lee estas tablas: los facts y las
# MVs usan dim_*, así el resultado no depende de quién refresca.
# ============================================================
if GOVERNANCE_ENABLED:

    @dlt.table(
        name=gold("dim_customers_secure"),
        comment="Dimensión cliente para analistas: PII enmascarada y filtro por estado",
        schema=f"""
            customer_sk STRING,
            customer_id STRING MASK {governance_fn('mask_pii_text')},
            customer_unique_id STRING MASK {governance_fn('mask_pii_text')},
            customer_zip_code_prefix STRING MASK {governance_fn('mask_zip_code')},
            customer_city STRING MASK {governance_fn('mask_pii_text')},
            customer_state STRING,
            valid_from TIMESTAMP,
            valid_to TIMESTAMP,
            is_current BOOLEAN
        """,
        row_filter=f"ROW FILTER {governance_fn('filter_by_state')} ON (customer_state)",
        table_properties={"quality": "gold"},
    )
    def dim_customers_secure():
        return spark.read.table(gold("dim_customers"))

    @dlt.table(
        name=gold("dim_sellers_secure"),
        comment="Dimensión vendedor para analistas: ubicación enmascarada",
        schema=f"""
            seller_sk STRING,
            seller_id STRING,
            seller_zip_code_prefix STRING MASK {governance_fn('mask_zip_code')},
            seller_city STRING MASK {governance_fn('mask_pii_text')},
            seller_state STRING,
            valid_from TIMESTAMP,
            valid_to TIMESTAMP,
            is_current BOOLEAN
        """,
        table_properties={"quality": "gold"},
    )
    def dim_sellers_secure():
        return spark.read.table(gold("dim_sellers"))


# ============================================================
# 4. DIM_DATE (generada)
# ============================================================
@dlt.table(name=gold("dim_date"), comment="Dimensión calendario generada",
           table_properties={"quality": "gold"})
def dim_date():
    return (
        spark.sql(
            f"SELECT explode(sequence(to_date('{DATE_START}'), to_date('{DATE_END}'), "
            f"interval 1 day)) AS date"
        )
        .select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "yyyy-MM").alias("year_month"),
            F.trunc("date", "month").alias("month_start"),
            F.weekofyear("date").alias("week_of_year"),
            F.dayofmonth("date").alias("day"),
            F.dayofweek("date").alias("day_of_week"),  # 1 = domingo
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


# ============================================================
# 5. FACTS
# ============================================================
DATE_KEY_START = int(DATE_START.replace("-", ""))
DATE_KEY_END = int(DATE_END.replace("-", ""))


def point_in_time_sk(fact_df, dim_df, key: str, sk_name: str, ts_col: str):
    """Añade la surrogate key de la versión vigente en ts_col."""
    dim = dim_df.select(
        F.col(key).alias("_dim_key"), sk_name, "valid_from", "valid_to"
    )
    return (
        fact_df.join(
            dim,
            (F.col(key) == F.col("_dim_key"))
            & (F.col(ts_col) >= F.col("valid_from"))
            & (F.col(ts_col) < F.col("valid_to")),
            "left",
        )
        .drop("_dim_key", "valid_from", "valid_to")
    )


def orders_base():
    return spark.read.table(silver("orders")).select(
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "delivery_days", "delay_days", "is_late",
        F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("date_key"),
    )


@dlt.table(
    name=gold("fact_orders"),
    comment="Hechos de pedido. Grano: 1 fila por order_id",
    cluster_by=["date_key"],
    table_properties={"quality": "gold"},
)
# FAIL: invariante garantizado por Silver (fecha_compra_valida). Si se rompe
# es un bug del pipeline y conviene parar antes de publicar métricas.
@dlt.expect_or_fail("date_key_informada", "date_key IS NOT NULL")
@dlt.expect("date_key_en_dim_date", f"date_key BETWEEN {DATE_KEY_START} AND {DATE_KEY_END}")
@dlt.expect("cliente_resuelto", "customer_sk IS NOT NULL")
def fact_orders():
    # Pagos: varios por pedido → se agregan ANTES de unir
    payments = (
        spark.read.table(silver("order_payments"))
        .groupBy("order_id")
        .agg(
            F.round(F.sum("payment_value"), 2).alias("order_payment_value"),
            F.count("*").alias("payment_count"),
        )
    )
    # Reseñas: nos quedamos con la última respuesta de cada pedido
    latest_review = Window.partitionBy("order_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last(),
        F.col("review_creation_date").desc_nulls_last(),
    )
    reviews = (
        spark.read.table(silver("order_reviews"))
        .withColumn("_rn", F.row_number().over(latest_review))
        .where("_rn = 1")
        .select("order_id", "review_score")
    )
    items = (
        spark.read.table(silver("order_items"))
        .groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),
            F.round(F.sum(F.col("price") + F.col("freight_value")), 2).alias("order_items_value"),
        )
    )

    fact = (
        orders_base()
        .join(items, "order_id", "left")
        .join(payments, "order_id", "left")
        .join(reviews, "order_id", "left")
    )
    fact = point_in_time_sk(
        fact, spark.read.table(gold("dim_customers")),
        "customer_id", "customer_sk", "order_purchase_timestamp",
    )
    return fact.select(
        "order_id", "customer_sk", "date_key", "order_status",
        F.coalesce("item_count", F.lit(0)).alias("item_count"),
        "order_items_value", "order_payment_value", "payment_count",
        "delivery_days", "delay_days", "is_late", "review_score",
    )


@dlt.table(
    name=gold("fact_order_items"),
    comment="Hechos de línea de pedido. Grano: 1 fila por (order_id, order_item_id)",
    cluster_by=["date_key"],
    table_properties={"quality": "gold"},
)
@dlt.expect_or_fail("date_key_informada", "date_key IS NOT NULL")
@dlt.expect("cliente_resuelto", "customer_sk IS NOT NULL")
@dlt.expect("vendedor_resuelto", "seller_sk IS NOT NULL")
@dlt.expect("producto_resuelto", "product_sk IS NOT NULL")
def fact_order_items():
    orders = orders_base().select(
        "order_id", "customer_id", "order_purchase_timestamp", "date_key"
    )
    payments = (
        spark.read.table(silver("order_payments"))
        .groupBy("order_id")
        .agg(F.sum("payment_value").alias("_order_payment_value"))
    )
    order_window = Window.partitionBy("order_id")

    # inner join: una línea sin pedido válido (en cuarentena) no tiene fecha ni cliente
    fact = (
        spark.read.table(silver("order_items"))
        .join(orders, "order_id", "inner")
        .join(payments, "order_id", "left")
        .withColumn("item_gross_value", F.col("price") + F.col("freight_value"))
        # Reparto del pago del pedido entre sus líneas, proporcional al importe.
        # Así SUM(allocated_payment_value) por pedido = pago real, sin duplicar.
        .withColumn(
            "allocated_payment_value",
            F.round(
                F.col("_order_payment_value") * F.col("item_gross_value")
                / F.sum("item_gross_value").over(order_window),
                2,
            ),
        )
    )
    ts = "order_purchase_timestamp"
    fact = point_in_time_sk(fact, spark.read.table(gold("dim_customers")), "customer_id", "customer_sk", ts)
    fact = point_in_time_sk(fact, spark.read.table(gold("dim_sellers")), "seller_id", "seller_sk", ts)
    fact = point_in_time_sk(fact, spark.read.table(gold("dim_products")), "product_id", "product_sk", ts)

    return fact.select(
        "order_id", "order_item_id", "customer_sk", "seller_sk", "product_sk", "date_key",
        "price", "freight_value",
        F.round("item_gross_value", 2).alias("item_gross_value"),
        "allocated_payment_value",
    )
