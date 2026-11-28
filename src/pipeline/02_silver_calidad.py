# ============================================================
# 02 · SILVER — Tipado, limpieza y calidad
# ------------------------------------------------------------
# Patrón: cada regla de calidad se escribe UNA vez como
# expresión SQL y se usa dos veces:
#   1. como expectation (las métricas llegan al event log)
#   2. para etiquetar la fila en la tabla _quarantine con la
#      primera regla que incumple
# Así  bronze = silver + cuarentena  por construcción.
#
# Comportamiento por regla:
#   DROP  → la fila no sirve para análisis: sale de Silver y
#           queda en cuarentena con su motivo.
#   WARN  → anomalía conocida que no invalida la fila: se
#           conserva y se mide en el event log.
#   FAIL  → se reserva para invariantes de Gold (ver 03).
# ============================================================

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
BRONZE = spark.conf.get("bronze_schema")
SILVER = spark.conf.get("silver_schema")


def bronze(entity: str) -> str:
    return f"{CATALOG}.{BRONZE}.{entity}"


def silver(entity: str) -> str:
    return f"{CATALOG}.{SILVER}.{entity}"


# ------------------------------------------------------------
# Utilidades
# ------------------------------------------------------------
def null_safe(condition: str) -> str:
    """Una condición que evalúa a NULL cuenta como incumplida."""
    return f"coalesce(({condition}), false)"


def try_int(column: str):
    return F.expr(f"try_cast(trim({column}) AS INT)")


def try_double(column: str):
    return F.expr(f"try_cast(trim({column}) AS DOUBLE)")


def try_ts(column: str):
    return F.expr(f"try_to_timestamp(trim({column}))")


def zip5(column: str):
    """Los CEP brasileños tienen ceros a la izquierda: se tratan como texto."""
    return F.lpad(F.trim(F.col(column)), 5, "0")


def publish_with_quarantine(entity, build, drop_rules, warn_rules=None, comment=""):
    """Publica silver.<entity> y silver.<entity>_quarantine desde la misma
    transformación y las mismas reglas."""
    drop_sql = {name: null_safe(cond) for name, cond in drop_rules.items()}
    warn_sql = {name: null_safe(cond) for name, cond in (warn_rules or {}).items()}

    def clean():
        return build()

    flow = clean
    if warn_sql:
        flow = dlt.expect_all(warn_sql)(flow)
    flow = dlt.expect_all_or_drop(drop_sql)(flow)
    dlt.table(
        name=silver(entity),
        comment=comment,
        table_properties={"quality": "silver"},
    )(flow)

    reason = "CASE " + " ".join(
        f"WHEN NOT {cond} THEN '{name}'" for name, cond in drop_sql.items()
    ) + " END"

    def quarantine():
        return (
            build()
            .withColumn("_quarantine_reason", F.expr(reason))
            .where("_quarantine_reason IS NOT NULL")
        )

    dlt.table(
        name=silver(f"{entity}_quarantine"),
        comment=f"Filas de {entity} rechazadas, con la regla que incumplen",
        table_properties={"quality": "quarantine"},
    )(quarantine)


# ============================================================
# TABLAS DE REFERENCIA (materialized views, lectura batch)
# ============================================================

@dlt.table(
    name=silver("geolocation"),
    comment="Un registro por código postal: coordenadas medias, ciudad y estado",
    table_properties={"quality": "silver"},
)
@dlt.expect("coordenadas_en_brasil", null_safe("lat BETWEEN -34 AND 6 AND lng BETWEEN -74 AND -34"))
def geolocation():
    raw = spark.read.table(bronze("geolocation")).select(
        zip5("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        try_double("geolocation_lat").alias("lat"),
        try_double("geolocation_lng").alias("lng"),
        F.upper(F.trim("geolocation_city")).alias("city"),
        F.upper(F.trim("geolocation_state")).alias("state"),
    )
    return raw.groupBy("zip_code_prefix").agg(
        F.avg("lat").alias("lat"),
        F.avg("lng").alias("lng"),
        F.first("city", ignorenulls=True).alias("city"),
        F.first("state", ignorenulls=True).alias("state"),
    )


@dlt.table(
    name=silver("category_translation"),
    comment="Traducción portugués → inglés de categorías de producto",
    table_properties={"quality": "silver"},
)
def category_translation():
    return (
        spark.read.table(bronze("product_category_name_translation"))
        .select(
            F.lower(F.trim("product_category_name")).alias("product_category_name"),
            F.lower(F.trim("product_category_name_english")).alias("product_category_name_english"),
        )
        .where("product_category_name IS NOT NULL")
        .dropDuplicates(["product_category_name"])
    )


# ============================================================
# ORDERS
# ============================================================
ORDER_STATUSES = (
    "'created','approved','invoiced','processing',"
    "'shipped','delivered','canceled','unavailable'"
)


def build_orders():
    df = spark.readStream.table(bronze("orders")).select(
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.lower(F.trim("order_status")).alias("order_status"),
        try_ts("order_purchase_timestamp").alias("order_purchase_timestamp"),
        try_ts("order_approved_at").alias("order_approved_at"),
        try_ts("order_delivered_carrier_date").alias("order_delivered_carrier_date"),
        try_ts("order_delivered_customer_date").alias("order_delivered_customer_date"),
        try_ts("order_estimated_delivery_date").alias("order_estimated_delivery_date"),
        "_ingestion_timestamp",
        "_source_file",
    )
    delivered = F.to_date("order_delivered_customer_date")
    return (
        df
        # Tiempo total de entrega: compra → entrega al cliente
        .withColumn("delivery_days", F.datediff(delivered, F.to_date("order_purchase_timestamp")))
        # Retraso: entrega real frente a la fecha prometida (>0 = tarde)
        .withColumn("delay_days", F.datediff(delivered, F.to_date("order_estimated_delivery_date")))
        .withColumn("is_late", F.col("delay_days") > 0)
    )


publish_with_quarantine(
    "orders",
    build_orders,
    drop_rules={
        "order_id_no_nulo": "order_id IS NOT NULL",
        "customer_id_no_nulo": "customer_id IS NOT NULL",
        "estado_valido": f"order_status IN ({ORDER_STATUSES})",
        "fecha_compra_valida": "order_purchase_timestamp IS NOT NULL",
        "aprobacion_despues_de_compra":
            "order_approved_at IS NULL OR order_approved_at >= order_purchase_timestamp",
        "entrega_despues_de_compra":
            "order_delivered_customer_date IS NULL "
            "OR order_delivered_customer_date >= order_purchase_timestamp",
    },
    warn_rules={
        # Presentes en el dataset original de Olist: son desajustes de registro
        # del transportista, no pedidos imposibles. No afectan a las métricas.
        "despacho_despues_de_aprobacion":
            "order_delivered_carrier_date IS NULL OR order_approved_at IS NULL "
            "OR order_delivered_carrier_date >= order_approved_at",
        "entrega_despues_de_despacho":
            "order_delivered_customer_date IS NULL OR order_delivered_carrier_date IS NULL "
            "OR order_delivered_customer_date >= order_delivered_carrier_date",
        "entregado_tiene_fecha_entrega":
            "order_status <> 'delivered' OR order_delivered_customer_date IS NOT NULL",
    },
    comment="Pedidos tipados con tiempo de entrega y retraso calculados",
)


# ============================================================
# CUSTOMERS  (stream-static join con geolocation)
# ============================================================
def build_customers():
    geo_zips = spark.read.table(silver("geolocation")).select(
        F.col("zip_code_prefix").alias("_geo_zip")
    )
    return (
        spark.readStream.table(bronze("customers"))
        .select(
            F.trim("customer_id").alias("customer_id"),
            F.trim("customer_unique_id").alias("customer_unique_id"),
            zip5("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
            F.upper(F.trim("customer_city")).alias("customer_city"),
            F.upper(F.trim("customer_state")).alias("customer_state"),
            "_ingestion_timestamp",
            "_source_file",
        )
        .join(geo_zips, F.col("customer_zip_code_prefix") == F.col("_geo_zip"), "left")
        .withColumn("zip_in_geolocation", F.col("_geo_zip").isNotNull())
        .drop("_geo_zip")
    )


publish_with_quarantine(
    "customers",
    build_customers,
    drop_rules={
        "customer_id_no_nulo": "customer_id IS NOT NULL",
        "zip_formato_valido": "customer_zip_code_prefix RLIKE '^[0-9]{5}$'",
        "estado_valido": "length(customer_state) = 2",
    },
    warn_rules={
        # Un cliente real con un CEP que no está en la tabla de geolocalización
        # sigue siendo un cliente: descartarlo quitaría sus pedidos del análisis.
        "zip_en_geolocalizacion": "zip_in_geolocation",
    },
    comment="Clientes normalizados (CEP como texto de 5 dígitos)",
)


# ============================================================
# SELLERS
# ============================================================
def build_sellers():
    geo_zips = spark.read.table(silver("geolocation")).select(
        F.col("zip_code_prefix").alias("_geo_zip")
    )
    return (
        spark.readStream.table(bronze("sellers"))
        .select(
            F.trim("seller_id").alias("seller_id"),
            zip5("seller_zip_code_prefix").alias("seller_zip_code_prefix"),
            F.upper(F.trim("seller_city")).alias("seller_city"),
            F.upper(F.trim("seller_state")).alias("seller_state"),
            "_ingestion_timestamp",
            "_source_file",
        )
        .join(geo_zips, F.col("seller_zip_code_prefix") == F.col("_geo_zip"), "left")
        .withColumn("zip_in_geolocation", F.col("_geo_zip").isNotNull())
        .drop("_geo_zip")
    )


publish_with_quarantine(
    "sellers",
    build_sellers,
    drop_rules={
        "seller_id_no_nulo": "seller_id IS NOT NULL",
        "zip_formato_valido": "seller_zip_code_prefix RLIKE '^[0-9]{5}$'",
        "estado_valido": "length(seller_state) = 2",
    },
    warn_rules={"zip_en_geolocalizacion": "zip_in_geolocation"},
    comment="Vendedores normalizados",
)


# ============================================================
# PRODUCTS  (stream-static join con la traducción)
# ============================================================
def build_products():
    translation = spark.read.table(silver("category_translation")).select(
        F.col("product_category_name").alias("_cat"),
        F.col("product_category_name_english").alias("_cat_en"),
    )
    return (
        spark.readStream.table(bronze("products"))
        .select(
            F.trim("product_id").alias("product_id"),
            F.lower(F.trim("product_category_name")).alias("product_category_name"),
            try_int("product_name_lenght").alias("product_name_length"),
            try_int("product_description_lenght").alias("product_description_length"),
            try_int("product_photos_qty").alias("product_photos_qty"),
            try_double("product_weight_g").alias("product_weight_g"),
            try_double("product_length_cm").alias("product_length_cm"),
            try_double("product_height_cm").alias("product_height_cm"),
            try_double("product_width_cm").alias("product_width_cm"),
            "_ingestion_timestamp",
            "_source_file",
        )
        .join(translation, F.col("product_category_name") == F.col("_cat"), "left")
        .withColumn("category_translated", F.col("_cat_en").isNotNull())
        .withColumn(
            "product_category_name_english",
            F.coalesce("_cat_en", "product_category_name", F.lit("sin_categoria")),
        )
        .drop("_cat", "_cat_en")
    )


publish_with_quarantine(
    "products",
    build_products,
    drop_rules={"product_id_no_nulo": "product_id IS NOT NULL"},
    warn_rules={
        "categoria_informada": "product_category_name IS NOT NULL",
        "categoria_traducida": "category_translated",
        "peso_no_negativo": "product_weight_g IS NULL OR product_weight_g >= 0",
    },
    comment="Productos tipados con categoría traducida",
)


# ============================================================
# ORDER ITEMS
# ============================================================
def build_order_items():
    return spark.readStream.table(bronze("order_items")).select(
        F.trim("order_id").alias("order_id"),
        try_int("order_item_id").alias("order_item_id"),
        F.trim("product_id").alias("product_id"),
        F.trim("seller_id").alias("seller_id"),
        try_ts("shipping_limit_date").alias("shipping_limit_date"),
        try_double("price").alias("price"),
        try_double("freight_value").alias("freight_value"),
        "_ingestion_timestamp",
        "_source_file",
    )


publish_with_quarantine(
    "order_items",
    build_order_items,
    drop_rules={
        "order_id_no_nulo": "order_id IS NOT NULL",
        "order_item_id_valido": "order_item_id >= 1",
        "product_id_no_nulo": "product_id IS NOT NULL",
        "seller_id_no_nulo": "seller_id IS NOT NULL",
        "precio_valido": "price >= 0",
        "flete_valido": "freight_value >= 0",
    },
    comment="Líneas de pedido tipadas",
)


# ============================================================
# ORDER PAYMENTS
# ============================================================
def build_order_payments():
    return spark.readStream.table(bronze("order_payments")).select(
        F.trim("order_id").alias("order_id"),
        try_int("payment_sequential").alias("payment_sequential"),
        F.lower(F.trim("payment_type")).alias("payment_type"),
        try_int("payment_installments").alias("payment_installments"),
        try_double("payment_value").alias("payment_value"),
        "_ingestion_timestamp",
        "_source_file",
    )


publish_with_quarantine(
    "order_payments",
    build_order_payments,
    drop_rules={
        "order_id_no_nulo": "order_id IS NOT NULL",
        "valor_pago_valido": "payment_value >= 0",
    },
    warn_rules={
        "tipo_pago_conocido":
            "payment_type IN ('credit_card','boleto','voucher','debit_card')",
    },
    comment="Pagos tipados (un pedido puede tener varios)",
)


# ============================================================
# ORDER REVIEWS
# ============================================================
def build_order_reviews():
    return spark.readStream.table(bronze("order_reviews")).select(
        F.trim("review_id").alias("review_id"),
        F.trim("order_id").alias("order_id"),
        try_int("review_score").alias("review_score"),
        "review_comment_title",
        "review_comment_message",
        try_ts("review_creation_date").alias("review_creation_date"),
        try_ts("review_answer_timestamp").alias("review_answer_timestamp"),
        "_ingestion_timestamp",
        "_source_file",
    )


publish_with_quarantine(
    "order_reviews",
    build_order_reviews,
    drop_rules={
        "review_id_no_nulo": "review_id IS NOT NULL",
        "order_id_no_nulo": "order_id IS NOT NULL",
        "nota_en_rango": "review_score BETWEEN 1 AND 5",
    },
    comment="Reseñas tipadas",
)
