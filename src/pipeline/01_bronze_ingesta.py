# ============================================================
# 01 · BRONZE — Ingesta incremental con Auto Loader
# ------------------------------------------------------------
# Una streaming table por entidad de Olist. Bronze conserva el
# dato tal como llega (todo STRING) más metadatos de trazabilidad.
# El tipado y las reglas de negocio viven en Silver.
# ============================================================

import dlt
import yaml
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# ------------------------------------------------------------
# Parámetros inyectados por el pipeline (databricks.yml)
# ------------------------------------------------------------
ENVIRONMENT = spark.conf.get("environment")
CATALOG = spark.conf.get("catalog")
BRONZE = spark.conf.get("bronze_schema")

with open(spark.conf.get("config_path"), encoding="utf-8") as f:
    CFG = yaml.safe_load(f)[ENVIRONMENT]

LANDING_PATH = spark.conf.get("landing_path", CFG["landing_path"]).rstrip("/")
FOLDERS = CFG["tables"]


def bronze_name(entity: str) -> str:
    return f"{CATALOG}.{BRONZE}.{entity}"


# ------------------------------------------------------------
# Schemas explícitos: sin inferSchema. Todo STRING en Bronze
# para que un valor mal formado no se pierda al leer; el tipado
# y su validación ocurren en Silver.
# ------------------------------------------------------------
def string_schema(*columns: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in columns])


SCHEMAS = {
    "orders": string_schema(
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ),
    "customers": string_schema(
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ),
    "products": string_schema(
        "product_id", "product_category_name", "product_name_lenght",
        "product_description_lenght", "product_photos_qty", "product_weight_g",
        "product_length_cm", "product_height_cm", "product_width_cm",
    ),
    "sellers": string_schema(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
    ),
    "order_items": string_schema(
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value",
    ),
    "order_payments": string_schema(
        "order_id", "payment_sequential", "payment_type",
        "payment_installments", "payment_value",
    ),
    "order_reviews": string_schema(
        "review_id", "order_id", "review_score", "review_comment_title",
        "review_comment_message", "review_creation_date", "review_answer_timestamp",
    ),
    "geolocation": string_schema(
        "geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
        "geolocation_city", "geolocation_state",
    ),
    "product_category_name_translation": string_schema(
        "product_category_name", "product_category_name_english",
    ),
}


def read_landing(entity: str):
    """Auto Loader sobre la carpeta de la entidad.

    - multiLine + escape: los comentarios de reseñas contienen saltos
      de línea y comillas; sin esto una reseña se parte en varias filas.
    - rescuedDataColumn: lo que no encaja en el schema no se pierde.
    - _source_file / _ingestion_timestamp: trazabilidad hasta el archivo.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("rescuedDataColumn", "_rescued_data")
        .schema(SCHEMAS[entity])
        .load(f"{LANDING_PATH}/{FOLDERS[entity]}/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingestion_timestamp"),
        )
    )


def define_bronze_table(entity: str) -> None:
    # Expectation en modo WARN: en Bronze no se descarta nada, pero el
    # event log registra cuántas filas traen columnas inesperadas.
    @dlt.table(
        name=bronze_name(entity),
        comment=f"Bronze · {entity} · copia fiel del CSV de origen",
        table_properties={"quality": "bronze"},
    )
    @dlt.expect("sin_datos_rescatados", "_rescued_data IS NULL")
    def _bronze():
        return read_landing(entity)


for _entity in SCHEMAS:
    define_bronze_table(_entity)
