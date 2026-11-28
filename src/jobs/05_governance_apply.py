# Databricks notebook source
# ============================================================
# 05 · GOBERNANZA — se ejecuta como tarea del job
# ------------------------------------------------------------
#   stage=functions  → antes del pipeline (máscaras y row filter)
#   stage=post       → después del pipeline (tags y permisos)
# Los parámetros llegan como widgets (base_parameters del job).
# ============================================================

import re
from pathlib import Path

import yaml

dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("gold_schema", "gold")
dbutils.widgets.text("config_path", "")
dbutils.widgets.dropdown("stage", "functions", ["functions", "post"])

environment = dbutils.widgets.get("environment")
catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
config_path = dbutils.widgets.get("config_path")
stage = dbutils.widgets.get("stage")

if not catalog or not config_path:
    raise ValueError("Faltan los parámetros 'catalog' y/o 'config_path'")

with open(config_path, encoding="utf-8") as f:
    governance = yaml.safe_load(f)[environment]["governance"]

# Los .sql viven en <raíz del bundle>/governance, junto a configs/
GOVERNANCE_DIR = Path(config_path).parent.parent / "governance"

FILES_BY_STAGE = {
    "functions": ["functions.sql"],
    "post": ["classification_tags.sql", "grants.sql"],
}

placeholders = {
    "catalog": catalog,
    "gold_schema": gold_schema,
    "privileged_group": governance["privileged_group"],
    "analyst_group": governance["analyst_group"],
    "restricted_state": governance["restricted_state"],
}

# COMMAND ----------

def render(sql: str) -> str:
    for key, value in placeholders.items():
        sql = sql.replace("{" + key + "}", value)
    missing = re.findall(r"\{[a-z_]+\}", sql)
    if missing:
        raise ValueError(f"Marcadores sin sustituir: {sorted(set(missing))}")
    return sql


def statements(sql: str):
    """Quita comentarios de línea y separa por ';'. Los .sql de este
    proyecto no contienen ';' ni '--' dentro de literales."""
    without_comments = re.sub(r"--[^\n]*", "", sql)
    for stmt in without_comments.split(";"):
        if stmt.strip():
            yield stmt.strip()


executed = 0
for file_name in FILES_BY_STAGE[stage]:
    sql = render((GOVERNANCE_DIR / file_name).read_text(encoding="utf-8"))
    for stmt in statements(sql):
        print(f"-- {file_name}\n{stmt}\n")
        spark.sql(stmt)  # si falla, la tarea falla: no se silencian errores
        executed += 1

print(f"OK · stage={stage} · {executed} sentencias ejecutadas en {catalog}.{gold_schema}")

# COMMAND ----------

# Evidencia: qué quedó aplicado (se ve en la salida de la tarea)
if stage == "post":
    display(spark.sql(f"""
        SELECT table_name, column_name, mask_name
        FROM {catalog}.information_schema.column_masks
        WHERE table_schema = '{gold_schema}'
        ORDER BY table_name, column_name
    """))
    display(spark.sql(f"""
        SELECT table_name, column_name, tag_name, tag_value
        FROM {catalog}.information_schema.column_tags
        WHERE schema_name = '{gold_schema}'
        ORDER BY table_name, column_name, tag_name
    """))
