"""Prueba local del pipeline: PySpark + un módulo `dlt` simulado.

Ejecuta los notebooks reales de src/pipeline sobre datos de muestra con
los casos difíciles de Olist y comprueba el resultado:
  · reseña con salto de línea y comillas → una sola fila
  · pedido con 2 líneas, 2 pagos y 2 reseñas → sin multiplicar filas
  · reglas DROP → cuarentena con motivo; reglas WARN → se conservan
  · 2ª tanda: un cliente cambia de ciudad (nueva versión SCD2) y otro se
    reingesta sin cambios (sin versión falsa); el pedido de 2017 sigue
    apuntando a la versión vigente en 2017

Uso:  python tests/local_run.py            (desde la raíz del repo)
El `dlt` simulado aplica expectations y SCD2 en batch: valida la lógica,
no el motor de Lakeflow (streaming, refresco incremental, máscaras).
"""
import os, re, sys, types, glob, time
from pyspark.sql import SparkSession, functions as F, Window

REPO = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HERE = os.path.dirname(os.path.abspath(__file__))
real = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.enabled", "false").getOrCreate()
real.sparkContext.setLogLevel("ERROR")

REGISTRY = {}      # name -> (fn, expectations, kind)
CACHE = {}
BRONZE_STATE = {}  # name -> df acumulado entre tandas
REPORT = []
LANDING = {"path": None}

# ---------------- dlt simulado ----------------
def _attach(fn, kind, rules):
    exps = getattr(fn, "_exps", [])
    fn._exps = exps + [(kind, n, c) for n, c in rules.items()]
    return fn

dlt = types.ModuleType("dlt")
dlt.expect = lambda n, c: (lambda fn: _attach(fn, "warn", {n: c}))
dlt.expect_or_drop = lambda n, c: (lambda fn: _attach(fn, "drop", {n: c}))
dlt.expect_or_fail = lambda n, c: (lambda fn: _attach(fn, "fail", {n: c}))
dlt.expect_all = lambda r: (lambda fn: _attach(fn, "warn", r))
dlt.expect_all_or_drop = lambda r: (lambda fn: _attach(fn, "drop", r))
def _table(name=None, **kw):
    def deco(fn):
        REGISTRY[name] = (fn, list(getattr(fn, "_exps", [])), "table", kw)
        return fn
    return deco
dlt.table = _table
dlt.create_streaming_table = lambda name, **kw: None
def _apply_changes(target, source, keys, sequence_by, stored_as_scd_type, track_history_column_list, except_column_list):
    def fn():
        df = read_table(source).drop(*except_column_list)
        seq = "_ingestion_timestamp"
        w = Window.partitionBy(*keys).orderBy(seq)
        h = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in track_history_column_list]), 256)
        df = df.withColumn("_h", h).withColumn("_prev", F.lag("_h").over(w))
        df = df.where(F.col("_prev").isNull() | (F.col("_h") != F.col("_prev"))).drop("_h", "_prev")
        return df.withColumn("__START_AT", F.col(seq)).withColumn("__END_AT", F.lead(seq).over(w))
    REGISTRY[target] = (fn, [], "scd2", {})
dlt.apply_changes = _apply_changes
sys.modules["dlt"] = dlt

# ---------------- spark simulado ----------------
class FakeReader:
    def __init__(self): self.opts, self._schema = {}, None
    def format(self, f): return self
    def option(self, k, v): self.opts[k] = v; return self
    def schema(self, s): self._schema = s; return self
    def table(self, name): return read_table(name)
    def load(self, path):
        entity_folder = path.rstrip("/").split("/")[-1]
        local = os.path.join(LANDING["path"], entity_folder)
        files = glob.glob(f"{local}/*.csv")  # .gitkeep se ignora
        opts = {k: v for k, v in self.opts.items() if not k.startswith("cloudFiles") and k != "rescuedDataColumn"}
        if not files:
            return real.createDataFrame([], self._schema).withColumn("_metadata", F.struct(F.lit("").alias("file_path"))) \
                .withColumn("_rescued_data", F.lit(None).cast("string"))
        df = real.read.options(**opts).schema(self._schema).csv(files)
        return df.withColumn("_rescued_data", F.lit(None).cast("string"))

class FakeSpark:
    def __init__(self, conf): self._conf = conf
    @property
    def conf(self):
        c = self._conf
        return types.SimpleNamespace(get=lambda k, d=None: c.get(k, d))
    @property
    def read(self): return FakeReader()
    @property
    def readStream(self): return FakeReader()
    def sql(self, q): return real.sql(q)

def apply_expectations(name, df, exps):
    for kind, rule, cond in exps:
        failed = df.where(f"NOT coalesce(({cond}), false)").count()
        REPORT.append((name, kind, rule, failed))
        if kind == "drop":
            df = df.where(f"coalesce(({cond}), false)")
        if kind == "fail" and failed:
            raise RuntimeError(f"expect_or_fail {rule} en {name}: {failed} filas")
    return df

def read_table(name):
    if name in CACHE: return CACHE[name]
    fn, exps, kind, kw = REGISTRY[name]
    df = fn()
    df = apply_expectations(name, df, exps)
    if ".bronze." in name:
        if "_metadata" in df.columns: df = df.drop("_metadata")
        df = df.localCheckpoint(eager=True)
        if name in BRONZE_STATE:
            df = BRONZE_STATE[name].unionByName(df)
        BRONZE_STATE[name] = df
    df = df.localCheckpoint(eager=True)
    CACHE[name] = df
    return df

def run_batch(landing, governance="true"):
    REGISTRY.clear(); CACHE.clear(); REPORT.clear()
    LANDING["path"] = os.path.join(HERE, landing)
    conf = {"environment": "dev", "catalog": "olist_dev", "bronze_schema": "bronze",
            "silver_schema": "silver", "gold_schema": "gold", "governance_enabled": governance,
            "config_path": os.path.join(REPO, "configs/config.yml")}
    fake = FakeSpark(conf)
    for f in ["01_bronze_ingesta.py", "02_silver_calidad.py", "03_gold_dimensional.py"]:
        code = open(os.path.join(REPO, "src/pipeline", f)).read()
        exec(compile(code, f, "exec"), {"spark": fake, "__name__": f})
    for name in list(REGISTRY):
        read_table(name)
    # MVs SQL
    for name, df in CACHE.items():
        df.createOrReplaceTempView(name.replace(".", "__"))
    sql = open(os.path.join(REPO, "src/pipeline/04_gold_materialized_views.sql")).read()
    sql = re.sub(r"--[^\n]*", "", sql)
    for stmt in [s for s in sql.split(";") if s.strip()]:
        mv = re.search(r"VIEW\s+\$\{catalog\}\.\$\{gold_schema\}\.(\w+)", stmt).group(1)
        body = stmt[re.search(r"\bAS\s*\n", stmt).end():]
        body = body.replace("${catalog}.${gold_schema}.", "olist_dev__gold__")
        CACHE[f"olist_dev.gold.{mv}"] = real.sql(body).localCheckpoint(eager=True)

def show(name, order=None, n=50):
    df = CACHE[name]
    if order: df = df.orderBy(*order)
    print(f"\n=== {name} ({df.count()} filas)")
    df.show(n, truncate=False)

run_batch("land1")
print("\n##### EXPECTATIONS (tanda 1) — filas que incumplen")
for name, kind, rule, failed in REPORT:
    if failed: print(f"  {kind:4} {name:45} {rule:35} {failed}")

show("olist_dev.bronze.order_reviews", ["review_id"])
show("olist_dev.silver.orders_quarantine")
for q in ["customers", "order_items", "order_reviews"]:
    show(f"olist_dev.silver.{q}_quarantine")
show("olist_dev.silver.customers", ["customer_id"])
show("olist_dev.gold.fact_orders", ["order_id"])
show("olist_dev.gold.fact_order_items", ["order_id", "order_item_id"])
# Fan-out del diseño anterior: orders ⨝ items ⨝ reviews ⨝ payments sin agregar
s = lambda t: CACHE[f"olist_dev.silver.{t}"]
old = s("orders").join(s("order_items"), "order_id", "left").join(s("order_reviews"), "order_id", "left") \
    .join(s("order_payments"), "order_id", "left")
print("Diseño anterior: filas =", old.count(), "| SUM(payment_value) =", old.agg(F.sum("payment_value")).first()[0])
print("Diseño nuevo:    SUM(order_payment_value) =", CACHE["olist_dev.gold.fact_orders"].agg(F.sum("order_payment_value")).first()[0],
      "| SUM(allocated) =", CACHE["olist_dev.gold.fact_order_items"].agg(F.sum("allocated_payment_value")).first()[0])
for mv in ["mv_entrega_por_estado", "mv_evolucion_mensual", "mv_ingresos_por_estado"]:
    show(f"olist_dev.gold.{mv}")
sk_o1_batch1 = CACHE["olist_dev.gold.fact_orders"].where("order_id='o1'").first()["customer_sk"]

time.sleep(2)
run_batch("land2")
print("\n##### TANDA 2 (c1 cambia de ciudad, c2 se reingesta sin cambios)")
show("olist_dev.gold.dim_customers", ["customer_id", "valid_from"])
sk_o1_batch2 = CACHE["olist_dev.gold.fact_orders"].where("order_id='o1'").first()["customer_sk"]
print("o1 sigue apuntando a la versión vigente en 2017:", sk_o1_batch1 == sk_o1_batch2)
show("olist_dev.gold.fact_orders", ["order_id"])

# ---------------- aserciones ----------------
C = lambda t: CACHE[f"olist_dev.{t}"]
rev = C("bronze.order_reviews")
assert rev.count() == 5, "la reseña multilínea se partió en varias filas"
assert C("silver.orders_quarantine").select("_quarantine_reason").collect() is not None
reasons = {r[0] for r in C("silver.orders_quarantine").select("_quarantine_reason").collect()}
assert reasons == {"estado_valido", "aprobacion_despues_de_compra"}, reasons
assert C("silver.orders").where("order_id = 'o6'").count() == 1, "una regla WARN no debe descartar"
assert C("silver.customers").where("customer_id = 'c3'").count() == 1, "CEP fuera de geolocalización es WARN"
assert C("silver.customers").where("customer_id = 'c1'").first()["customer_zip_code_prefix"] == "01151"

fo, fi = C("gold.fact_orders"), C("gold.fact_order_items")
assert fo.count() == fo.select("order_id").distinct().count(), "fact_orders no es 1 fila por pedido"
assert fi.count() == fi.select("order_id", "order_item_id").distinct().count() == 5
o1 = fo.where("order_id = 'o1'").first()
assert (o1["item_count"], o1["order_payment_value"], o1["review_score"]) == (2, 165.0, 2)
assert fi.agg(F.sum("allocated_payment_value")).first()[0] == \
    fo.where("item_count > 0").agg(F.sum("order_payment_value")).first()[0]
assert fo.where("order_id = 'o2'").first()["is_late"] is True
assert fo.where("order_id = 'o1'").first()["is_late"] is False

dim = C("gold.dim_customers")
assert dim.where("customer_id = 'c1'").count() == 2, "el cambio de ciudad debe abrir versión"
assert dim.where("customer_id = 'c2'").count() == 1, "reingesta sin cambios no debe abrir versión"
assert sk_o1_batch1 == sk_o1_batch2, "el pedido de 2017 debe seguir en la versión de 2017"
print("\nTODAS LAS COMPROBACIONES OK")
