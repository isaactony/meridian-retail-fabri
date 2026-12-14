"""Builds the incremental-load notebooks for the Meridian Retail medallion project.

    11_bronze_incremental   append only the new daily folders from Files/incoming
    12_silver_merge         upsert the new rows into silver with Delta MERGE
    13_gold_scd2            SCD Type 2 for dim_customer and dim_product, facts with surrogate keys
    14_model_surrogate_keys one-off: point the semantic model's relationships at the surrogate keys

The full-load notebooks (01 to 03) stay as they are and are used for the first load or a backfill.
Every layer keeps its own watermark table, so each notebook knows which batches it has already done.

Run: python3 build_incremental_notebooks.py  -> notebooks/1[1-4]_*.ipynb
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "notebooks")


def nb(cells):
    out = []
    for kind, src in cells:
        src = src.strip("\n")
        out.append({"cell_type": kind, "metadata": {}, "source": src.splitlines(keepends=True),
                    **({"outputs": [], "execution_count": None} if kind == "code" else {})})
    return {"cells": out, "metadata": {"language_info": {"name": "python"},
            "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"}},
            "nbformat": 4, "nbformat_minor": 5}


def md(s): return ("markdown", s)
def code(s): return ("code", s)


# shared by 11, 12 and 13: the watermark table and the load log live in each layer's own lakehouse
WATERMARK = '''from datetime import date
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

FIRST_LOAD_END = date(2025, 12, 31)   # the full load (notebooks 01 to 03) covered everything up to this day

spark.sql("CREATE TABLE IF NOT EXISTS etl_watermark (layer STRING, watermark DATE, updated_at TIMESTAMP)")
spark.sql("""CREATE TABLE IF NOT EXISTS etl_load_log
             (layer STRING, batch_date DATE, table_name STRING, rows_inserted LONG, rows_updated LONG, loaded_at TIMESTAMP)""")

def get_watermark(layer):
    """The last batch date this layer finished. Before the first incremental run, the end of the full load."""
    wm = spark.sql(f"SELECT MAX(watermark) FROM etl_watermark WHERE layer = '{layer}'").first()[0]
    return wm or FIRST_LOAD_END

def set_watermark(layer, d):
    spark.sql(f"""MERGE INTO etl_watermark t
                  USING (SELECT '{layer}' AS layer, DATE'{d}' AS watermark) s ON t.layer = s.layer
                  WHEN MATCHED THEN UPDATE SET t.watermark = s.watermark, t.updated_at = current_timestamp()
                  WHEN NOT MATCHED THEN INSERT (layer, watermark, updated_at) VALUES (s.layer, s.watermark, current_timestamp())""")

log = []   # (layer, batch_date, table, rows inserted, rows updated)

def log_last_write(layer, d, table):
    """Read the row counts of the last write straight from the Delta history."""
    m = DeltaTable.forName(spark, table).history(1).select("operationMetrics").first()[0]
    inserted = int(m.get("numTargetRowsInserted", m.get("numOutputRows", 0)))
    updated = int(m.get("numTargetRowsUpdated", 0))
    log.append((layer, str(d), table, inserted, updated))
    print(f"{str(d)}  {table:<22} +{inserted:>5} inserted  ~{updated:>4} updated")

def save_log():
    if log:
        (spark.createDataFrame(log, "layer string, batch_date string, table_name string, rows_inserted long, rows_updated long")
              .withColumn("batch_date", F.col("batch_date").cast("date"))
              .withColumn("loaded_at", F.current_timestamp())
              .write.mode("append").saveAsTable("etl_load_log"))'''

# ============================================================ 11 BRONZE (incremental)
bronze = [
    md("""# 11 · Bronze incremental — load only the new daily folders
The source drops one folder per day under `Files/incoming/<yyyy-mm-dd>/`. This notebook compares the folder names
with the bronze watermark, appends only the folders it has not seen yet, and moves the watermark forward after each one.
If a run fails half way, the next run starts from the first folder that did not finish.

**Default lakehouse:** attach `lh_bronze`."""),
    code(WATERMARK),
    code("""vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
RAW = vl.raw_path.rstrip("/")
INCOMING = RAW[: RAW.rfind("/")] + "/incoming"   # Files/raw becomes Files/incoming, in every environment

FILES = {"customers": "customers.csv", "products": "products.csv",
         "orders": "orders.csv", "order_lines": "order_lines.csv"}

watermark = get_watermark("bronze")
folders = sorted(f.name.strip("/") for f in notebookutils.fs.ls(INCOMING) if f.isDir)
batches = [d for d in folders if date.fromisoformat(d) > watermark]
print(f"[{ENV}] bronze watermark: {watermark}   folders in incoming: {len(folders)}   new: {batches or 'none'}")"""),
    code("""for d in batches:
    for table, file in FILES.items():
        path = f"{INCOMING}/{d}/{file}"
        if not notebookutils.fs.exists(path):
            continue                                   # not every source sends a file every day
        df = (spark.read.option("header", True).csv(path)
                .withColumn("_source_file", F.col("_metadata.file_name"))
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_batch_date", F.lit(d).cast("date")))
        (df.write.mode("append")
           .option("mergeSchema", "true")              # adds _batch_date to the tables the full load created
           .saveAsTable(f"bronze_{table}"))
        log_last_write("bronze", d, f"bronze_{table}")
    set_watermark("bronze", d)                         # only after every file of the day is in

save_log()"""),
    md("## Watermark and load log"),
    code("""display(spark.sql("SELECT * FROM etl_watermark"))
display(spark.sql("SELECT batch_date, table_name, rows_inserted, loaded_at FROM etl_load_log ORDER BY batch_date, table_name"))"""),
]

# ============================================================ 12 SILVER (MERGE)
silver = [
    md("""# 12 · Silver merge — upsert the new rows with Delta MERGE
For each new bronze batch, cleans the rows with the same rules as `02_silver_clean` and merges them into silver:
rows with a new key are inserted, rows with a known key are updated. Customer moves, price changes and late status
changes on old orders all arrive this way. MERGE is idempotent, so running the same batch twice changes nothing.

**Default lakehouse:** attach `lh_silver`. `lh_bronze` must be in the same workspace."""),
    code(WATERMARK),
    code("""spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")   # lets MERGE add _batch_date

BRONZE = "lh_bronze"
vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
MAX_ORPHAN_PCT = float(vl.max_orphan_pct)

def parse_date(c):
    c = F.trim(F.col(c))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"),
                      F.to_date(c, "yyyy/MM/dd"), F.to_date(c, "dd-MMM-yyyy"))

def money(c):
    return F.regexp_replace(F.trim(F.col(c)), "[£$,\\\\s]", "").cast("decimal(10,2)")

region_map = {"north": "North", "n.": "North", "south": "South", "sth": "South",
              "east": "East", "e.": "East", "west": "West",
              "central": "Central", "centre": "Central", "midlands": "Central"}
region_expr = F.create_map([F.lit(x) for kv in region_map.items() for x in kv])

def bronze_batch(table, d):
    # this batch's rows of a bronze table, or None when the source sent nothing that day
    df = spark.read.table(f"{BRONZE}.bronze_{table}")
    if "_batch_date" not in df.columns:         # this source has not sent an incremental file yet
        return None
    df = df.where(F.col("_batch_date") == F.lit(d))
    return None if df.isEmpty() else df

def upsert(df, table, keys, d):
    \"\"\"Insert new keys, update known keys.\"\"\"
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, table).alias("t")
        .merge(df.alias("s"), on)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    log_last_write("silver", d, table)

watermark = get_watermark("silver")
batches = set()
for t in ["customers", "products", "orders", "order_lines"]:
    df = spark.read.table(f"{BRONZE}.bronze_{t}")
    if "_batch_date" in df.columns:
        batches |= {r[0] for r in df.where(F.col("_batch_date") > F.lit(watermark)).select("_batch_date").distinct().collect()}
batches = sorted(batches)
print(f"[{ENV}] silver watermark: {watermark}   new batches: {[str(b) for b in batches] or 'none'}")"""),
    code("""for d in batches:
    # customers: new sign-ups are inserted, moves and segment changes overwrite the old values
    src = bronze_batch("customers", d)
    if src is not None:
        customers = (src
            .withColumn("email", F.nullif(F.lower(F.trim("email")), F.lit("")))
            .withColumn("phone", F.nullif(F.trim("phone"), F.lit("")))
            .withColumn("region", F.coalesce(region_expr[F.lower(F.trim("region"))], F.lit("Unknown")))
            .withColumn("signup_date", parse_date("signup_date"))
            .withColumn("marketing_opt_in", F.lower(F.trim("marketing_opt_in")).isin("y", "yes"))
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
            .dropDuplicates(["customer_id"])
            .select("customer_id", "first_name", "last_name", "full_name", "email", "phone",
                    "city", "region", "segment", "signup_date", "marketing_opt_in", "_batch_date"))
        upsert(customers, "silver_customers", ["customer_id"], d)

    # products: price and category changes
    src = bronze_batch("products", d)
    if src is not None:
        sub_to_cat = (spark.read.table("silver_products").select("subcategory", "category").distinct()
                           .withColumnRenamed("category", "category_fill"))
        products = (src.join(sub_to_cat, "subcategory", "left")
            .withColumn("category", F.coalesce(F.nullif(F.trim("category"), F.lit("")), "category_fill"))
            .withColumn("unit_cost", money("unit_cost"))
            .withColumn("list_price", money("list_price"))
            .withColumn("launch_date", parse_date("launch_date"))
            .dropDuplicates(["product_id"])
            .select("product_id", "product_name", "category", "subcategory", "brand",
                    "unit_cost", "list_price", "launch_date", "_batch_date"))
        upsert(products, "silver_products", ["product_id"], d)

    # orders: new orders plus status changes to older ones (for example Completed -> Returned)
    src = bronze_batch("orders", d)
    if src is not None:
        known = spark.read.table("silver_customers").select("customer_id").withColumn("_known", F.lit(True))
        orders = (src
            .withColumn("order_date", parse_date("order_date"))
            .withColumn("channel", F.initcap(F.trim("channel")))
            .withColumn("shipping_fee", money("shipping_fee"))
            .join(known, "customer_id", "left")
            .withColumn("is_orphan", F.col("_known").isNull())
            .dropDuplicates(["order_id"])
            .select("order_id", "order_date", "customer_id", "store_id", "channel",
                    "payment_method", "order_status", "shipping_fee", "is_orphan", "_batch_date"))

        # same data-quality gate as the full load, checked on this batch before it reaches silver_orders
        orphan_pct = 100 * orders.where("is_orphan").count() / orders.count()
        print(f"[{ENV}] {d} orphan orders: {orphan_pct:.2f}% (limit {MAX_ORPHAN_PCT}%)")
        if orphan_pct > MAX_ORPHAN_PCT:
            raise ValueError(f"[{ENV}] Data-quality gate failed on batch {d}: {orphan_pct:.2f}% orphan orders exceeds {MAX_ORPHAN_PCT}%")
        upsert(orders, "silver_orders", ["order_id"], d)

    src = bronze_batch("order_lines", d)
    if src is not None:
        lines = (src
            .withColumn("line_number", F.col("line_number").cast("int"))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", money("unit_price"))
            .withColumn("discount_pct", F.coalesce(F.col("discount_pct").cast("decimal(4,2)"), F.lit(0).cast("decimal(4,2)")))
            .where(F.col("quantity") > 0)
            .dropDuplicates(["order_id", "line_number"])
            .select("order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct", "_batch_date"))
        upsert(lines, "silver_order_lines", ["order_id", "line_number"], d)

    set_watermark("silver", d)

save_log()"""),
    md("## What MERGE did"),
    code("""display(spark.sql(\"\"\"SELECT batch_date, table_name, rows_inserted, rows_updated
                      FROM etl_load_log WHERE layer = 'silver' ORDER BY batch_date, table_name\"\"\"))"""),
]

# ============================================================ 13 GOLD (SCD Type 2)
gold = [
    md("""# 13 · Gold SCD Type 2 — keep the history of customers and products
`dim_customer` and `dim_product` keep one row per **version**. Each row has a surrogate key, `valid_from`,
`valid_to` and `is_current`. When a tracked attribute changes, the current row is closed (valid_to = the day before)
and a new row is added. Facts store the surrogate key of the version that was current on the order date,
so a customer who moves city keeps their old sales against the old city.

| Dimension | Tracked attributes (a change makes a new version) |
|---|---|
| dim_customer | full_name, city, region, segment |
| dim_product | product_name, category, subcategory, brand, unit_cost, list_price |

**Default lakehouse:** attach `lh_gold`. `lh_silver` must be in the same workspace."""),
    code(WATERMARK),
    code("""SILVER = "lh_silver"
s = lambda t: spark.read.table(f"{SILVER}.silver_{t}")
OPEN_FROM, OPEN_TO = date(1900, 1, 1), date(9999, 12, 31)

TRACKED = {"dim_customer": ["full_name", "city", "region", "segment"],
           "dim_product": ["product_name", "category", "subcategory", "brand", "unit_cost", "list_price"]}

def price_band(df):
    return df.withColumn("price_band", F.when(F.col("list_price") < 25, "Under 25")
                                        .when(F.col("list_price") < 100, "25-99")
                                        .when(F.col("list_price") < 500, "100-499")
                                        .otherwise("500+"))"""),
    md("""## One-off: turn the full-load tables into SCD Type 2
Runs only the first time. Adds the surrogate keys and validity columns to the dimensions (every existing row becomes
version 1, valid from 1900-01-01), adds the keys to the facts and extends `dim_date` into 2026."""),
    code("""def add_versioning(dim, id_col, key_col):
    df = spark.read.table(dim)
    if key_col in df.columns:
        return False
    df = (df.withColumn(key_col, F.row_number().over(Window.orderBy(id_col)))
            .withColumn("valid_from", F.lit(OPEN_FROM))
            .withColumn("valid_to", F.lit(OPEN_TO))
            .withColumn("is_current", F.lit(True))
            .localCheckpoint())
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(dim)
    return True

def add_keys(fact):
    df = spark.read.table(fact)
    if "customer_key" in df.columns:
        return
    c = spark.read.table("dim_customer").select("customer_id", "customer_key")
    p = spark.read.table("dim_product").select("product_id", "product_key")
    df = df.join(c, "customer_id", "left").join(p, "product_id", "left").localCheckpoint()
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fact)
    print(f"{fact}: added customer_key and product_key")

if add_versioning("dim_customer", "customer_id", "customer_key") | add_versioning("dim_product", "product_id", "product_key"):
    print("dimensions converted to SCD Type 2")
add_keys("fact_sales")
add_keys("fact_returns")

if spark.sql("SELECT MAX(date) FROM dim_date").first()[0] < date(2026, 12, 31):
    dim_date = (spark.sql("SELECT explode(sequence(to_date('2023-01-01'), to_date('2026-12-31'), interval 1 day)) AS date")
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("date")))
        .withColumn("month_num", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMM"))
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("week_of_year", F.weekofyear("date"))
        .withColumn("day_name", F.date_format("date", "EEE"))
        .withColumn("is_weekend", F.dayofweek("date").isin(1, 7)))
    dim_date.write.mode("overwrite").saveAsTable("dim_date")
    print("dim_date extended to 2026-12-31")"""),
    md("## SCD Type 2 and fact MERGE, one batch at a time"),
    code("""def scd2(dim, src, id_col, key_col, d):
    \"\"\"Close the current version of every changed row and add a new version. New ids get their first version.\"\"\"
    tracked = TRACKED[dim]
    current = spark.read.table(dim).where("is_current")
    changed = None
    for c in tracked:
        diff = ~F.col(f"s.{c}").eqNullSafe(F.col(f"c.{c}"))
        changed = diff if changed is None else (changed | diff)
    rows = (src.alias("s")
        .join(current.alias("c"), F.col(f"s.{id_col}") == F.col(f"c.{id_col}"), "left")
        .where(F.col(f"c.{key_col}").isNull() | changed)
        .select("s.*", F.col(f"c.{key_col}").isNotNull().alias("_is_change"))
        .localCheckpoint())                                    # freeze before the dimension changes

    # 1. close the current version of the changed rows
    (DeltaTable.forName(spark, dim).alias("t")
        .merge(rows.where("_is_change").alias("s"), f"t.{id_col} = s.{id_col} AND t.is_current")
        .whenMatchedUpdate(set={"valid_to": F.date_sub(F.lit(d), 1), "is_current": F.lit(False)})
        .execute())

    # 2. add the new versions with fresh surrogate keys
    max_key = spark.read.table(dim).agg(F.max(key_col)).first()[0]
    new_rows = (rows.drop("_is_change")
        .withColumn(key_col, F.lit(max_key) + F.row_number().over(Window.orderBy(id_col)))
        .withColumn("valid_from", F.lit(d))
        .withColumn("valid_to", F.lit(OPEN_TO))
        .withColumn("is_current", F.lit(True)))
    new_rows.select(*spark.read.table(dim).columns).write.mode("append").saveAsTable(dim)

    n_changed = rows.where("_is_change").count()
    n_new = rows.count() - n_changed
    log.append(("gold", str(d), dim, n_new + n_changed, n_changed))
    print(f"{d}  {dim:<14} {n_new} new, {n_changed} changed (old version closed, new version added)")

FACT_COLS = ["order_id", "line_number", "date_key", "order_date", "customer_id", "product_id", "store_id",
             "channel", "payment_method", "quantity", "unit_price", "discount_pct", "gross_sales",
             "discount_amount", "net_sales", "cost_amount", "gross_profit", "is_returned",
             "customer_key", "product_key"]

def merge_facts(d):
    \"\"\"Upsert the order lines of every order that is new or changed in this batch.\"\"\"
    orders = s("orders").where(F.col("_batch_date") == F.lit(d)).drop("_batch_date")
    dc = spark.read.table("dim_customer").select("customer_id", "customer_key", "valid_from", "valid_to")
    dp = spark.read.table("dim_product").select("product_id", "product_key", "unit_cost", "valid_from", "valid_to")
    f = (s("order_lines").drop("_batch_date").join(orders, "order_id")
        .withColumn("customer_id", F.when(F.col("is_orphan"), "UNKNOWN").otherwise(F.col("customer_id")))
        .alias("f")
        # the version of the customer and product that was current on the order date
        .join(dc.alias("c"), (F.col("f.customer_id") == F.col("c.customer_id"))
              & F.col("f.order_date").between(F.col("c.valid_from"), F.col("c.valid_to")), "left")
        .join(dp.alias("p"), (F.col("f.product_id") == F.col("p.product_id"))
              & F.col("f.order_date").between(F.col("p.valid_from"), F.col("p.valid_to")), "left")
        .select("f.*", "c.customer_key", "p.product_key", "p.unit_cost")
        .withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
        .withColumn("gross_sales", F.col("quantity") * F.col("unit_price"))
        .withColumn("discount_amount", F.round(F.col("gross_sales") * F.col("discount_pct"), 2))
        .withColumn("net_sales", F.col("gross_sales") - F.col("discount_amount"))
        .withColumn("cost_amount", F.col("quantity") * F.col("unit_cost"))
        .withColumn("gross_profit", F.col("net_sales") - F.col("cost_amount"))
        .withColumn("is_returned", F.col("order_status") == "Returned"))
    cols = {c: f"s.{c}" for c in FACT_COLS}
    (DeltaTable.forName(spark, "fact_sales").alias("t")
        .merge(f.alias("s"), "t.order_id = s.order_id AND t.line_number = s.line_number")
        .whenMatchedDelete(condition="s.order_status = 'Cancelled'")
        .whenMatchedUpdate(set=cols)
        .whenNotMatchedInsert(condition="s.order_status <> 'Cancelled'", values=cols)
        .execute())
    log_last_write("gold", d, "fact_sales")

def silver_batch(table, d):
    # rows of a silver table that changed in this batch, or None when nothing did
    df = s(table)
    if "_batch_date" not in df.columns:         # no incremental change has reached this table yet
        return None
    df = df.where(F.col("_batch_date") == F.lit(d)).drop("_batch_date")
    return None if df.isEmpty() else df

watermark = get_watermark("gold")
batches = set()
for t in ["customers", "products", "orders"]:
    if "_batch_date" in s(t).columns:
        batches |= {r[0] for r in s(t).where(F.col("_batch_date") > F.lit(watermark)).select("_batch_date").distinct().collect()}
batches = sorted(batches)
print(f"gold watermark: {watermark}   new batches: {[str(b) for b in batches] or 'none'}")

for d in batches:
    customers = silver_batch("customers", d)
    if customers is not None:
        customers = customers.select("customer_id", "full_name", "city", "region", "segment", "signup_date", "marketing_opt_in")
        scd2("dim_customer", customers, "customer_id", "customer_key", d)
    products = silver_batch("products", d)
    if products is not None:
        scd2("dim_product", price_band(products), "product_id", "product_key", d)
    if silver_batch("orders", d) is not None:
        merge_facts(d)
    set_watermark("gold", d)

save_log()"""),
    md("## Follow one customer through the history"),
    code("""display(spark.sql(\"\"\"
SELECT customer_key, customer_id, full_name, city, region, segment, valid_from, valid_to, is_current
FROM dim_customer WHERE customer_id = 'C00042' ORDER BY valid_from\"\"\"))"""),
    code("""display(spark.sql(\"\"\"
SELECT c.city, c.valid_from, c.valid_to, COUNT(DISTINCT f.order_id) AS orders, ROUND(SUM(f.net_sales), 2) AS net_sales
FROM fact_sales f JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE c.customer_id = 'C00042'
GROUP BY c.city, c.valid_from, c.valid_to ORDER BY c.valid_from\"\"\"))"""),
    code("""display(spark.sql(\"\"\"
SELECT product_key, product_id, product_name, subcategory, list_price, price_band, valid_from, valid_to, is_current
FROM dim_product WHERE product_id IN ('P0001', 'P0093', 'P0147', 'P0200') ORDER BY product_id, valid_from\"\"\"))"""),
]

# ============================================================ 14 MODEL (one-off)
model = [
    md("""# 14 · Semantic model — relationships on surrogate keys (one-off)
With SCD Type 2, `customer_id` and `product_id` are no longer unique in the dimensions, so the relationships move
to `customer_key` and `product_key`. This adds the new columns to the Direct Lake tables, swaps the relationships
and hides the keys.

**Default lakehouse:** attach `lh_gold`."""),
    code("%pip install -q semantic-link-labs"),
    code("""import sempy_labs as labs
from sempy_labs.tom import connect_semantic_model

MODEL = "Meridian Retail Model"
NEW_COLUMNS = {
    "dim_customer": [("customer_key", "Int64"), ("valid_from", "DateTime"), ("valid_to", "DateTime"), ("is_current", "Boolean")],
    "dim_product":  [("product_key", "Int64"), ("valid_from", "DateTime"), ("valid_to", "DateTime"), ("is_current", "Boolean")],
    "fact_sales":   [("customer_key", "Int64"), ("product_key", "Int64")],
    "fact_returns": [("customer_key", "Int64"), ("product_key", "Int64")],
}

with connect_semantic_model(dataset=MODEL, readonly=False) as tom:
    for table, cols in NEW_COLUMNS.items():
        existing = {c.Name for c in tom.model.Tables[table].Columns}
        for name, dtype in cols:
            if name not in existing:
                tom.add_data_column(table_name=table, column_name=name, source_column=name, data_type=dtype)

    # drop the relationships on the business ids ...
    for r in list(tom.model.Relationships):
        if r.FromTable.Name in ("fact_sales", "fact_returns") and r.FromColumn.Name in ("customer_id", "product_id"):
            tom.model.Relationships.Remove(r)
    # ... and join on the surrogate keys instead
    for fact in ("fact_sales", "fact_returns"):
        for key, dim in (("customer_key", "dim_customer"), ("product_key", "dim_product")):
            tom.add_relationship(from_table=fact, from_column=key, to_table=dim, to_column=key,
                                 from_cardinality="Many", to_cardinality="One")
            tom.model.Tables[fact].Columns[key].IsHidden = True
    tom.model.Tables["dim_customer"].Columns["customer_key"].IsHidden = True
    tom.model.Tables["dim_product"].Columns["product_key"].IsHidden = True
print("relationships now use customer_key and product_key")"""),
    code("""labs.refresh_semantic_model(dataset=MODEL)
print("refreshed")"""),
]

for name, cells in [("11_bronze_incremental", bronze), ("12_silver_merge", silver),
                    ("13_gold_scd2", gold), ("14_model_surrogate_keys", model)]:
    with open(os.path.join(OUT, f"{name}.ipynb"), "w") as f:
        json.dump(nb(cells), f, indent=1)
    print("wrote", f"notebooks/{name}.ipynb")
