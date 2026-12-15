# Fabric notebook source

# METADATA ********************

# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "467967bb-09c3-4ecc-8e44-cd062397532c",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "770fb0e0-c8b3-485a-b29a-0811485772df",
# META       "known_lakehouses": [
# META         {
# META           "id": "467967bb-09c3-4ecc-8e44-cd062397532c"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 13 · Gold SCD Type 2 — keep the history of customers and products
# `dim_customer` and `dim_product` keep one row per **version**. Each row has a surrogate key, `valid_from`,
# `valid_to` and `is_current`. When a tracked attribute changes, the current row is closed (valid_to = the day before)
# and a new row is added. Facts store the surrogate key of the version that was current on the order date,
# so a customer who moves city keeps their old sales against the old city.
# 
# | Dimension | Tracked attributes (a change makes a new version) |
# |---|---|
# | dim_customer | full_name, city, region, segment |
# | dim_product | product_name, category, subcategory, brand, unit_cost, list_price |
# 
# **Default lakehouse:** attach `lh_gold`. `lh_silver` must be in the same workspace.

# CELL ********************

from datetime import date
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
              .write.mode("append").saveAsTable("etl_load_log"))

# CELL ********************

SILVER = "lh_silver"
s = lambda t: spark.read.table(f"{SILVER}.silver_{t}")
OPEN_FROM, OPEN_TO = date(1900, 1, 1), date(9999, 12, 31)

TRACKED = {"dim_customer": ["full_name", "city", "region", "segment"],
           "dim_product": ["product_name", "category", "subcategory", "brand", "unit_cost", "list_price"]}

def price_band(df):
    return df.withColumn("price_band", F.when(F.col("list_price") < 25, "Under 25")
                                        .when(F.col("list_price") < 100, "25-99")
                                        .when(F.col("list_price") < 500, "100-499")
                                        .otherwise("500+"))

# MARKDOWN ********************

# ## One-off: turn the full-load tables into SCD Type 2
# Runs only the first time. Adds the surrogate keys and validity columns to the dimensions (every existing row becomes
# version 1, valid from 1900-01-01), adds the keys to the facts and extends `dim_date` into 2026.

# CELL ********************

def add_versioning(dim, id_col, key_col):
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
    print("dim_date extended to 2026-12-31")

# MARKDOWN ********************

# ## SCD Type 2 and fact MERGE, one batch at a time

# CELL ********************

def scd2(dim, src, id_col, key_col, d):
    """Close the current version of every changed row and add a new version. New ids get their first version."""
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
    """Upsert the order lines of every order that is new or changed in this batch."""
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

save_log()

# MARKDOWN ********************

# ## Follow one customer through the history

# CELL ********************

display(spark.sql("""
SELECT customer_key, customer_id, full_name, city, region, segment, valid_from, valid_to, is_current
FROM dim_customer WHERE customer_id = 'C00042' ORDER BY valid_from"""))

# CELL ********************

display(spark.sql("""
SELECT c.city, c.valid_from, c.valid_to, COUNT(DISTINCT f.order_id) AS orders, ROUND(SUM(f.net_sales), 2) AS net_sales
FROM fact_sales f JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE c.customer_id = 'C00042'
GROUP BY c.city, c.valid_from, c.valid_to ORDER BY c.valid_from"""))

# CELL ********************

display(spark.sql("""
SELECT product_key, product_id, product_name, subcategory, list_price, price_band, valid_from, valid_to, is_current
FROM dim_product WHERE product_id IN ('P0001', 'P0093', 'P0147', 'P0200') ORDER BY product_id, valid_from"""))
