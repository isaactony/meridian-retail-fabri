# Fabric notebook source

# METADATA ********************

# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "53e48b96-3daa-46e5-9242-a60d045ad694",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "770fb0e0-c8b3-485a-b29a-0811485772df",
# META       "known_lakehouses": [
# META         {
# META           "id": "53e48b96-3daa-46e5-9242-a60d045ad694"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 12 · Silver merge — upsert the new rows with Delta MERGE
# For each new bronze batch, cleans the rows with the same rules as `02_silver_clean` and merges them into silver:
# rows with a new key are inserted, rows with a known key are updated. Customer moves, price changes and late status
# changes on old orders all arrive this way. MERGE is idempotent, so running the same batch twice changes nothing.
# 
# **Default lakehouse:** attach `lh_silver`. `lh_bronze` must be in the same workspace.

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

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")   # lets MERGE add _batch_date

BRONZE = "lh_bronze"
vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
MAX_ORPHAN_PCT = float(vl.max_orphan_pct)

def parse_date(c):
    c = F.trim(F.col(c))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"),
                      F.to_date(c, "yyyy/MM/dd"), F.to_date(c, "dd-MMM-yyyy"))

def money(c):
    return F.regexp_replace(F.trim(F.col(c)), "[£$,\\s]", "").cast("decimal(10,2)")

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
    """Insert new keys, update known keys."""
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
print(f"[{ENV}] silver watermark: {watermark}   new batches: {[str(b) for b in batches] or 'none'}")

# CELL ********************

for d in batches:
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
        # lines that point at a product silver has never seen go to quarantine instead of silver
        known = spark.read.table("silver_products").select("product_id")
        unknown = lines.join(known, "product_id", "left_anti")
        n_unknown = unknown.count()
        if n_unknown:
            unknown.withColumn("_rejected_reason", F.lit("unknown product_id")) \
                .write.format("delta").mode("append").saveAsTable("silver_order_lines_rejected")
            print(f"{d}: {n_unknown} order lines quarantined (unknown product_id)")
        lines = lines.join(known, "product_id", "left_semi")
        upsert(lines, "silver_order_lines", ["order_id", "line_number"], d)

    set_watermark("silver", d)

save_log()

# MARKDOWN ********************

# ## What MERGE did

# CELL ********************

display(spark.sql("""SELECT batch_date, table_name, rows_inserted, rows_updated
                      FROM etl_load_log WHERE layer = 'silver' ORDER BY batch_date, table_name"""))
