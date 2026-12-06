# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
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

# # 02 · Silver — clean, standardise, validate
# Reads `lh_bronze`, fixes data-quality issues, enforces types and writes clean Delta tables to `lh_silver`.
# 
# | Issue in source | Fix |
# |---|---|
# | Duplicate customers, mixed-case / blank emails | lower-case + trim, dedupe on `customer_id` |
# | Region spelt many ways (`north`, `N.`, `Midlands`…) | map to 5 standard regions |
# | Dates in 4 formats | `coalesce` over several `to_date` patterns |
# | Prices stored as text (`£1,299.00`) | strip symbols → `decimal(10,2)` |
# | Missing product category | infer from subcategory |
# | Zero / negative quantities, duplicate order lines | filter + `dropDuplicates` |
# | Orders for unknown customers | kept, flagged as `is_orphan` (map to *Unknown* in Gold) |
# 
# **Default lakehouse:** attach `lh_silver`. `lh_bronze` must be in the same workspace.

# CELL ********************

from pyspark.sql import functions as F, Window

BRONZE = "lh_bronze"
# Environment settings live in the vl_meridian variable library, so the same code runs in Dev, Test and Prod.
vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
MAX_ORPHAN_PCT = float(vl.max_orphan_pct)   # data-quality gate threshold, set per environment

def parse_date(c):
    c = F.trim(F.col(c))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"),
                      F.to_date(c, "yyyy/MM/dd"), F.to_date(c, "dd-MMM-yyyy"))

def money(c):
    return F.regexp_replace(F.trim(F.col(c)), "[£$,\\s]", "").cast("decimal(10,2)")

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<22} {df.count():>9,} rows")

dq = []   # data-quality log: (table, check, rows_affected)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Customers

# CELL ********************

region_map = {"north": "North", "n.": "North", "south": "South", "sth": "South",
              "east": "East", "e.": "East", "west": "West",
              "central": "Central", "centre": "Central", "midlands": "Central"}
region_expr = F.create_map([F.lit(x) for kv in region_map.items() for x in kv])

c = spark.read.table(f"{BRONZE}.bronze_customers")
raw_n = c.count()
customers = (c
    .withColumn("email", F.nullif(F.lower(F.trim("email")), F.lit("")))
    .withColumn("phone", F.nullif(F.trim("phone"), F.lit("")))
    .withColumn("region", F.coalesce(region_expr[F.lower(F.trim("region"))], F.lit("Unknown")))
    .withColumn("signup_date", parse_date("signup_date"))
    .withColumn("marketing_opt_in", F.lower(F.trim("marketing_opt_in")).isin("y", "yes"))
    .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
    .dropDuplicates(["customer_id"])
    .select("customer_id", "first_name", "last_name", "full_name", "email", "phone",
            "city", "region", "segment", "signup_date", "marketing_opt_in"))
dq.append(("customers", "duplicates removed", raw_n - customers.count()))
save(customers, "silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Products & stores

# CELL ********************

sub_to_cat = (spark.read.table(f"{BRONZE}.bronze_products")
    .where(F.trim("category") != "").select("subcategory", "category").distinct()
    .withColumnRenamed("category", "category_fill"))

p = spark.read.table(f"{BRONZE}.bronze_products")
dq.append(("products", "missing category filled", p.where(F.coalesce(F.trim("category"), F.lit("")) == "").count()))
products = (p.join(sub_to_cat, "subcategory", "left")
    .withColumn("category", F.coalesce(F.nullif(F.trim("category"), F.lit("")), "category_fill"))
    .withColumn("unit_cost", money("unit_cost"))
    .withColumn("list_price", money("list_price"))
    .withColumn("launch_date", parse_date("launch_date"))
    .select("product_id", "product_name", "category", "subcategory", "brand",
            "unit_cost", "list_price", "launch_date"))
save(products, "silver_products")

stores = (spark.read.table(f"{BRONZE}.bronze_stores")
    .withColumn("open_date", parse_date("open_date"))
    .withColumn("floor_area_sqm", F.col("floor_area_sqm").cast("int"))
    .drop("_source_file", "_ingested_at"))
save(stores, "silver_stores")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Orders & order lines

# CELL ********************

known_customers = customers.select("customer_id").withColumn("_known", F.lit(True))

o = spark.read.table(f"{BRONZE}.bronze_orders")
orders = (o
    .withColumn("order_date", parse_date("order_date"))
    .withColumn("channel", F.initcap(F.trim("channel")))
    .withColumn("shipping_fee", money("shipping_fee"))
    .join(known_customers, "customer_id", "left")
    .withColumn("is_orphan", F.col("_known").isNull())
    .dropDuplicates(["order_id"])
    .select("order_id", "order_date", "customer_id", "store_id", "channel",
            "payment_method", "order_status", "shipping_fee", "is_orphan"))
dq.append(("orders", "unparseable dates", orders.where("order_date IS NULL").count()))
dq.append(("orders", "orphan customer ids (flagged)", orders.where("is_orphan").count()))
save(orders, "silver_orders")

l = spark.read.table(f"{BRONZE}.bronze_order_lines")
raw_n = l.count()
lines = (l
    .withColumn("line_number", F.col("line_number").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", money("unit_price"))
    .withColumn("discount_pct", F.coalesce(F.col("discount_pct").cast("decimal(4,2)"), F.lit(0).cast("decimal(4,2)")))
    .where(F.col("quantity") > 0)
    .dropDuplicates(["order_id", "line_number"])
    .select("order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct"))
dq.append(("order_lines", "bad qty / duplicate lines removed", raw_n - lines.count()))
save(lines, "silver_order_lines")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Returns & targets

# CELL ********************

returns = (spark.read.table(f"{BRONZE}.bronze_returns")
    .withColumn("return_date", parse_date("return_date"))
    .withColumn("quantity_returned", F.col("quantity_returned").cast("int"))
    .withColumn("refund_amount", money("refund_amount"))
    .drop("_source_file", "_ingested_at"))
save(returns, "silver_returns")

targets = (spark.read.table(f"{BRONZE}.bronze_sales_targets")
    .withColumn("month_start", F.to_date(F.concat("month", F.lit("-01"))))
    .withColumn("target_amount", F.col("target_amount").cast("decimal(12,2)"))
    .select("store_id", "month_start", "target_amount"))
save(targets, "silver_sales_targets")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Data-quality report

# CELL ********************

dq_df = spark.createDataFrame(dq, "table string, check string, rows_affected long") \
             .withColumn("run_at", F.current_timestamp())
dq_df.write.mode("append").saveAsTable("silver_dq_log")
display(dq_df)

# Data-quality gate: stop the run (and the pipeline) when too many orders point at unknown customers.
# The threshold comes from the variable library, so each environment can be stricter or looser.
orphan_pct = 100 * orders.where("is_orphan").count() / orders.count()
print(f"[{ENV}] orphan orders: {orphan_pct:.2f}% (limit {MAX_ORPHAN_PCT}%)")
if orphan_pct > MAX_ORPHAN_PCT:
    raise ValueError(f"[{ENV}] Data-quality gate failed: {orphan_pct:.2f}% orphan orders exceeds {MAX_ORPHAN_PCT}%")
print("data-quality gate passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
