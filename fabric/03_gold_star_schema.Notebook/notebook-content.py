# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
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

# # 03 · Gold — star schema for Power BI
# Builds business-ready dimension and fact tables in `lh_gold`:
# 
# ```
#            dim_date
#               │
# dim_customer ─┼─ fact_sales ─┬─ dim_product
#               │              └─ dim_store
#          fact_returns   fact_sales_target
# ```
# `fact_sales` grain = one row per order line. Measures: gross sales, discount, net sales, cost, gross profit.
# 
# **Default lakehouse:** attach `lh_gold`. `lh_silver` must be in the same workspace.

# CELL ********************

from pyspark.sql import functions as F

SILVER = "lh_silver"
s = lambda t: spark.read.table(f"{SILVER}.silver_{t}")

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<20} {df.count():>9,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Dimensions

# CELL ********************

# dim_date — continuous calendar covering all activity
dim_date = (spark.sql("SELECT explode(sequence(to_date('2023-01-01'), to_date('2025-12-31'), interval 1 day)) AS date")
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("date")))
    .withColumn("month_num", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn("day_name", F.date_format("date", "EEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7)))
save(dim_date, "dim_date")

unknown_customer = spark.createDataFrame(
    [("UNKNOWN", "Unknown customer", "Unknown", "Unknown", "Unknown", None, False)],
    "customer_id string, full_name string, city string, region string, segment string, signup_date date, marketing_opt_in boolean")
dim_customer = (s("customers")
    .select("customer_id", "full_name", "city", "region", "segment", "signup_date", "marketing_opt_in")
    .unionByName(unknown_customer))
save(dim_customer, "dim_customer")

dim_product = (s("products")
    .withColumn("price_band", F.when(F.col("list_price") < 25, "Under 25")
                                .when(F.col("list_price") < 100, "25-99")
                                .when(F.col("list_price") < 500, "100-499")
                                .otherwise("500+")))
save(dim_product, "dim_product")
save(s("stores"), "dim_store")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Facts

# CELL ********************

orders = s("orders").where("order_status <> 'Cancelled'")

fact_sales = (s("order_lines").join(orders, "order_id")
    .join(s("products").select("product_id", "unit_cost"), "product_id", "left")
    .withColumn("customer_id", F.when(F.col("is_orphan"), "UNKNOWN").otherwise(F.col("customer_id")))
    .withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
    .withColumn("gross_sales", F.col("quantity") * F.col("unit_price"))
    .withColumn("discount_amount", F.round(F.col("gross_sales") * F.col("discount_pct"), 2))
    .withColumn("net_sales", F.col("gross_sales") - F.col("discount_amount"))
    .withColumn("cost_amount", F.col("quantity") * F.col("unit_cost"))
    .withColumn("gross_profit", F.col("net_sales") - F.col("cost_amount"))
    .withColumn("is_returned", F.col("order_status") == "Returned")
    .select("order_id", "line_number", "date_key", "order_date", "customer_id", "product_id",
            "store_id", "channel", "payment_method", "quantity", "unit_price", "discount_pct",
            "gross_sales", "discount_amount", "net_sales", "cost_amount", "gross_profit", "is_returned"))
save(fact_sales, "fact_sales")

fact_returns = (s("returns")
    .join(s("orders").select("order_id", "store_id", "customer_id", "is_orphan"), "order_id", "left")
    .withColumn("customer_id", F.when(F.col("is_orphan"), "UNKNOWN").otherwise(F.col("customer_id")))
    .withColumn("date_key", F.date_format("return_date", "yyyyMMdd").cast("int"))
    .drop("is_orphan"))
save(fact_returns, "fact_returns")

fact_target = (s("sales_targets")
    .withColumn("date_key", F.date_format("month_start", "yyyyMMdd").cast("int")))
save(fact_target, "fact_sales_target")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Sanity check — yearly KPIs

# CELL ********************

display(spark.sql("""
SELECT d.year,
       ROUND(SUM(f.net_sales), 0)                     AS net_sales,
       ROUND(SUM(f.gross_profit), 0)                  AS gross_profit,
       ROUND(SUM(f.gross_profit) / SUM(f.net_sales), 3) AS margin_pct,
       COUNT(DISTINCT f.order_id)                     AS orders
FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year ORDER BY d.year
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
