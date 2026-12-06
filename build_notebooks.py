"""Builds the three Fabric notebooks (.ipynb) for the Meridian Retail medallion project.
Run: python3 build_notebooks.py  -> notebooks/*.ipynb (import them into Fabric)."""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "notebooks")
os.makedirs(OUT, exist_ok=True)


def nb(cells):
    out = []
    for kind, src in cells:
        src = src.strip("\n")
        out.append({
            "cell_type": kind, "metadata": {}, "source": src.splitlines(keepends=True),
            **({"outputs": [], "execution_count": None} if kind == "code" else {}),
        })
    return {"cells": out, "metadata": {"language_info": {"name": "python"},
            "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"}},
            "nbformat": 4, "nbformat_minor": 5}


def md(s): return ("markdown", s)
def code(s): return ("code", s)


# ============================================================ 01 BRONZE
bronze = [
    md("""# 01 · Bronze — ingest raw files
**Meridian Retail Co. medallion project**

Reads the raw CSV exports from `lh_bronze` → `Files/raw/` and lands them **as-is** (all columns as text) into Delta tables,
adding lineage columns. No cleaning happens here — Bronze is a faithful, replayable copy of the source.

**Default lakehouse:** attach `lh_bronze` to this notebook."""),
    code("""from pyspark.sql import functions as F

# Environment settings live in the vl_meridian variable library, so the same code runs in Dev, Test and Prod.
vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
RAW = vl.raw_path   # Dev: Files/raw in this lakehouse; Test/Prod: the shared landing zone in OneLake
print(f"[{ENV}] reading raw files from {RAW}")
SOURCES = {
    "customers":     "customers.csv",
    "products":      "products.csv",
    "stores":        "stores.csv",
    "orders":        "orders_*.csv",      # one file per year — wildcard picks them all up
    "order_lines":   "order_lines.csv",
    "returns":       "returns.csv",
    "sales_targets": "sales_targets.csv",
}"""),
    code("""for table, pattern in SOURCES.items():
    df = (spark.read
            .option("header", True)
            .option("inferSchema", False)        # keep everything as string in Bronze
            .csv(f"{RAW}/{pattern}")
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_ingested_at", F.current_timestamp()))
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"bronze_{table}"))
    print(f"bronze_{table:<15} {df.count():>9,} rows")"""),
    md("## Quick check"),
    code("""display(spark.sql(\"\"\"
SELECT 'orders' AS tbl, COUNT(*) AS rows FROM bronze_orders
UNION ALL SELECT 'order_lines', COUNT(*) FROM bronze_order_lines
UNION ALL SELECT 'customers', COUNT(*) FROM bronze_customers
UNION ALL SELECT 'products', COUNT(*) FROM bronze_products
\"\"\"))"""),
]

# ============================================================ 02 SILVER
silver = [
    md("""# 02 · Silver — clean, standardise, validate
Reads `lh_bronze`, fixes data-quality issues, enforces types and writes clean Delta tables to `lh_silver`.

| Issue in source | Fix |
|---|---|
| Duplicate customers, mixed-case / blank emails | lower-case + trim, dedupe on `customer_id` |
| Region spelt many ways (`north`, `N.`, `Midlands`…) | map to 5 standard regions |
| Dates in 4 formats | `coalesce` over several `to_date` patterns |
| Prices stored as text (`£1,299.00`) | strip symbols → `decimal(10,2)` |
| Missing product category | infer from subcategory |
| Zero / negative quantities, duplicate order lines | filter + `dropDuplicates` |
| Orders for unknown customers | kept, flagged as `is_orphan` (map to *Unknown* in Gold) |

**Default lakehouse:** attach `lh_silver`. `lh_bronze` must be in the same workspace."""),
    code("""from pyspark.sql import functions as F, Window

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
    return F.regexp_replace(F.trim(F.col(c)), "[£$,\\\\s]", "").cast("decimal(10,2)")

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<22} {df.count():>9,} rows")

dq = []   # data-quality log: (table, check, rows_affected)"""),
    md("## Customers"),
    code("""region_map = {"north": "North", "n.": "North", "south": "South", "sth": "South",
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
save(customers, "silver_customers")"""),
    md("## Products & stores"),
    code("""sub_to_cat = (spark.read.table(f"{BRONZE}.bronze_products")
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
save(stores, "silver_stores")"""),
    md("## Orders & order lines"),
    code("""known_customers = customers.select("customer_id").withColumn("_known", F.lit(True))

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
save(lines, "silver_order_lines")"""),
    md("## Returns & targets"),
    code("""returns = (spark.read.table(f"{BRONZE}.bronze_returns")
    .withColumn("return_date", parse_date("return_date"))
    .withColumn("quantity_returned", F.col("quantity_returned").cast("int"))
    .withColumn("refund_amount", money("refund_amount"))
    .drop("_source_file", "_ingested_at"))
save(returns, "silver_returns")

targets = (spark.read.table(f"{BRONZE}.bronze_sales_targets")
    .withColumn("month_start", F.to_date(F.concat("month", F.lit("-01"))))
    .withColumn("target_amount", F.col("target_amount").cast("decimal(12,2)"))
    .select("store_id", "month_start", "target_amount"))
save(targets, "silver_sales_targets")"""),
    md("## Data-quality report and gate"),
    code("""dq_df = spark.createDataFrame(dq, "table string, check string, rows_affected long") \\
             .withColumn("run_at", F.current_timestamp())
dq_df.write.mode("append").saveAsTable("silver_dq_log")
display(dq_df)

# Data-quality gate: stop the run (and the pipeline) when too many orders point at unknown customers.
# The threshold comes from the variable library, so each environment can be stricter or looser.
orphan_pct = 100 * orders.where("is_orphan").count() / orders.count()
print(f"[{ENV}] orphan orders: {orphan_pct:.2f}% (limit {MAX_ORPHAN_PCT}%)")
if orphan_pct > MAX_ORPHAN_PCT:
    raise ValueError(f"[{ENV}] Data-quality gate failed: {orphan_pct:.2f}% orphan orders exceeds {MAX_ORPHAN_PCT}%")
print("data-quality gate passed")"""),
]

# ============================================================ 03 GOLD
gold = [
    md("""# 03 · Gold — star schema for Power BI
Builds business-ready dimension and fact tables in `lh_gold`:

```
           dim_date
              │
dim_customer ─┼─ fact_sales ─┬─ dim_product
              │              └─ dim_store
         fact_returns   fact_sales_target
```
`fact_sales` grain = one row per order line. Measures: gross sales, discount, net sales, cost, gross profit.

**Default lakehouse:** attach `lh_gold`. `lh_silver` must be in the same workspace."""),
    code("""from pyspark.sql import functions as F

SILVER = "lh_silver"
s = lambda t: spark.read.table(f"{SILVER}.silver_{t}")

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<20} {df.count():>9,} rows")"""),
    md("## Dimensions"),
    code("""# dim_date — continuous calendar covering all activity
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
save(s("stores"), "dim_store")"""),
    md("## Facts"),
    code("""orders = s("orders").where("order_status <> 'Cancelled'")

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
save(fact_target, "fact_sales_target")"""),
    md("## Sanity check — yearly KPIs"),
    code("""display(spark.sql(\"\"\"
SELECT d.year,
       ROUND(SUM(f.net_sales), 0)                     AS net_sales,
       ROUND(SUM(f.gross_profit), 0)                  AS gross_profit,
       ROUND(SUM(f.gross_profit) / SUM(f.net_sales), 3) AS margin_pct,
       COUNT(DISTINCT f.order_id)                     AS orders
FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year ORDER BY d.year
\"\"\"))"""),
]

for name, cells in [("01_bronze_ingest", bronze), ("02_silver_clean", silver), ("03_gold_star_schema", gold)]:
    with open(os.path.join(OUT, f"{name}.ipynb"), "w") as f:
        json.dump(nb(cells), f, indent=1)
    print("wrote", f"notebooks/{name}.ipynb")
