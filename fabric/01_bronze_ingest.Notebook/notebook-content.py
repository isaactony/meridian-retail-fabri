# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d704fc3c-a13e-474a-af6d-5f755bb10ff3",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "770fb0e0-c8b3-485a-b29a-0811485772df",
# META       "known_lakehouses": [
# META         {
# META           "id": "d704fc3c-a13e-474a-af6d-5f755bb10ff3"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 01 · Bronze — ingest raw files
# **Meridian Retail Co. medallion project**
# 
# Reads the raw CSV exports from `lh_bronze` → `Files/raw/` and lands them **as-is** (all columns as text) into Delta tables,
# adding lineage columns. No cleaning happens here — Bronze is a faithful, replayable copy of the source.
# 
# **Default lakehouse:** attach `lh_bronze` to this notebook.

# CELL ********************

from pyspark.sql import functions as F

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
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table, pattern in SOURCES.items():
    df = (spark.read
            .option("header", True)
            .option("inferSchema", False)        # keep everything as string in Bronze
            .csv(f"{RAW}/{pattern}")
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_ingested_at", F.current_timestamp()))
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"bronze_{table}"))
    print(f"bronze_{table:<15} {df.count():>9,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Quick check

# CELL ********************

display(spark.sql("""
SELECT 'orders' AS tbl, COUNT(*) AS rows FROM bronze_orders
UNION ALL SELECT 'order_lines', COUNT(*) FROM bronze_order_lines
UNION ALL SELECT 'customers', COUNT(*) FROM bronze_customers
UNION ALL SELECT 'products', COUNT(*) FROM bronze_products
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
