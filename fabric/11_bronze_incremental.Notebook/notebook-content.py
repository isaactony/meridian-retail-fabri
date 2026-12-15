# Fabric notebook source

# METADATA ********************

# META {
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

# # 11 · Bronze incremental — load only the new daily folders
# The source drops one folder per day under `Files/incoming/<yyyy-mm-dd>/`. This notebook compares the folder names
# with the bronze watermark, appends only the folders it has not seen yet, and moves the watermark forward after each one.
# If a run fails half way, the next run starts from the first folder that did not finish.
# 
# **Default lakehouse:** attach `lh_bronze`.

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

vl = notebookutils.variableLibrary.getLibrary("vl_meridian")
ENV = vl.environment
RAW = vl.raw_path.rstrip("/")
INCOMING = RAW[: RAW.rfind("/")] + "/incoming"   # Files/raw becomes Files/incoming, in every environment

FILES = {"customers": "customers.csv", "products": "products.csv",
         "orders": "orders.csv", "order_lines": "order_lines.csv"}

watermark = get_watermark("bronze")
folders = sorted(f.name.strip("/") for f in notebookutils.fs.ls(INCOMING) if f.isDir)
batches = [d for d in folders if date.fromisoformat(d) > watermark]
print(f"[{ENV}] bronze watermark: {watermark}   folders in incoming: {len(folders)}   new: {batches or 'none'}")

# CELL ********************

for d in batches:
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

save_log()

# MARKDOWN ********************

# ## Watermark and load log

# CELL ********************

display(spark.sql("SELECT * FROM etl_watermark"))
display(spark.sql("SELECT batch_date, table_name, rows_inserted, loaded_at FROM etl_load_log ORDER BY batch_date, table_name"))
