import os
import shutil
import tempfile

import pytest


@pytest.fixture(scope="session")
def spark():
    """A local Spark session with Delta Lake, matching Fabric Runtime 1.3 (Spark 3.5, Delta 3.2)."""
    pyspark = pytest.importorskip("pyspark")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="spark-warehouse-")
    builder = (SparkSession.builder.master("local[2]").appName("meridian-tests")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", warehouse)
               # Fabric writes every table as Delta unless told otherwise; plain Spark defaults to Parquet
               .config("spark.sql.sources.default", "delta")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    session.sparkContext.setCheckpointDir(os.path.join(warehouse, "_checkpoints"))
    yield session
    session.stop()
    shutil.rmtree(warehouse, ignore_errors=True)
