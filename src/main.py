import pandas as pd
import numpy as np
from pyspark.sql import SparkSession


spark = (SparkSession.builder
        .appName("wesm-pipeline")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/app/data/warehouse")
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# bronze quarantine -> bronze -> silver quarantine -> silver -> gold -> nextwork -> dashboard



print("Stopping Spark")
spark.stop()
