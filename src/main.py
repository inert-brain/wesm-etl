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

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.test")
spark.sql("""
    CREATE TABLE IF NOT EXISTS local.test.bin(
    id INT,
    notes STRING
    ) USING iceberg
""")
spark.sql("INSERT INTO local.test.bin VALUES (1, 'noice')")

spark.sql("SELECT * FROM local.test.bin").show()
spark.sql("SELECT * FROM local.test.bin").show(truncate=False)

print("Stopping Spark")
spark.stop()
