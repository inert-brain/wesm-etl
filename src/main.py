import pandas as pd
import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from bronze import ingest_csv, split_bronze_quarantine
from schemas import *


RAW_LWAP_PATH = "/app/data/raw/final_lwap_20261125.csv"
RAW_STLP_PATH = "/app/data/raw/STLPRICE_202611252200.csv"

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
raw_lwap_df = ingest_csv(spark, RAW_LWAP_PATH, LWAP_BRONZE_SCHEMA)
raw_stlp_df = ingest_csv(spark, RAW_STLP_PATH, STLP_BRONZE_SCHEMA)

raw_lwap_df.show(5, truncate=False)
print("LWAP shape: ", (raw_lwap_df.count(), len(raw_lwap_df.columns)), "\n")

raw_stlp_df.show(5, truncate=False)
print("STLP shape: ", (raw_stlp_df.count(), len(raw_stlp_df.columns)), "\n")



print("Stopping Spark")
spark.stop()
