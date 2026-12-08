import pandas as pd
import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from bronze import ingest_csv, split_bronze_quarantine, write_bronze_tables
from schemas import *


RAW_LWAP_PATH = "/app/data/raw/final_lwap_20261125.csv"
RAW_STLP_PATH = "/app/data/raw/STLPRICE_202611252200.csv"

def describe_df(df: DataFrame, name: str):
    print(name, " shape", (df.count(), len(df.columns)), "\n")
    df.show(5, truncate=False)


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

describe_df(raw_lwap_df, "RAW LWAP")
describe_df(raw_stlp_df, "RAW STLP")


bronze_lwap_df, lwap_quarantine_df = split_bronze_quarantine(raw_lwap_df, "BRONZE_LWAP")
bronze_stlp_df, stlp_quarantine_df = split_bronze_quarantine(raw_stlp_df, "BRONZE_STLP")

describe_df(bronze_lwap_df, "bronze LWAP")
describe_df(lwap_quarantine_df, "bronze LWAP quarantine")


describe_df(bronze_stlp_df, "bronze STLP")
describe_df(stlp_quarantine_df, "bronze STLP quarantine")

write_bronze_tables(spark, bronze_lwap_df, bronze_stlp_df, lwap_quarantine_df, stlp_quarantine_df)

print("Stopping Spark")
spark.stop()
