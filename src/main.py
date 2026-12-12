import pandas as pd
import numpy as np
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from schemas import *
from bronze import ingest_csv, split_bronze_quarantine, write_bronze_tables
from silver import clean_lwap, clean_stlp, write_silver_quarantine, write_silver_tables
from gold import build_regional_prices, put_to_gold, check_pipeline_health
from network import export_dashboard_json


RAW_LWAP_PATH = "/app/data/raw/final_lwap_20261125.csv"
RAW_STLP_PATH = "/app/data/raw/STLPRICE_202611252200.csv"

def describe_df(df: DataFrame, name: str):
    print("\n", name, " shape", (df.count(), len(df.columns)), "\n")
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

bronze_lwap_df = spark.table("local.bronze.lwap")
bronze_stlp_df = spark.table("local.bronze.stlp")


silver_lwap_df, silver_lwap_quarantine_df = clean_lwap(bronze_lwap_df)
silver_stlp_df, silver_stlp_quarantine_df = clean_stlp(bronze_stlp_df)

describe_df(silver_lwap_df, "silver_lwap_df")
describe_df(silver_lwap_quarantine_df, "silver_lwap_quarantine_df")
describe_df(silver_stlp_df, "silver_stlp_df")
describe_df(silver_stlp_quarantine_df, "silver_stlp_quarantine_df")

write_silver_tables(spark, silver_lwap_df, silver_stlp_df)
write_silver_quarantine(spark, silver_lwap_quarantine_df, silver_stlp_quarantine_df)

print("Iceberg silver.lwap count:", spark.table("local.silver.lwap").count())
print("Iceberg silver.stlp count:", spark.table("local.silver.stlp").count())
spark.sql("SELECT snapshot_id, operation FROM local.silver.lwap.snapshots").show(truncate=False)

regional_prices = build_regional_prices(spark)
describe_df(regional_prices, "regional_prices")

put_to_gold(spark, regional_prices)

pipeline_health = check_pipeline_health(spark)
regional_prices = spark.table("local.gold.regional_prices")

export_dashboard_json(regional_prices, pipeline_health)

print("Stopping Spark")
spark.stop()
